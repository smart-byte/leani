use super::*;
use crate::{CATALOG_FILE, EraeConfig, EraeSource};
use alloy_consensus::{
    EthereumReceipt, Header, Signed, TxEip1559, TxLegacy, TxReceipt,
    constants::EMPTY_OMMER_ROOT_HASH,
    proofs::{calculate_receipt_root, calculate_transaction_root, calculate_withdrawals_root},
};
use alloy_eips::{Encodable2718 as _, eip4895::Withdrawal as AlloyWithdrawal};
use alloy_primitives::{
    Address as AlloyAddress, B256, Bloom, Bytes, Log as AlloyLog, Signature, U256,
};
use leani_primitives::{
    Address, BlockFrame, BlockRef, ChainId, HeaderEnvelope, Material, MissingReason,
    ReceiptEnvelope, SourceId, TransactionEnvelope, TransactionHash, VerificationReport,
    Withdrawal,
};
use leani_source_api::{DataRequest, SourceBudget};
use reth_ethereum_primitives::TransactionSigned;
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;
use url::Url;

const ERA: u64 = 2_000;

/// One finalized block after `parent`, normalized as history sources
/// normalize blocks: canonical header RLP and EIP-2718 transaction and
/// receipt bytes. Every 64th block carries a legacy and an EIP-1559
/// transaction, a receipt with one log for each, and one withdrawal.
fn block_frame(number: u64, parent: BlockHash) -> BlockFrame {
    block_frame_at(number, parent, false)
}

/// [`block_frame`], with an Amsterdam header when `amsterdam`: one that
/// commits to a block access list.
#[allow(clippy::too_many_lines)]
fn block_frame_at(number: u64, parent: BlockHash, amsterdam: bool) -> BlockFrame {
    let active = number.is_multiple_of(64);
    let transactions: Vec<TransactionSigned> = if active {
        vec![
            TransactionSigned::Legacy(Signed::new_unhashed(
                TxLegacy {
                    chain_id: Some(1),
                    nonce: number,
                    gas_price: 9,
                    gas_limit: 21_000,
                    ..TxLegacy::default()
                },
                Signature::test_signature(),
            )),
            TransactionSigned::Eip1559(Signed::new_unhashed(
                TxEip1559 {
                    chain_id: 1,
                    nonce: number,
                    gas_limit: 21_000,
                    max_fee_per_gas: 9,
                    max_priority_fee_per_gas: 1,
                    ..TxEip1559::default()
                },
                Signature::test_signature(),
            )),
        ]
    } else {
        Vec::new()
    };
    let receipts = (0_u8..)
        .zip(&transactions)
        .map(|(index, transaction)| EthereumReceipt {
            tx_type: transaction.tx_type(),
            success: true,
            cumulative_gas_used: 21_000 * (u64::from(index) + 1),
            logs: vec![AlloyLog::new_unchecked(
                AlloyAddress::repeat_byte(0x10 + index),
                vec![B256::repeat_byte(0xaa), B256::from(U256::from(number))],
                Bytes::from(number.to_be_bytes().to_vec()),
            )],
        })
        .collect::<Vec<_>>();
    let withdrawals = if active {
        vec![AlloyWithdrawal {
            index: number,
            validator_index: 7,
            address: AlloyAddress::repeat_byte(0x42),
            amount: 123,
        }]
    } else {
        Vec::new()
    };
    let with_bloom = receipts
        .iter()
        .map(TxReceipt::with_bloom_ref)
        .collect::<Vec<_>>();
    let header = Header {
        parent_hash: B256::new(parent.0),
        ommers_hash: EMPTY_OMMER_ROOT_HASH,
        number,
        timestamp: 1_700_000_000 + number,
        gas_limit: 30_000_000,
        gas_used: receipts
            .last()
            .map_or(0, |receipt| receipt.cumulative_gas_used),
        base_fee_per_gas: Some(7),
        transactions_root: calculate_transaction_root(&transactions),
        receipts_root: calculate_receipt_root(&with_bloom),
        logs_bloom: with_bloom
            .iter()
            .fold(Bloom::ZERO, |bloom, receipt| bloom | receipt.bloom_ref()),
        withdrawals_root: Some(calculate_withdrawals_root(&withdrawals)),
        ..Header::default()
    };
    let header = if amsterdam {
        Header {
            blob_gas_used: Some(0),
            excess_blob_gas: Some(0),
            parent_beacon_block_root: Some(B256::ZERO),
            requests_hash: Some(B256::ZERO),
            block_access_list_hash: Some(B256::repeat_byte(0xba)),
            ..header
        }
    } else {
        header
    };
    BlockFrame {
        chain_id: ChainId(1),
        block: BlockRef {
            number: BlockNumber(number),
            hash: BlockHash::new(header.hash_slow().0),
            parent_hash: parent,
            timestamp: header.timestamp,
        },
        finality: Finality::Finalized,
        header: Material::Complete(HeaderEnvelope {
            rlp: Some(alloy_rlp::encode(&header)),
            transactions_root: Some(BlockHash::new(header.transactions_root.0)),
            receipts_root: Some(BlockHash::new(header.receipts_root.0)),
            withdrawals_root: header.withdrawals_root.map(|root| BlockHash::new(root.0)),
            fee_recipient: None,
            gas_limit: Some(header.gas_limit),
            gas_used: Some(header.gas_used),
            base_fee_per_gas: None,
            blob_gas_used: None,
            excess_blob_gas: None,
            size_bytes: None,
            transaction_count: u32::try_from(transactions.len()).ok(),
            consensus_size_bytes: None,
        }),
        transactions: Material::Complete(
            (0_u32..)
                .zip(&transactions)
                .map(|(index, transaction)| TransactionEnvelope {
                    hash: TransactionHash::new(transaction.tx_hash().0),
                    transaction_type: transaction.tx_type() as u8,
                    index,
                    encoded: Some(transaction.encoded_2718()),
                    from: None,
                    to: None,
                    nonce: Some(number),
                    gas_limit: Some(21_000),
                    value: None,
                    input: None,
                    max_fee_per_gas: None,
                    max_priority_fee_per_gas: None,
                    max_fee_per_blob_gas: None,
                    blob_versioned_hashes: Vec::new(),
                    size_bytes: None,
                })
                .collect(),
        ),
        receipts: Material::Complete(
            (0_u32..)
                .zip(receipts.iter().zip(&transactions))
                .map(|(index, (receipt, transaction))| ReceiptEnvelope {
                    transaction_hash: TransactionHash::new(transaction.tx_hash().0),
                    transaction_type: receipt.tx_type as u8,
                    transaction_index: index,
                    encoded: Some(receipt.with_bloom_ref().encoded_2718()),
                    success: Some(receipt.success),
                    gas_used: Some(21_000),
                    effective_gas_price: None,
                    blob_gas_used: None,
                    blob_gas_price: None,
                    logs: Vec::new(),
                })
                .collect(),
        ),
        logs: Material::Missing(MissingReason::NotRequested),
        withdrawals: Material::Complete(
            withdrawals
                .iter()
                .map(|withdrawal| Withdrawal {
                    index: withdrawal.index,
                    validator_index: withdrawal.validator_index,
                    address: Address::new(withdrawal.address.0.0),
                    amount_gwei: withdrawal.amount,
                })
                .collect(),
        ),
        blob_sidecars: Material::Missing(MissingReason::Unsupported),
        traces: Material::Missing(MissingReason::Unsupported),
        state_diffs: Material::Missing(MissingReason::Unsupported),
        provenance: Vec::new(),
        verification: VerificationReport::default(),
        skipped: Vec::new(),
        unlisted: 0,
    }
}

/// Every block of `era` in order, each the child of the one before.
fn era_frames(era: u64) -> Vec<BlockFrame> {
    era_frames_forking(era, u64::MAX)
}

/// [`era_frames`], with Amsterdam headers from block `fork` on.
fn era_frames_forking(era: u64, fork: u64) -> Vec<BlockFrame> {
    let mut parent = BlockHash::new([0x11; 32]);
    era_range(era)
        .iter()
        .map(|number| {
            let frame = block_frame_at(number.0, parent, number.0 >= fork);
            parent = frame.block.hash;
            frame
        })
        .collect()
}

fn budget() -> SourceBudget {
    SourceBudget {
        max_input_bytes: 1 << 30,
        max_frame_bytes: 1 << 25,
        max_frames: 8_192,
        max_buffered_frames: 64,
        max_in_flight_requests: 4,
        temporary_disk_bytes: 0,
        max_resident_bytes: 1 << 26,
    }
}

fn header_rlp(frame: &BlockFrame) -> Option<&Vec<u8>> {
    frame.header.as_complete()?.rlp.as_ref()
}

fn encoded_transactions(frame: &BlockFrame) -> Vec<Option<&Vec<u8>>> {
    frame
        .transactions
        .as_complete()
        .map_or_else(Vec::new, |transactions| {
            transactions
                .iter()
                .map(|transaction| transaction.encoded.as_ref())
                .collect()
        })
}

fn encoded_receipts(frame: &BlockFrame) -> Vec<Option<&Vec<u8>>> {
    frame
        .receipts
        .as_complete()
        .map_or_else(Vec::new, |receipts| {
            receipts
                .iter()
                .map(|receipt| receipt.encoded.as_ref())
                .collect()
        })
}

#[tokio::test]
async fn an_exported_era_reads_back_through_the_file_reader() {
    round_trip(&era_frames(ERA)).await;
}

/// An era the Amsterdam fork begins in, and one wholly after it, write
/// and read back as any other: the header bytes carry each block's access
/// list hash.
#[tokio::test]
async fn amsterdam_eras_read_back_through_the_file_reader() {
    let fork = era_range(ERA).start().0 + 100;
    let frames = era_frames_forking(ERA, fork);
    assert_eq!(
        frames
            .iter()
            .filter(|frame| {
                let header: Header =
                    alloy_rlp::decode_exact(header_rlp(frame).expect("header")).expect("header");
                header.block_access_list_hash.is_some()
            })
            .count(),
        8_092
    );
    round_trip(&frames).await;
    round_trip(&era_frames_forking(ERA, 0)).await;
}

/// Write `frames`, the blocks of era [`ERA`], to an era file, read them back
/// through the file reader, and compare every block's material.
async fn round_trip(frames: &[BlockFrame]) {
    let directory = tempfile::tempdir().expect("directory");
    let scratch = directory.path().join(".leani-export");
    std::fs::create_dir(&scratch).expect("scratch");
    let mut writer = EraWriter::create(&scratch, ERA).expect("writer");
    for frame in frames {
        writer.push(frame).expect("push");
    }
    let written = writer
        .finish(&scratch, directory.path(), "mainnet")
        .expect("finish");

    let last = frames.last().expect("last block").block.hash;
    assert_eq!(written.era, ERA);
    assert_eq!(
        written.filename,
        format!("mainnet-02000-{}.erae", hex::encode(&last.0[..4]))
    );
    let bytes = std::fs::read(directory.path().join(&written.filename)).expect("era file");
    assert_eq!(written.bytes, u64::try_from(bytes.len()).expect("length"));
    assert_eq!(written.sha256, <[u8; 32]>::from(Sha256::digest(&bytes)));
    std::fs::write(
        directory.path().join(CATALOG_FILE),
        format!("{}  {}\n", hex::encode(written.sha256), written.filename),
    )
    .expect("catalog");

    let mut config = EraeConfig::public_mainnet().expect("config");
    config.base_url = Url::from_directory_path(directory.path()).expect("directory URL");
    let source = EraeSource::new(config).expect("file mirror");
    let plan = source
        .plan(&blocks_request(ChainId(1), era_range(ERA)))
        .await
        .expect("plan");
    let mut read = Vec::new();
    for chunk in &plan.chunks {
        read.extend(
            source
                .open(chunk, budget(), CancellationToken::new())
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await
                .expect("read back"),
        );
    }
    assert_eq!(read.len(), frames.len());
    for (read, written) in read.iter().zip(frames) {
        assert_eq!(read.block, written.block);
        assert_eq!(header_rlp(read), header_rlp(written));
        assert_eq!(encoded_transactions(read), encoded_transactions(written));
        assert_eq!(encoded_receipts(read), encoded_receipts(written));
        assert_eq!(read.withdrawals, written.withdrawals);
    }
    assert_eq!(
        encoded_transactions(&read[0]).len(),
        2,
        "the fixture carries transactions"
    );
}

/// The runs of the era a publisher is writing read back as the blocks past
/// the catalog's last era, a request across the two included, and no block
/// past the last run does.
#[tokio::test]
async fn runs_continue_the_catalog() {
    let directory = tempfile::tempdir().expect("directory");
    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", ERA).expect("folder");
    let source = ScriptedSource::new(&[ERA, ERA + 1]);
    export(&source, &mut folder, ERA, 2).await.expect("era");
    let open = directory.path().join("open");
    std::fs::create_dir(&open).expect("open");
    let first = era_range(ERA + 1).start().0;
    let range = |start, end| BlockRange::new(BlockNumber(start), BlockNumber(end)).expect("range");
    let mut runs = Vec::new();
    for run in [
        range(first, first + 1_023),
        range(first + 1_024, first + 1_100),
    ] {
        let written = export_run(
            &source,
            run,
            (folder.scratch(), &open, "mainnet"),
            &ExportOptions {
                chunks_in_flight: 2,
                budget: budget(),
            },
            &CancellationToken::new(),
        )
        .await
        .expect("run");
        let last_hash = source.frames[&run.end().0].block.hash;
        assert_eq!(written.filename, run_filename("mainnet", run, last_hash));
        runs.push(crate::RunFile {
            url: Url::from_file_path(open.join(&written.filename)).expect("run URL"),
            range: run,
            last_hash,
            pieces: 0,
        });
    }

    let mut config = EraeConfig::public_mainnet().expect("config");
    config.base_url = Url::from_directory_path(directory.path()).expect("directory URL");
    let reader = EraeSource::new(config).expect("file mirror");
    let across = blocks_request(ChainId(1), range(first - 2, first + 1_100));
    assert!(
        matches!(
            reader.plan(&across).await,
            Err(SourceError::MissingRange(missing)) if missing.start().0 == first
        ),
        "no run is set yet"
    );
    reader.set_runs(&runs).expect("runs");
    let plan = reader.plan(&across).await.expect("plan");
    let mut read = Vec::new();
    for chunk in &plan.chunks {
        read.extend(
            reader
                .open(chunk, budget(), CancellationToken::new())
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await
                .expect("read back"),
        );
    }
    let written = source.frames.range(first - 2..=first + 1_100);
    assert_eq!(read.len(), 1_103);
    for (read, (_, written)) in read.iter().zip(written) {
        assert_eq!(read.block, written.block);
        assert_eq!(encoded_receipts(read), encoded_receipts(written));
    }
    assert!(matches!(
        reader
            .plan(&blocks_request(ChainId(1), range(first, first + 1_101)))
            .await,
        Err(SourceError::MissingRange(missing)) if missing.start().0 == first + 1_101
    ));
}

#[test]
fn push_refuses_gaps_and_foreign_parents() {
    let scratch = tempfile::tempdir().expect("scratch");
    let frames = era_frames(ERA);
    let mut writer = EraWriter::create(scratch.path(), ERA).expect("writer");
    writer.push(&frames[0]).expect("first block");
    writer.push(&frames[1]).expect("second block");
    let mut refused = |frame: &BlockFrame| match writer.push(frame) {
        Err(ExportError::Frame { block, .. }) => block,
        other => panic!("block {} was not refused: {other:?}", frame.block.number),
    };
    let skipped = &frames[3];
    assert_eq!(refused(skipped), skipped.block.number.0);
    let repeated = &frames[1];
    assert_eq!(refused(repeated), repeated.block.number.0);
    let forked = block_frame(frames[2].block.number.0, BlockHash::new([0x99; 32]));
    assert_eq!(refused(&forked), forked.block.number.0);
    let mut other_header = frames[2].clone();
    other_header.header = frames[5].header.clone();
    assert_eq!(refused(&other_header), other_header.block.number.0);
    let mut attested = frames[2].clone();
    attested.finality = Finality::Attested;
    assert_eq!(refused(&attested), attested.block.number.0);
    writer
        .push(&frames[2])
        .expect("refused blocks leave the writer at block 2");
}

#[test]
fn push_refuses_material_its_header_does_not_commit_to() {
    let scratch = tempfile::tempdir().expect("scratch");
    let frames = era_frames(ERA);
    let (block, other) = (&frames[0], &frames[64]);
    assert_eq!(
        encoded_transactions(block).len(),
        2,
        "block 0 carries material"
    );
    let mut transactions = block.clone();
    transactions.transactions = other.transactions.clone();
    let mut receipts = block.clone();
    receipts.receipts = other.receipts.clone();
    let mut withdrawals = block.clone();
    withdrawals.withdrawals = other.withdrawals.clone();
    for (what, frame) in [
        ("transactions", transactions),
        ("receipts", receipts),
        ("withdrawals", withdrawals),
    ] {
        let mut writer = EraWriter::create(scratch.path(), ERA).expect("writer");
        match writer.push(&frame) {
            Err(ExportError::Frame { block, .. }) => {
                assert_eq!(block, frame.block.number.0, "{what}");
            }
            other => panic!("another block's {what} were accepted: {other:?}"),
        }
    }
}

#[test]
fn a_refused_catalog_line_removes_its_era_file() {
    let directory = tempfile::tempdir().expect("directory");
    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    // A non-empty folder where the catalog was: no file can be renamed
    // over it.
    let catalog = directory.path().join(CATALOG_FILE);
    std::fs::remove_file(&catalog).expect("catalog");
    std::fs::create_dir(&catalog).expect("folder in the catalog's place");
    std::fs::write(catalog.join("keep"), b"x").expect("non-empty");
    let filename = "mainnet-01897-0123abcd.erae";
    std::fs::write(directory.path().join(filename), b"era").expect("era file");
    let result = folder.append(&WrittenEra {
        era: 1_897,
        filename: filename.to_owned(),
        bytes: 3,
        sha256: [0xab; 32],
    });
    assert!(result.is_err(), "the catalog cannot be replaced");
    assert!(
        !directory.path().join(filename).exists(),
        "an era file the catalog does not list is removed"
    );
}

/// A proof-of-work block is refused by what its header says, on any chain.
#[test]
fn a_writer_refuses_proof_of_work_blocks() {
    let scratch = tempfile::tempdir().expect("scratch");
    let mut frame = era_frames(ERA).swap_remove(0);
    let Material::Complete(envelope) = &mut frame.header else {
        panic!("headers are complete");
    };
    let mut header: Header =
        alloy_rlp::decode_exact(envelope.rlp.as_deref().expect("header bytes")).expect("header");
    header.difficulty = U256::from(1);
    envelope.rlp = Some(alloy_rlp::encode(&header));
    frame.block.hash = BlockHash::new(header.hash_slow().0);
    let mut writer = EraWriter::create(scratch.path(), ERA).expect("writer");
    assert!(matches!(
        writer.push(&frame),
        Err(ExportError::Frame { reason, .. }) if reason.contains("proof-of-work")
    ));
}

/// Mainnet's first whole post-merge era is 1,897, Sepolia's 212.
#[test]
fn the_first_post_merge_era_follows_the_merge_block() {
    assert_eq!(first_post_merge_era(15_537_394), 1_897);
    assert_eq!(first_post_merge_era(1_735_371), 212);
    assert_eq!(first_post_merge_era(1_736_704), 212);
    assert_eq!(first_post_merge_era(1_736_705), 213);
    assert_eq!(first_post_merge_era(0), 0);
}

#[cfg(unix)]
#[test]
fn an_unwritable_catalog_removes_its_era_file() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("directory");
    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    let scratch = folder.scratch().to_owned();
    let permissions = |mode| {
        std::fs::set_permissions(&scratch, std::fs::Permissions::from_mode(mode))
            .expect("scratch permissions");
    };
    permissions(0o500);
    let filename = "mainnet-01897-0123abcd.erae";
    std::fs::write(directory.path().join(filename), b"era").expect("era file");
    let result = folder.append(&WrittenEra {
        era: 1_897,
        filename: filename.to_owned(),
        bytes: 3,
        sha256: [0xab; 32],
    });
    permissions(0o700);
    assert!(result.is_err(), "the new catalog cannot be written");
    assert!(
        !directory.path().join(filename).exists(),
        "an era file the catalog does not list is removed"
    );
}

fn catalog_line(era: u64) -> String {
    format!("{}  mainnet-{era:05}-0123abcd.erae\n", "ab".repeat(32))
}

#[test]
fn an_empty_folder_starts_after_the_merge() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("archive");
    let folder = ArchiveFolder::open(&path, "mainnet", 1_897).expect("folder");
    assert_eq!(folder.next_era(), 1_897);
    assert_eq!(
        std::fs::read(path.join(CATALOG_FILE)).expect("catalog"),
        b""
    );
}

#[test]
fn a_mirror_catalog_continues_after_its_highest_era() {
    let directory = tempfile::tempdir().expect("directory");
    let catalog: String = [2_990, 100, 2_992, 2_991]
        .into_iter()
        .map(catalog_line)
        .collect();
    std::fs::write(directory.path().join(CATALOG_FILE), catalog).expect("catalog");
    let folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    assert_eq!(folder.next_era(), 2_993);
}

#[test]
fn a_pre_merge_catalog_continues_after_the_merge() {
    let directory = tempfile::tempdir().expect("directory");
    let catalog: String = (0..3).map(catalog_line).collect();
    std::fs::write(directory.path().join(CATALOG_FILE), catalog).expect("catalog");
    let folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    assert_eq!(folder.next_era(), 1_897);
}

#[test]
fn a_second_open_is_refused() {
    let directory = tempfile::tempdir().expect("directory");
    let first = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("first");
    match ArchiveFolder::open(directory.path(), "mainnet", 1_897) {
        Err(ExportError::Locked(path)) => assert!(
            path.ends_with(".leani-export/lock"),
            "the error names {}",
            path.display()
        ),
        other => panic!("a second export opened the folder: {other:?}"),
    }
    drop(first);
    ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("open after the first closed");
}

#[test]
fn leftovers_are_removed_on_open() {
    let directory = tempfile::tempdir().expect("directory");
    let scratch = directory.path().join(".leani-export");
    std::fs::create_dir(&scratch).expect("scratch");
    for leftover in [
        "era-5.headers",
        "mainnet-00005-0123abcd.erae.partial",
        "checksums_sha256.txt.partial",
    ] {
        std::fs::write(scratch.join(leftover), b"stale").expect("leftover");
    }
    let _folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    let left = std::fs::read_dir(&scratch)
        .expect("scratch")
        .map(|entry| entry.expect("entry").file_name())
        .collect::<Vec<_>>();
    assert_eq!(left, [std::ffi::OsString::from("lock")]);
}

#[test]
fn appending_leaves_existing_files_untouched() {
    let directory = tempfile::tempdir().expect("directory");
    let existing = directory.path().join("mainnet-02992-0123abcd.erae");
    std::fs::write(&existing, b"mirror era 2992").expect("era file");
    let mut permissions = std::fs::metadata(&existing)
        .expect("metadata")
        .permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&existing, permissions).expect("read-only era file");
    let modified = || {
        std::fs::metadata(&existing)
            .and_then(|metadata| metadata.modified())
            .expect("modification time")
    };
    let before = modified();
    let old_catalog = catalog_line(2_992);
    std::fs::write(directory.path().join(CATALOG_FILE), &old_catalog).expect("catalog");

    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    assert_eq!(folder.next_era(), 2_993);
    let written = WrittenEra {
        era: 2_993,
        filename: "mainnet-02993-4567cdef.erae".to_owned(),
        bytes: 8,
        sha256: [0xcd; 32],
    };
    std::fs::write(directory.path().join(&written.filename), b"era 2993").expect("era file");
    folder.append(&written).expect("append");

    assert_eq!(
        std::fs::read(&existing).expect("era file"),
        b"mirror era 2992"
    );
    assert_eq!(modified(), before);
    assert_eq!(
        std::fs::read_to_string(directory.path().join(CATALOG_FILE)).expect("catalog"),
        format!(
            "{old_catalog}{}  {}\n",
            hex::encode(written.sha256),
            written.filename
        )
    );
    assert!(directory.path().join(&written.filename).is_file());
    assert_eq!(folder.next_era(), 2_994);
}

#[cfg(unix)]
#[test]
fn an_unrenamable_catalog_names_the_file() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("directory");
    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    let set_mode = |mode| {
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(mode))
            .expect("folder mode");
    };
    set_mode(0o555);
    let result = folder.append(&WrittenEra {
        era: 1_897,
        filename: "mainnet-01897-0123abcd.erae".to_owned(),
        bytes: 1,
        sha256: [0xab; 32],
    });
    set_mode(0o755);
    match result {
        Err(error @ ExportError::ImmutableCatalog(_)) => {
            let message = error.to_string();
            assert!(message.contains(CATALOG_FILE), "{message}");
            assert!(message.contains("chflags nouchg"), "{message}");
        }
        other => panic!("the catalog was not refused: {other:?}"),
    }
    assert_eq!(
        std::fs::read(directory.path().join(CATALOG_FILE)).expect("catalog"),
        b""
    );
}

/// A history source holding whole eras of [`era_frames`], planned in
/// 256-block chunks.
struct ScriptedSource {
    descriptor: leani_source_api::SourceDescriptor,
    frames: BTreeMap<u64, BlockFrame>,
    fail_at: Option<u64>,
    /// Each era's first chunk opens only after its second one has.
    reorder: Option<tokio::sync::Semaphore>,
}

impl ScriptedSource {
    fn new(eras: &[u64]) -> Self {
        Self {
            descriptor: leani_source_api::SourceDescriptor {
                id: SourceId::new("scripted").expect("source id"),
                kind: leani_primitives::SourceKind::Synthetic,
                chain_id: ChainId(1),
                range: None,
                capabilities: EXPORTED,
                complete_capabilities: EXPORTED,
                trust: leani_primitives::TrustModel::TrustedDataset,
                finality: leani_source_api::FinalityModel::Finalized,
                partitioning: leani_source_api::Partitioning::None,
                expected_lag: Duration::ZERO,
                schema_version: "scripted".to_owned(),
                priority: 0,
            },
            frames: eras
                .iter()
                .flat_map(|era| era_frames(*era))
                .map(|frame| (frame.block.number.0, frame))
                .collect(),
            fail_at: None,
            reorder: None,
        }
    }

    fn failing_at(mut self, block: u64) -> Self {
        self.fail_at = Some(block);
        self
    }

    fn reordering(mut self) -> Self {
        self.reorder = Some(tokio::sync::Semaphore::new(0));
        self
    }
}

#[async_trait::async_trait]
impl HistorySource for ScriptedSource {
    fn descriptor(&self) -> &leani_source_api::SourceDescriptor {
        &self.descriptor
    }

    async fn plan(
        &self,
        request: &DataRequest,
    ) -> Result<leani_source_api::SourcePlan, SourceError> {
        let (start, end) = (request.range.start().0, request.range.end().0);
        let chunks = (start..=end)
            .step_by(256)
            .map(|first| leani_source_api::SourceChunk {
                source_id: self.descriptor.id.clone(),
                range: BlockRange::new(BlockNumber(first), BlockNumber((first + 255).min(end)))
                    .expect("chunk range"),
                partition: Vec::new(),
                schema_version: "scripted".to_owned(),
                expected_parent: None,
                estimated_bytes: None,
            })
            .collect();
        Ok(leani_source_api::SourcePlan {
            source_id: self.descriptor.id.clone(),
            request: request.clone(),
            chunks,
            estimated_bytes: None,
            estimated_lag: Duration::ZERO,
            supplied: request.required,
            complete: request.required,
            trust: leani_primitives::TrustModel::TrustedDataset,
            schema_version: "scripted".to_owned(),
            physical_plan: Vec::new(),
        })
    }

    async fn open(
        &self,
        chunk: &leani_source_api::SourceChunk,
        _budget: SourceBudget,
        _cancellation: CancellationToken,
    ) -> Result<leani_source_api::BlockFrameStream, SourceError> {
        if let Some(gate) = &self.reorder {
            match chunk.range.start().0 % BLOCKS_PER_FILE / 256 {
                0 => gate.acquire().await.expect("gate").forget(),
                1 => gate.add_permits(1),
                _ => {}
            }
        }
        let frames = chunk
            .range
            .iter()
            .map(|number| match self.frames.get(&number.0) {
                Some(_) if self.fail_at == Some(number.0) => {
                    Err(SourceError::Unavailable("scripted failure".to_owned()))
                }
                Some(frame) => Ok(frame.clone()),
                None => Err(SourceError::MissingRange(BlockRange::single(number))),
            })
            .collect::<Vec<_>>();
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}

async fn export(
    source: &ScriptedSource,
    folder: &mut ArchiveFolder,
    to_era: u64,
    chunks_in_flight: usize,
) -> Result<ExportReport, ExportError> {
    export_eras(
        source,
        folder,
        to_era,
        &ExportOptions {
            chunks_in_flight,
            budget: budget(),
        },
        &CancellationToken::new(),
        &mut |_| {},
    )
    .await
}

fn era_files(folder: &Path, era: u64) -> Vec<String> {
    std::fs::read_dir(folder)
        .expect("folder")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .into_string()
                .expect("name")
        })
        .filter(|name| name.starts_with(&format!("mainnet-{era:05}-")))
        .collect()
}

#[tokio::test]
async fn exports_each_missing_era_and_stops_when_current() {
    let directory = tempfile::tempdir().expect("directory");
    let catalog_path = directory.path().join(CATALOG_FILE);
    std::fs::write(&catalog_path, catalog_line(1_999)).expect("catalog");
    let source = ScriptedSource::new(&[2_000, 2_001]);
    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    let mut reported = Vec::new();
    let report = export_eras(
        &source,
        &mut folder,
        2_001,
        &ExportOptions {
            chunks_in_flight: 4,
            budget: budget(),
        },
        &CancellationToken::new(),
        &mut |progress: &EraProgress| reported.push((progress.era, progress.to_era)),
    )
    .await
    .expect("export");
    let eras = report.written.iter().map(|era| era.era).collect::<Vec<_>>();
    assert_eq!(eras, [2_000, 2_001]);
    assert_eq!(reported, [(2_000, 2_001), (2_001, 2_001)]);
    let catalog = std::fs::read_to_string(&catalog_path).expect("catalog");
    for era in &report.written {
        assert_eq!(
            era_files(directory.path(), era.era),
            std::slice::from_ref(&era.filename)
        );
    }
    let expected = std::iter::once(catalog_line(1_999))
        .chain(
            report
                .written
                .iter()
                .map(|era| format!("{}  {}\n", hex::encode(era.sha256), era.filename)),
        )
        .collect::<String>();
    assert_eq!(catalog, expected);

    let again = export(&source, &mut folder, 2_001, 4)
        .await
        .expect("second export");
    assert!(again.written.is_empty());
    assert_eq!(
        std::fs::read_to_string(&catalog_path).expect("catalog"),
        expected
    );
}

#[tokio::test]
async fn a_failed_era_leaves_no_file_and_the_next_run_redoes_it() {
    let directory = tempfile::tempdir().expect("directory");
    let catalog_path = directory.path().join(CATALOG_FILE);
    std::fs::write(&catalog_path, catalog_line(1_999)).expect("catalog");
    let failing = ScriptedSource::new(&[2_000, 2_001]).failing_at(era_range(2_001).start().0 + 300);
    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
    let error = export(&failing, &mut folder, 2_001, 4)
        .await
        .expect_err("era 2001 fails");
    assert!(
        matches!(error, ExportError::Source(SourceError::Unavailable(_))),
        "{error}"
    );
    assert_eq!(
        era_files(directory.path(), 2_000).len(),
        1,
        "era 2000 stays"
    );
    assert!(era_files(directory.path(), 2_001).is_empty());
    let after_failure = std::fs::read_to_string(&catalog_path).expect("catalog");
    assert_eq!(after_failure.lines().count(), 2, "{after_failure}");
    let scratch = std::fs::read_dir(folder.scratch())
        .expect("scratch")
        .map(|entry| entry.expect("entry").file_name())
        .collect::<Vec<_>>();
    assert_eq!(
        scratch,
        [std::ffi::OsString::from("lock")],
        "no spool is left"
    );
    drop(folder);

    let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("reopen");
    assert_eq!(folder.next_era(), 2_001);
    let report = export(&ScriptedSource::new(&[2_001]), &mut folder, 2_001, 4)
        .await
        .expect("rerun");
    assert_eq!(report.written.len(), 1);
    assert_eq!(
        era_files(directory.path(), 2_001),
        [report.written[0].filename.clone()]
    );
    let catalog = std::fs::read_to_string(&catalog_path).expect("catalog");
    assert!(catalog.starts_with(&after_failure));
    assert_eq!(catalog.lines().count(), 3);
}

#[tokio::test]
async fn chunks_arrive_in_order_with_several_in_flight() {
    let sequential = tempfile::tempdir().expect("directory");
    let concurrent = tempfile::tempdir().expect("directory");
    let mut written = Vec::new();
    for (directory, source, chunks_in_flight) in [
        (&sequential, ScriptedSource::new(&[ERA]), 1),
        (&concurrent, ScriptedSource::new(&[ERA]).reordering(), 4),
    ] {
        std::fs::write(directory.path().join(CATALOG_FILE), catalog_line(ERA - 1))
            .expect("catalog");
        let mut folder = ArchiveFolder::open(directory.path(), "mainnet", 1_897).expect("folder");
        let report = tokio::time::timeout(
            Duration::from_secs(30),
            export(&source, &mut folder, ERA, chunks_in_flight),
        )
        .await
        .expect("the first chunk waits for the second, which opens alongside it")
        .expect("export");
        written.push(report.written[0].clone());
    }
    assert_eq!(written[0], written[1]);
    assert_eq!(
        std::fs::read(sequential.path().join(&written[0].filename)).expect("sequential"),
        std::fs::read(concurrent.path().join(&written[1].filename)).expect("concurrent")
    );
}
