//! A corpus written block by block reads back through the source.

use std::collections::BTreeSet;

use alloy_eip7928::{
    AccountChanges, BalanceChange, BlockAccessIndex, CodeChange, SlotChanges, StorageChange,
};
use alloy_primitives::{Address as AlloyAddress, Bytes, U256, keccak256};
use futures::TryStreamExt as _;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId,
    Completeness, FilterScope, Finality, LogFieldSet, Material, Sampling, SourceId, StateDiff,
    VerificationCheck,
};
use leani_retro_bal::{
    AddressIndex, BLOCKS_PER_ERA, Change, ChangeValue, Compaction, CorpusError, CorpusWriter,
    EraFile, Field, Listing, MANIFEST, Manifest, ManifestFile, RUN_BLOCKS, ReadsFile, RecordCache,
    RetroBalSource, RetroBlock, RunWriter, compact_eras, merge_runs, write_address_index,
};
use leani_source_api::{
    DataRequest, FieldProjection, FilterSet, HistorySource as _, SourceBudget, SourceError,
    VerificationPolicy,
};
use tokio_util::sync::CancellationToken;

fn hash(number: u64) -> BlockHash {
    let mut bytes = [0xab; 32];
    bytes[24..].copy_from_slice(&number.to_be_bytes());
    BlockHash::new(bytes)
}

fn owner(number: u64) -> Address {
    let mut bytes = [0x44; 20];
    bytes[12..].copy_from_slice(&number.to_be_bytes());
    Address::new(bytes)
}

/// Block `number` credits a token balance held by `owner(number)`.
fn block(number: u64) -> RetroBlock {
    let mut key = [0; 32];
    key[12..].copy_from_slice(&owner(number).0);
    let preimage = Bytes::from([key, [0; 32]].concat());
    let mut token = AccountChanges::new(AlloyAddress::repeat_byte(0x33));
    token.storage_changes = vec![SlotChanges {
        slot: U256::from_be_bytes(keccak256(&preimage).0),
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(number),
        }],
    }];
    let mut sender = AccountChanges::new(AlloyAddress::repeat_byte(0x55));
    sender.balance_changes = vec![BalanceChange {
        block_access_index: BlockAccessIndex(1),
        post_balance: U256::from(number * 10),
    }];
    RetroBlock {
        number,
        hash: hash(number),
        parent_hash: hash(number - 1),
        timestamp: 1_500_000_000 + number,
        state_root: BlockHash::new([0x77; 32]),
        diffs: vec![
            StateDiff::retro_account(token, &[preimage]),
            StateDiff::retro_account(sender, &[]),
        ],
    }
}

fn request(range: BlockRange, required: CapabilitySet) -> DataRequest {
    DataRequest {
        chain_id: ChainId(1),
        range,
        required,
        log_fields: LogFieldSet::NONE,
        allow_filtered: false,
        projection: FieldProjection::default(),
        filters: FilterSet::default(),
        minimum_finality: Finality::Finalized,
        verification_policy: VerificationPolicy::TrustedDataset,
        sparse: false,
    }
}

fn budget() -> SourceBudget {
    SourceBudget {
        max_input_bytes: 64 << 20,
        max_frame_bytes: 1 << 20,
        max_frames: 1_024,
        max_buffered_frames: 16,
        max_in_flight_requests: 1,
        temporary_disk_bytes: 1,
        max_resident_bytes: 64 << 20,
    }
}

const FIRST: u64 = BLOCKS_PER_ERA - 3;
const LAST: u64 = BLOCKS_PER_ERA + 300;

#[tokio::test]
async fn blocks_written_across_eras_and_restarts_read_back_in_order() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        FIRST,
    )
    .expect("writer");
    for number in FIRST..=BLOCKS_PER_ERA + 99 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    assert!(writer.push(&block(BLOCKS_PER_ERA + 101)).is_err());
    drop(writer);
    // A restart continues the partial era, whose file it then replaces.
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA + 100,
    )
    .expect("reopen");
    for number in BLOCKS_PER_ERA + 100..=LAST {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let manifest = Manifest::read(directory.path())
        .expect("manifest")
        .expect("present");
    assert_eq!(
        manifest
            .files
            .iter()
            .map(|file| (file.first_block, file.last_block))
            .collect::<Vec<_>>(),
        [(FIRST, BLOCKS_PER_ERA - 1), (BLOCKS_PER_ERA, LAST)]
    );
    let files = std::fs::read_dir(directory.path())
        .expect("list")
        .filter(|entry| {
            entry
                .as_ref()
                .is_ok_and(|entry| entry.path().extension().is_some_and(|ext| ext == "erarb"))
        })
        .count();
    assert_eq!(files, 2, "the partial era's file is gone");

    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let range = BlockRange::new(BlockNumber(FIRST), BlockNumber(LAST)).expect("range");
    let plan = source
        .plan(&request(range, CapabilitySet::of(Capability::StateDiffs)))
        .await
        .expect("plan");
    assert_eq!(plan.chunks.len(), 2, "one chunk per file");
    let mut next = FIRST;
    for chunk in &plan.chunks {
        let frames = source
            .open(chunk, budget(), CancellationToken::new())
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("frames");
        for (position, frame) in frames.iter().enumerate() {
            assert_eq!(frame.block.number.0, next);
            assert_eq!(frame.block.parent_hash, hash(next - 1));
            assert_eq!(frame.state_diffs, Material::Complete(block(next).diffs));
            if position > 0 {
                assert_eq!(
                    frame.verification.parent_continuity,
                    VerificationCheck::VERIFIED
                );
            }
            next += 1;
        }
    }
    assert_eq!(next, LAST + 1);

    let header = CapabilitySet::of(Capability::Header);
    assert!(matches!(
        source.plan(&request(range, header)).await,
        Err(SourceError::InvalidPlan(_))
    ));
    let beyond = BlockRange::new(BlockNumber(FIRST), BlockNumber(LAST + 1)).expect("range");
    assert!(matches!(
        source
            .plan(&request(beyond, CapabilitySet::of(Capability::StateDiffs)))
            .await,
        Err(SourceError::MissingRange(_))
    ));
}

/// A corpus of blocks 10 to 19 in one file.
fn ten_blocks(directory: &std::path::Path) -> CorpusWriter {
    let mut writer = CorpusWriter::open(
        directory,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..20 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    writer
}

#[tokio::test]
async fn a_file_that_does_not_match_its_hashes_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    let name = writer.manifest().files[0].name.clone();
    let path = directory.path().join(&name);
    let mut bytes = std::fs::read(&path).expect("read");
    // A byte of the headers, which opening the file checks.
    let mut at = 0;
    let in_headers = loop {
        let length = u32::from_le_bytes(bytes[at + 2..at + 6].try_into().expect("length")) as usize;
        if bytes[at..at + 2] == *b"RH" {
            break at + 8 + length / 2;
        }
        at += 8 + length;
    };
    bytes[in_headers] ^= 1;
    std::fs::write(&path, bytes).expect("write");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let range = BlockRange::new(BlockNumber(10), BlockNumber(19)).expect("range");
    let plan = source
        .plan(&request(range, CapabilitySet::of(Capability::StateDiffs)))
        .await
        .expect("plan");
    assert!(matches!(
        source
            .open(&plan.chunks[0], budget(), CancellationToken::new())
            .await,
        Err(SourceError::CorruptFrame(_))
    ));
}

#[test]
fn a_manifest_naming_a_file_outside_its_directory_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        directory.path().join(MANIFEST),
        r#"{"format":"leani.retro-bal.erarb.v1","chain_id":1,"files":[
            {"name":"../x.erarb","first_block":1,"last_block":2,"last_hash":"0x0000000000000000000000000000000000000000000000000000000000000000","bytes":1,"root":"0x0000000000000000000000000000000000000000000000000000000000000000"}]}"#,
    )
    .expect("manifest");
    assert!(matches!(
        Manifest::read(directory.path()),
        Err(CorpusError::Manifest(_))
    ));
}

/// A corpus's files are named by their roots, so a file of other bytes
/// takes another name and a cache may keep a name's bytes for good: a
/// manifest that lists a file or sidecar under a name its root does not
/// end, or under a name with a path or scheme in it, is refused.
#[test]
fn a_listed_file_must_be_named_by_its_root() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    let listed = writer.manifest().clone();
    let file = &listed.files[0];
    assert!(leani_retro_bal::is_rooted(&file.name, &file.root, "erarb"));
    let root = alloy_primitives::hex::encode(file.root);
    let renamed = |rename: &dyn Fn(&mut Manifest)| {
        let mut manifest = listed.clone();
        rename(&mut manifest);
        Manifest::parse(&serde_json::to_vec(&manifest).expect("json"))
    };
    assert!(renamed(&|_| {}).is_ok());
    for name in [
        "mainnet-00000.erarb".to_owned(),
        format!("mainnet-00000-{}.erarb", "00".repeat(32)),
        format!("../mainnet-00000-{root}.erarb"),
        format!("https://elsewhere/mainnet-00000-{root}.erarb"),
        format!("Mainnet-00000-{root}.erarb"),
    ] {
        assert!(
            renamed(&|manifest| manifest.files[0].name.clone_from(&name)).is_err(),
            "{name}"
        );
    }
    assert!(
        renamed(&|manifest| {
            if let Some(sidecar) = manifest.files[0].sidecar.as_mut() {
                sidecar.name = format!("mainnet-00000-{root}.erarbs");
            }
        })
        .is_err(),
        "a sidecar named by its primary's root"
    );
}

#[tokio::test]
async fn an_era_past_the_resident_budget_is_refused_before_it_decodes() {
    let directory = tempfile::tempdir().expect("tempdir");
    ten_blocks(directory.path());
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let range = BlockRange::new(BlockNumber(10), BlockNumber(19)).expect("range");
    let plan = source
        .plan(&request(range, CapabilitySet::of(Capability::StateDiffs)))
        .await
        .expect("plan");
    let budget = SourceBudget {
        max_resident_bytes: 64,
        ..budget()
    };
    let error = source
        .open(&plan.chunks[0], budget, CancellationToken::new())
        .await
        .expect("open")
        .try_collect::<Vec<_>>()
        .await
        .expect_err("the era's key units are larger");
    assert!(
        matches!(
            error,
            SourceError::BudgetExceeded {
                resource: "resident_bytes",
                limit: 64,
                ..
            }
        ),
        "{error}"
    );
}

/// A replay that ends at a block whose hash something independent named
/// records it as the corpus's anchor; reopening keeps it while the corpus
/// holds the block, and a cut back below it drops it.
#[test]
fn a_corpus_keeps_its_anchor_while_it_holds_the_block() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = ten_blocks(directory.path());
    assert!(
        writer.anchor(25, hash(25)).is_err(),
        "a block it does not hold"
    );
    assert!(
        writer.anchor(18, hash(18)).is_err(),
        "a block before its last"
    );
    assert!(writer.anchor(19, hash(18)).is_err(), "another hash");
    writer.anchor(19, hash(19)).expect("anchor");
    let anchored = |manifest: &Manifest| manifest.anchor.as_ref().map(|anchor| anchor.block);
    assert_eq!(anchored(writer.manifest()), Some(19));
    let reopened = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        20,
    )
    .expect("reopen");
    assert_eq!(anchored(reopened.manifest()), Some(19));
    drop(reopened);
    let cut = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        15,
    )
    .expect("cut back");
    assert_eq!(anchored(cut.manifest()), None);
}

#[test]
fn a_corpus_ahead_of_the_replayed_state_is_cut_back() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA - 2,
    )
    .expect("writer");
    for number in BLOCKS_PER_ERA - 2..BLOCKS_PER_ERA + 40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    drop(writer);
    assert!(
        CorpusWriter::open(
            directory.path(),
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            BLOCKS_PER_ERA + 42
        )
        .is_err()
    );
    assert!(
        CorpusWriter::open(
            directory.path(),
            "sepolia",
            11_155_111,
            &BTreeSet::new(),
            &BTreeSet::new(),
            BLOCKS_PER_ERA + 41
        )
        .is_err()
    );

    // The state committed only up to the first era's end, then up to block
    // 8,192 + 19: later files and blocks are dropped, earlier ones kept.
    let writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA,
    )
    .expect("cut");
    assert_eq!(writer.manifest().files.len(), 1);
    drop(writer);
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA,
    )
    .expect("reopen");
    for number in BLOCKS_PER_ERA..BLOCKS_PER_ERA + 40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    drop(writer);
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA + 20,
    )
    .expect("trim");
    for number in BLOCKS_PER_ERA + 20..BLOCKS_PER_ERA + 30 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let manifest = writer.manifest().clone();
    assert_eq!(
        manifest
            .files
            .iter()
            .map(|file| (file.first_block, file.last_block))
            .collect::<Vec<_>>(),
        [
            (BLOCKS_PER_ERA - 2, BLOCKS_PER_ERA - 1),
            (BLOCKS_PER_ERA, BLOCKS_PER_ERA + 29)
        ]
    );
    let era = EraFile::open(
        &directory.path().join(&manifest.files[1].name),
        &manifest.files[1].root,
    )
    .expect("era");
    assert_eq!(
        (era.first_block(), era.last_block()),
        (BLOCKS_PER_ERA, BLOCKS_PER_ERA + 29)
    );
    assert_eq!(
        era.read_blocks(1 << 30).expect("blocks").last(),
        Some(&block(BLOCKS_PER_ERA + 29))
    );
}

/// Code longer than a word reads back from an era, and a writer opened
/// again within the era reloads the blocks that deployed it.
#[test]
fn code_longer_than_a_word_reads_back_and_reloads() {
    let directory = tempfile::tempdir().expect("tempdir");
    let deploying = |number: u64| {
        let mut deployed = block(number);
        let mut contract = AccountChanges::new(AlloyAddress::repeat_byte(0x66));
        contract.code_changes = vec![CodeChange::new(
            BlockAccessIndex(1),
            Bytes::from(vec![0x5b; 100]),
        )];
        deployed.diffs.push(StateDiff::retro_account(contract, &[]));
        deployed
    };
    let open = |next_block| {
        CorpusWriter::open(
            directory.path(),
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            next_block,
        )
        .expect("writer")
    };
    let mut writer = open(10);
    for number in 10..15 {
        writer.push(&deploying(number)).expect("push");
    }
    writer.flush().expect("flush");
    drop(writer);
    let mut writer = open(15);
    writer.push(&block(15)).expect("push");
    writer.flush().expect("flush");
    let listed = &writer.manifest().files[0];
    let era = EraFile::open(&directory.path().join(&listed.name), &listed.root).expect("era");
    let expected: Vec<RetroBlock> = (10..15).map(deploying).chain([block(15)]).collect();
    assert_eq!(era.read_blocks(1 << 30).expect("blocks"), expected);
}

#[test]
fn a_corpus_from_another_state_or_owner_set_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let owners = BTreeSet::from([owner(1)]);
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &owners,
        &BTreeSet::new(),
        BLOCKS_PER_ERA - 2,
    )
    .expect("writer");
    for number in BLOCKS_PER_ERA - 2..3 * BLOCKS_PER_ERA {
        writer.push(&block(number)).expect("push");
    }
    drop(writer);
    let manifest = Manifest::read(directory.path())
        .expect("read")
        .expect("manifest");
    assert_eq!(manifest.files.len(), 3);
    assert_eq!(
        manifest.owners,
        [alloy_primitives::Address::from(owner(1).0)]
    );
    // Other owners or contracts, and a state that has executed none of the
    // files' blocks.
    for (owners, contracts) in [
        (BTreeSet::new(), BTreeSet::new()),
        (owners.clone(), BTreeSet::from([owner(2)])),
    ] {
        assert!(
            CorpusWriter::open(
                directory.path(),
                "mainnet",
                1,
                &owners,
                &contracts,
                3 * BLOCKS_PER_ERA
            )
            .is_err()
        );
    }
    assert!(
        CorpusWriter::open(directory.path(), "mainnet", 1, &owners, &BTreeSet::new(), 0).is_err()
    );
    assert_eq!(
        Manifest::read(directory.path())
            .expect("read")
            .expect("manifest")
            .files
            .len(),
        3,
        "a refused open deletes nothing"
    );
    CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &owners,
        &BTreeSet::new(),
        2 * BLOCKS_PER_ERA,
    )
    .expect("a crash leaves one file ahead");
}

#[tokio::test]
async fn a_filtered_corpus_serves_diffs_complete_only_for_its_accounts() {
    let directory = tempfile::tempdir().expect("tempdir");
    let token = Address::new([0x33; 20]);
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::from([owner(2)]),
        &BTreeSet::from([token]),
        1,
    )
    .expect("writer");
    for number in 1..=2 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    assert_eq!(
        source.descriptor().complete_capabilities,
        CapabilitySet::NONE
    );
    let range = BlockRange::new(BlockNumber(1), BlockNumber(2)).expect("range");
    let plan = source
        .plan(&request(range, CapabilitySet::of(Capability::StateDiffs)))
        .await
        .expect("plan");
    let frames = source
        .open(&plan.chunks[0], budget(), CancellationToken::new())
        .await
        .expect("open")
        .try_collect::<Vec<_>>()
        .await
        .expect("frames");
    assert_eq!(
        frames[1].state_diffs,
        Material::Filtered {
            value: block(2).diffs,
            scope: FilterScope {
                addresses: vec![token, owner(2)],
                ..FilterScope::default()
            },
            completeness: Completeness::DatasetDeclared,
        }
    );
}

#[test]
fn flushes_within_an_era_leave_one_file_for_it() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        5,
    )
    .expect("writer");
    for (start, end) in [(5, 99), (100, 199), (200, BLOCKS_PER_ERA + 9)] {
        for number in start..=end {
            writer.push(&block(number)).expect("push");
        }
        writer.flush().expect("flush");
    }
    assert_eq!(writer.next_block(), Some(BLOCKS_PER_ERA + 10));
    let ranges: Vec<(u64, u64)> = writer
        .manifest()
        .files
        .iter()
        .map(|file| (file.first_block, file.last_block))
        .collect();
    assert_eq!(
        ranges,
        [
            (5, BLOCKS_PER_ERA - 1),
            (BLOCKS_PER_ERA, BLOCKS_PER_ERA + 9)
        ]
    );
    let files = std::fs::read_dir(directory.path())
        .expect("list")
        .filter(|entry| {
            entry
                .as_ref()
                .is_ok_and(|entry| entry.path().extension().is_some_and(|ext| ext == "erarb"))
        })
        .count();
    assert_eq!(files, 2);
}

/// A corpus that continues a base names it in its manifest from the start,
/// keeps it when the replay continues, and refuses another; a base must end
/// an era before the corpus's first block.
#[test]
fn a_corpus_continues_the_base_it_started_from() {
    let directory = tempfile::tempdir().expect("tempdir");
    let base = |name: &str, last_block| leani_retro_bal::ManifestBase {
        name: name.to_owned(),
        last_block,
        last_hash: alloy_primitives::B256::from(hash(last_block).0),
        content_root: alloy_primitives::B256::repeat_byte(5),
    };
    let first = base("mainnet-base-00000.erarb", BLOCKS_PER_ERA - 1);
    let open_at = |base: &leani_retro_bal::ManifestBase| {
        CorpusWriter::open_at_base(
            directory.path(),
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            base,
        )
    };
    let mut writer = open_at(&first).expect("writer");
    writer.push(&block(BLOCKS_PER_ERA)).expect("push");
    writer.flush().expect("flush");
    assert_eq!(writer.manifest().base.as_ref(), Some(&first));
    // No block follows the last one a number can name: a base said to end
    // there is refused like any other the first file does not follow.
    let mut endless = writer.manifest().clone();
    endless.base.as_mut().expect("base").last_block = u64::MAX;
    assert!(matches!(
        Manifest::parse(&serde_json::to_vec(&endless).expect("json")),
        Err(CorpusError::Manifest(_))
    ));
    drop(writer);
    assert!(
        open_at(&base("mainnet-base-00001.erarb", 2 * BLOCKS_PER_ERA - 1)).is_err(),
        "another base"
    );
    let resumed = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA + 1,
    )
    .expect("resumed");
    assert_eq!(resumed.manifest().base.as_ref(), Some(&first));
    let mut manifest = resumed.manifest().clone();
    manifest.base = Some(base("mainnet-base-odd.erarb", BLOCKS_PER_ERA - 2));
    assert!(
        Manifest::parse(&serde_json::to_vec(&manifest).expect("json")).is_err(),
        "a base that does not end an era"
    );
}

/// Each write of a corpus manifest is a newer generation, numbered by the
/// time at least, so a corpus written again elsewhere continues the
/// sequence of the one before.
#[test]
fn each_manifest_write_is_a_newer_generation() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = ten_blocks(directory.path());
    let sequence = || {
        Manifest::read(directory.path())
            .expect("read")
            .expect("manifest")
            .sequence
    };
    let first = sequence();
    writer.push(&block(20)).expect("push");
    writer.flush().expect("flush");
    assert!(first > 1_700_000_000, "numbered by the time");
    assert!(sequence() > first);
}

/// A replay restarted within an era writes the era it would have written
/// straight through. A block that writes a slot without hashing its
/// preimage, as a pre-Cancun SELFDESTRUCT's wipe does, gains no preimage
/// from the blocks before it.
#[test]
fn a_replay_restarted_within_an_era_writes_the_same_era() {
    let preimage = Bytes::from([[0x12; 32], [0; 32]].concat());
    let base = U256::from_be_bytes(keccak256(&preimage).0);
    let stored = |slots: &[U256], preimages: &[Bytes]| {
        let mut token = AccountChanges::new(AlloyAddress::repeat_byte(0x33));
        token.storage_changes = slots
            .iter()
            .map(|slot| SlotChanges {
                slot: *slot,
                changes: vec![StorageChange {
                    block_access_index: BlockAccessIndex(1),
                    new_value: U256::ZERO,
                }],
            })
            .collect();
        vec![StateDiff::retro_account(token, preimages)]
    };
    let at = |number: u64| RetroBlock {
        number,
        hash: hash(number),
        parent_hash: hash(number - 1),
        timestamp: 1_500_000_000 + number,
        state_root: BlockHash::new([0x77; 32]),
        diffs: match number {
            5 => stored(&[base], std::slice::from_ref(&preimage)),
            6 => stored(&[base, base + U256::from(1)], &[]),
            _ => block(number).diffs,
        },
    };
    let root = |restart: Option<u64>| {
        let directory = tempfile::tempdir().expect("tempdir");
        let open = |next| {
            CorpusWriter::open(
                directory.path(),
                "mainnet",
                1,
                &BTreeSet::new(),
                &BTreeSet::new(),
                next,
            )
            .expect("writer")
        };
        let mut writer = open(5);
        for number in 5..=8 {
            if restart == Some(number) {
                writer.flush().expect("flush");
                writer = open(number);
            }
            writer.push(&at(number)).expect("push");
        }
        writer.flush().expect("flush");
        writer.manifest().files[0].content_root
    };
    let straight = root(None);
    for restart in 6..=8 {
        assert_eq!(
            root(Some(restart)),
            straight,
            "restarted at block {restart}"
        );
    }
}

/// An era written as runs of its blocks and merged is the file one write
/// of all its blocks writes, root for root: slots with preimages, and a key
/// changed in every block, split across the units of each run.
#[test]
fn runs_of_an_era_merge_into_the_eras_file() {
    const RUN: u64 = 1_024;
    let write = |directory: &std::path::Path, first: u64, last: u64| -> ManifestFile {
        let mut writer = CorpusWriter::open(
            directory,
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            first,
        )
        .expect("writer");
        for number in first..=last {
            writer.push(&block(number)).expect("push");
        }
        writer.flush().expect("flush");
        writer.manifest().files.last().cloned().expect("a file")
    };
    let whole = tempfile::tempdir().expect("tempdir");
    let era = write(whole.path(), BLOCKS_PER_ERA, 2 * BLOCKS_PER_ERA - 1);
    let directories: Vec<_> = (0..BLOCKS_PER_ERA / RUN)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let listed: Vec<ManifestFile> = directories
        .iter()
        .zip(0..)
        .map(|(directory, run)| {
            let first = BLOCKS_PER_ERA + run * RUN;
            write(directory.path(), first, first + RUN - 1)
        })
        .collect();
    let open = |run: usize| {
        EraFile::open(
            &directories[run].path().join(&listed[run].name),
            &listed[run].root,
        )
        .expect("run")
    };
    let runs: Vec<EraFile> = (0..listed.len()).map(open).collect();
    let out = tempfile::tempdir().expect("tempdir");
    let none: Vec<Option<ReadsFile>> = (0..runs.len()).map(|_| None).collect();
    let merged = merge_runs(&runs, &none, out.path(), "mainnet").expect("merge");
    assert_eq!(merged, era);
    assert!(
        merge_runs(&[open(0), open(2)], &[None, None], out.path(), "mainnet").is_err(),
        "runs with a gap"
    );
}

/// A corpus writer of everything for Mainnet in `directory`, continuing at
/// `next`.
fn mainnet_writer(directory: &std::path::Path, next: u64) -> CorpusWriter {
    CorpusWriter::open(
        directory,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        next,
    )
    .expect("writer")
}

/// The block ranges of the files `writer` lists.
fn ranges(writer: &CorpusWriter) -> Vec<(u64, u64)> {
    writer
        .manifest()
        .files
        .iter()
        .map(|file| (file.first_block, file.last_block))
        .collect()
}

/// How many era files `directory` holds.
fn era_files(directory: &std::path::Path) -> usize {
    std::fs::read_dir(directory)
        .expect("list")
        .filter(|entry| {
            entry
                .as_ref()
                .is_ok_and(|entry| entry.path().extension().is_some_and(|ext| ext == "erarb"))
        })
        .count()
}

/// An era being written is a file per run of its blocks: a flush rewrites
/// the run it is in and leaves the earlier ones, and the era's end merges
/// them into the file one write of all its blocks writes.
#[test]
fn an_open_era_is_written_as_runs_that_end_as_its_file() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = mainnet_writer(directory.path(), ERA);
    for number in ERA..ERA + 2 * RUN_BLOCKS + 10 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    assert_eq!(
        ranges(&writer),
        [
            (ERA, ERA + RUN_BLOCKS - 1),
            (ERA + RUN_BLOCKS, ERA + 2 * RUN_BLOCKS - 1),
            (ERA + 2 * RUN_BLOCKS, ERA + 2 * RUN_BLOCKS + 9)
        ]
    );
    let finished = writer.manifest().files[..2].to_vec();
    for number in ERA + 2 * RUN_BLOCKS + 10..ERA + 2 * RUN_BLOCKS + 20 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    assert_eq!(writer.manifest().files[..2], finished);
    assert_eq!(
        ranges(&writer)[2],
        (ERA + 2 * RUN_BLOCKS, ERA + 2 * RUN_BLOCKS + 19)
    );
    assert_eq!(
        era_files(directory.path()),
        3,
        "the run's earlier file is gone"
    );

    for number in ERA + 2 * RUN_BLOCKS + 20..2 * ERA {
        writer.push(&block(number)).expect("push");
    }
    let straight = tempfile::tempdir().expect("tempdir");
    let mut whole = RunWriter::new("mainnet", 1);
    for number in ERA..2 * ERA {
        whole.push(&block(number)).expect("push");
    }
    let whole = whole
        .write(straight.path())
        .expect("write")
        .expect("a file");
    assert_eq!(writer.manifest().files, [whole]);
    assert_eq!(era_files(directory.path()), 1, "the runs are gone");
}

/// A writer opened inside a run reloads that run alone, and drops the runs
/// after it, which the state has not executed.
#[test]
fn a_corpus_of_runs_is_cut_back_to_the_state() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = mainnet_writer(directory.path(), ERA);
    for number in ERA..ERA + 2 * RUN_BLOCKS + 50 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    drop(writer);
    let mut writer = mainnet_writer(directory.path(), ERA + RUN_BLOCKS + 101);
    for number in ERA + RUN_BLOCKS + 101..ERA + RUN_BLOCKS + 110 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    assert_eq!(
        ranges(&writer),
        [
            (ERA, ERA + RUN_BLOCKS - 1),
            (ERA + RUN_BLOCKS, ERA + RUN_BLOCKS + 109)
        ]
    );
    assert_eq!(era_files(directory.path()), 2);
    let listed = &writer.manifest().files[1];
    let run = EraFile::open(&directory.path().join(&listed.name), &listed.root).expect("run");
    let blocks = run.read_blocks(1 << 30).expect("blocks");
    assert_eq!(blocks.len(), 110);
    assert_eq!(blocks.first(), Some(&block(ERA + RUN_BLOCKS)));
    assert_eq!(blocks.last(), Some(&block(ERA + RUN_BLOCKS + 109)));

    // A state at a run's end continues with the next run.
    drop(writer);
    let mut writer = mainnet_writer(directory.path(), ERA + RUN_BLOCKS);
    writer.push(&block(ERA + RUN_BLOCKS)).expect("push");
    writer.flush().expect("flush");
    assert_eq!(
        ranges(&writer),
        [
            (ERA, ERA + RUN_BLOCKS - 1),
            (ERA + RUN_BLOCKS, ERA + RUN_BLOCKS)
        ]
    );
}

/// A state saved at an era's end may have had a commit pending through the
/// next era's end, with a run of the era after that written meanwhile: the
/// writer cuts those files back as it does any other the state lacks.
#[test]
fn a_run_written_past_a_pending_era_is_cut_back_to_the_state() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = mainnet_writer(directory.path(), 2 * ERA - 2);
    for number in 2 * ERA - 2..3 * ERA + RUN_BLOCKS {
        writer.push(&block(number)).expect("push");
    }
    assert_eq!(
        ranges(&writer),
        [
            (2 * ERA - 2, 2 * ERA - 1),
            (2 * ERA, 3 * ERA - 1),
            (3 * ERA, 3 * ERA + RUN_BLOCKS - 1)
        ]
    );
    drop(writer);
    let writer = mainnet_writer(directory.path(), 2 * ERA);
    assert_eq!(ranges(&writer), [(2 * ERA - 2, 2 * ERA - 1)]);
    assert_eq!(era_files(directory.path()), 1);
}

/// A stop between an era's last run and their merge leaves the era as runs:
/// the writer that opens the corpus next merges them.
#[test]
fn an_era_left_as_runs_is_merged_when_the_corpus_opens() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let mut files = Vec::new();
    let mut run = RunWriter::new("mainnet", 1);
    for number in ERA..2 * ERA {
        run.push(&block(number)).expect("push");
        if number % RUN_BLOCKS == RUN_BLOCKS - 1 {
            files.extend(run.write(directory.path()).expect("write"));
        }
    }
    assert_eq!(files.len(), 8);
    Manifest {
        format: leani_retro_bal::FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        bundles: Vec::new(),
        base: None,
        anchor: None,
        owners: Vec::new(),
        contracts: Vec::new(),
        files,
    }
    .write(directory.path())
    .expect("manifest");

    let straight = tempfile::tempdir().expect("tempdir");
    let mut whole = RunWriter::new("mainnet", 1);
    for number in ERA..2 * ERA {
        whole.push(&block(number)).expect("push");
    }
    let whole = whole
        .write(straight.path())
        .expect("write")
        .expect("a file");
    let writer = mainnet_writer(directory.path(), 2 * ERA);
    assert_eq!(writer.manifest().files, std::slice::from_ref(&whole));
    assert_eq!(
        Manifest::read(directory.path())
            .expect("read")
            .expect("manifest")
            .files,
        [whole]
    );
    assert_eq!(era_files(directory.path()), 1);
}

/// Block `number` as the whole access list its header commits to holds it,
/// and the list's bytes: a slot written and others read, a balance, an
/// account only accessed and one only read from.
fn listed(number: u64) -> (RetroBlock, Vec<u8>) {
    let mut token = AccountChanges::new(AlloyAddress::repeat_byte(0x33));
    token.storage_changes = vec![SlotChanges {
        slot: U256::from(1),
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(number),
        }],
    }];
    token.storage_reads = vec![U256::from(2), U256::from(3 + number % 3)];
    let mut sender = AccountChanges::new(AlloyAddress::repeat_byte(0x55));
    sender.balance_changes = vec![BalanceChange {
        block_access_index: BlockAccessIndex(1),
        post_balance: U256::from(number * 10),
    }];
    let accessed = AccountChanges::new(AlloyAddress::repeat_byte(0x66));
    let mut reader = AccountChanges::new(AlloyAddress::repeat_byte(0x77));
    reader.storage_reads = vec![U256::from(9)];
    let list = alloy_rlp::encode(vec![token, sender, accessed, reader]);
    let block = RetroBlock {
        number,
        hash: hash(number),
        parent_hash: hash(number - 1),
        timestamp: 1_500_000_000 + number,
        state_root: BlockHash::new([0x77; 32]),
        diffs: StateDiff::from_block_access_list(&list).expect("list"),
    };
    (block, list)
}

/// Each block's list `listed`'s era file and reads file rebuild.
fn rebuilt(directory: &std::path::Path, listed: &ManifestFile) -> Vec<(u64, Vec<u8>)> {
    let era = EraFile::open(&directory.join(&listed.name), &listed.root).expect("era");
    let reads = listed.reads.as_ref().expect("reads listed");
    let reads = ReadsFile::open(&directory.join(&reads.name), &reads.root).expect("reads");
    let mut lists = Vec::new();
    era.access_lists(&reads, |number, block_hash, list| {
        assert_eq!(block_hash, hash(number));
        lists.push((number, list.to_vec()));
        Ok(())
    })
    .expect("lists");
    lists
}

fn sepolia_writer(directory: &std::path::Path, next: u64) -> CorpusWriter {
    CorpusWriter::open(
        directory,
        "sepolia",
        11_155_111,
        &BTreeSet::new(),
        &BTreeSet::new(),
        next,
    )
    .expect("writer")
}

#[test]
fn an_era_of_whole_lists_rebuilds_each_list_from_its_file_and_reads() {
    let directory = tempfile::tempdir().expect("tempdir");
    let first = BLOCKS_PER_ERA;
    let mut writer = sepolia_writer(directory.path(), first);
    for number in first..first + 9 {
        writer.push(&listed(number).0).expect("push");
    }
    writer.flush().expect("flush");
    let file = &writer.manifest().files[0];
    assert_eq!(
        rebuilt(directory.path(), file),
        (first..first + 9)
            .map(|number| (number, listed(number).1))
            .collect::<Vec<_>>()
    );
    let reloaded = Manifest::read(directory.path())
        .expect("read")
        .expect("manifest");
    assert_eq!(reloaded.files[0].reads, file.reads);
}

/// A replay writes a block that commits to its list with the preimages its
/// execution hashed, which lists from peers lack: the changes and the reads
/// are those of the lists, and the preimages attribute the written slot.
#[test]
fn an_era_of_explained_lists_shares_its_changes_and_reads_with_the_lists() {
    use alloy_rlp::Decodable as _;

    let first = BLOCKS_PER_ERA;
    let owner = AlloyAddress::repeat_byte(0xaa);
    let mut key = [0u8; 64];
    key[12..32].copy_from_slice(owner.as_slice());
    let slot = U256::from_be_bytes(keccak256(key).0);
    let explained = |number: u64, preimages: &[Bytes]| {
        let (mut block, list) = listed(number);
        let mut accounts = Vec::<AccountChanges>::decode(&mut list.as_slice()).expect("list");
        accounts[0].storage_changes[0].slot = slot;
        block.diffs = accounts
            .iter()
            .map(|account| {
                let carried = if account.storage_changes.is_empty() {
                    &[][..]
                } else {
                    preimages
                };
                StateDiff::listed_account(account, carried)
            })
            .collect();
        (block, alloy_rlp::encode(&accounts))
    };
    let written = |preimages: &[Bytes]| {
        let directory = tempfile::tempdir().expect("tempdir");
        let mut writer = sepolia_writer(directory.path(), first);
        let mut lists = Vec::new();
        for number in first..first + 9 {
            let (block, list) = explained(number, preimages);
            writer.push(&block).expect("push");
            lists.push((number, list));
        }
        writer.flush().expect("flush");
        let file = writer.manifest().files[0].clone();
        assert_eq!(rebuilt(directory.path(), &file), lists);
        (directory, file)
    };
    let (replayed_directory, replayed) = written(&[Bytes::copy_from_slice(&key)]);
    let (listed_directory, from_lists) = written(&[]);
    let open = |directory: &tempfile::TempDir, file: &ManifestFile| {
        EraFile::open_local(directory.path(), file, Listing::Corpus, 11_155_111).expect("era")
    };
    let (ours, theirs) = (
        open(&replayed_directory, &replayed),
        open(&listed_directory, &from_lists),
    );
    assert_eq!(ours.changes_root(), theirs.changes_root());
    assert_ne!(ours.content_root(), theirs.content_root());
    assert_eq!(
        replayed.reads.as_ref().map(|reads| reads.root),
        from_lists.reads.as_ref().map(|reads| reads.root)
    );
    let token = Address::new([0x33; 20]);
    let owner = Address::new(owner.into_array());
    assert_eq!(
        ours.owned_slots(&owner).expect("owned"),
        vec![(token, slot.to_be_bytes::<32>())]
    );
    assert_eq!(theirs.owned_slots(&owner).expect("owned"), Vec::new());
}

#[test]
fn an_era_of_writes_only_has_no_reads() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    assert_eq!(writer.manifest().files[0].reads, None);
}

#[test]
fn a_block_of_writes_after_one_of_its_whole_list_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let first = BLOCKS_PER_ERA;
    let mut writer = sepolia_writer(directory.path(), first);
    writer.push(&listed(first).0).expect("push");
    let mut next = block(first + 1);
    next.parent_hash = hash(first);
    assert!(writer.push(&next).is_err());
}

/// Blocks without diffs follow whole lists in a run of their own as they do
/// within one: the era's runs still merge, into one reads file.
#[test]
fn a_run_without_diffs_after_whole_lists_merges_into_the_era() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let first = 2 * ERA - RUN_BLOCKS - 4;
    let mut writer = sepolia_writer(directory.path(), first);
    for number in first..first + 4 {
        writer.push(&listed(number).0).expect("push");
    }
    for number in first + 4..2 * ERA {
        let mut empty = listed(number).0;
        empty.diffs.clear();
        writer.push(&empty).expect("push");
    }
    assert_eq!(ranges(&writer), [(first, 2 * ERA - 1)]);
    assert!(writer.manifest().files[0].reads.is_some());
}

#[test]
fn a_replay_restarted_within_an_era_keeps_its_reads() {
    let directory = tempfile::tempdir().expect("tempdir");
    let first = BLOCKS_PER_ERA;
    for (from, to) in [(first, first + 4), (first + 4, first + 9)] {
        let mut writer = sepolia_writer(directory.path(), from);
        for number in from..to {
            writer.push(&listed(number).0).expect("push");
        }
        writer.flush().expect("flush");
    }
    let manifest = Manifest::read(directory.path())
        .expect("read")
        .expect("manifest");
    assert_eq!(manifest.files.len(), 1);
    assert_eq!(
        rebuilt(directory.path(), &manifest.files[0]),
        (first..first + 9)
            .map(|number| (number, listed(number).1))
            .collect::<Vec<_>>()
    );
}

#[test]
fn runs_with_reads_merge_into_the_eras_reads() {
    let first = BLOCKS_PER_ERA;
    let directories: Vec<_> = (0..2)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    let mut runs = Vec::new();
    let mut reads = Vec::new();
    for (directory, (from, to)) in directories
        .iter()
        .zip([(first, first + 5), (first + 5, first + 9)])
    {
        let mut writer = sepolia_writer(directory.path(), from);
        for number in from..to {
            writer.push(&listed(number).0).expect("push");
        }
        writer.flush().expect("flush");
        let file = writer.manifest().files[0].clone();
        runs.push(EraFile::open(&directory.path().join(&file.name), &file.root).expect("run"));
        let side = file.reads.expect("reads");
        reads.push(Some(
            ReadsFile::open(&directory.path().join(&side.name), &side.root).expect("reads"),
        ));
    }
    let out = tempfile::tempdir().expect("tempdir");
    let merged = merge_runs(&runs, &reads, out.path(), "sepolia").expect("merge");
    assert_eq!(
        rebuilt(out.path(), &merged),
        (first..first + 9)
            .map(|number| (number, listed(number).1))
            .collect::<Vec<_>>()
    );
}

/// An era written key by key answers for an address alone: its own changes
/// and the slots other contracts key by it, in every block of the file.
#[test]
fn an_era_answers_for_an_address_and_the_slots_keyed_by_it() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..=40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let file = writer.manifest().files[0].clone();
    let era = EraFile::open_local(directory.path(), &file, Listing::Corpus, 1).expect("era");

    let blocks = era
        .read_addresses(&[owner(25)], &[], usize::MAX)
        .expect("owner's blocks");
    assert_eq!(blocks.len(), 31, "every block of the file, with its header");
    for found in &blocks {
        let whole = block(found.number);
        assert_eq!(
            (found.hash, found.parent_hash),
            (whole.hash, whole.parent_hash)
        );
        let expected = if found.number == 25 {
            vec![whole.diffs[0].clone()]
        } else {
            Vec::new()
        };
        assert_eq!(found.diffs, expected, "block {}", found.number);
    }

    let sender = Address::new([0x55; 20]);
    let blocks = era
        .read_addresses(&[sender], &[], usize::MAX)
        .expect("sender's blocks");
    for found in &blocks {
        assert_eq!(found.diffs, vec![block(found.number).diffs[1].clone()]);
    }
}

/// A point read takes one key's changes, each with its block, its block
/// access index and the value after it, from the unit the key index locates;
/// a key the file does not hold has none.
#[test]
fn an_era_answers_one_keys_changes_in_block_order() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..=40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let file = writer.manifest().files[0].clone();
    let era = EraFile::open_local(directory.path(), &file, Listing::Corpus, 1).expect("era");
    let cache = RecordCache::new(1 << 20);
    let sender = Address::new([0x55; 20]);
    let word = |value: u64| ChangeValue::Word(U256::from(value).to_be_bytes());
    let balances: Vec<Change> = (10..=40)
        .map(|number| Change {
            block: number,
            index: 1,
            value: word(number * 10),
        })
        .collect();
    for _ in 0..2 {
        assert_eq!(
            era.changes(&sender, Field::Balance, &cache)
                .expect("balances"),
            balances
        );
    }
    let mut key = [0; 32];
    key[12..].copy_from_slice(&owner(25).0);
    let slot = keccak256([key, [0; 32]].concat()).0;
    let token = Address::new([0x33; 20]);
    assert_eq!(
        era.changes(&token, Field::Storage(slot), &cache)
            .expect("slot"),
        vec![Change {
            block: 25,
            index: 1,
            value: word(25),
        }]
    );
    assert!(
        era.changes(&sender, Field::Nonce, &cache)
            .expect("nonce")
            .is_empty()
    );
    assert!(
        era.changes(&token, Field::Storage([7; 32]), &cache)
            .expect("slot")
            .is_empty()
    );
    assert!(
        era.changes(&owner(3), Field::Balance, &cache)
            .expect("absent")
            .is_empty()
    );
    assert_eq!(
        era.header(25, &RecordCache::new(0)).expect("header"),
        Some((hash(25), 1_500_000_025, BlockHash::new([0x77; 32])))
    );
    assert_eq!(
        era.header(41, &RecordCache::new(0)).expect("past the file"),
        None
    );
}

/// A period file of consecutive eras holds each key's last change in them,
/// by its block and block access index, and reads as an era file does.
#[test]
fn a_period_file_holds_each_keys_last_change() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        FIRST,
    )
    .expect("writer");
    for number in FIRST..=LAST {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let eras: Vec<EraFile> = writer
        .manifest()
        .files
        .iter()
        .map(|file| EraFile::open_local(directory.path(), file, Listing::Corpus, 1).expect("era"))
        .collect();
    assert_eq!(eras.len(), 2);
    let compacted =
        compact_eras(&eras, Compaction::Period, directory.path(), "period").expect("compact");
    let period = open_compacted(directory.path(), &compacted);
    assert_eq!((period.first_block(), period.last_block()), (FIRST, LAST));
    let cache = RecordCache::new(1 << 20);
    let word = |value: u64| ChangeValue::Word(U256::from(value).to_be_bytes());
    assert_eq!(
        period
            .changes(&Address::new([0x55; 20]), Field::Balance, &cache)
            .expect("balance"),
        vec![Change {
            block: LAST,
            index: u64::MAX,
            value: word(LAST * 10),
        }]
    );
    for number in [FIRST, BLOCKS_PER_ERA - 1, BLOCKS_PER_ERA, LAST] {
        let mut key = [0; 32];
        key[12..].copy_from_slice(&owner(number).0);
        let slot = keccak256([key, [0; 32]].concat()).0;
        assert_eq!(
            period
                .changes(&Address::new([0x33; 20]), Field::Storage(slot), &cache)
                .expect("slot"),
            vec![Change {
                block: LAST,
                index: u64::MAX,
                value: word(number),
            }]
        );
        assert!(period.may_contain(&owner(number), &cache).expect("filter"));
    }
    assert_eq!(
        period
            .header(FIRST, &RecordCache::new(0))
            .expect("no per-block headers"),
        None
    );
}

/// An era's address filter holds the addresses of its keys and those its
/// owner index attributes slots to; its key filter holds every key the era
/// changed. Both rule out the others: here an owner of another era and the
/// sender's nonce, which no block changed.
#[test]
fn an_eras_filters_hold_its_addresses_and_keys_and_rule_out_others() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    let file = &writer.manifest().files[0];
    let era = EraFile::open_local(directory.path(), file, Listing::Corpus, 1).expect("era");
    let cache = RecordCache::new(1 << 20);
    let sender = Address::new([0x55; 20]);
    let may_contain = |address| era.may_contain(&address, &cache).expect("filter");
    assert!(may_contain(sender) && may_contain(owner(15)));
    assert!(!may_contain(owner(3)));
    assert!(
        era.may_change(&sender, Field::Balance, &cache)
            .expect("filter")
    );
    assert!(
        !era.may_change(&sender, Field::Nonce, &cache)
            .expect("filter")
    );
    for number in 10..20 {
        let mut key = [0; 32];
        key[12..].copy_from_slice(&owner(number).0);
        let slot = keccak256([key, [0; 32]].concat()).0;
        assert!(
            era.may_change(&Address::new([0x33; 20]), Field::Storage(slot), &cache)
                .expect("filter")
        );
    }
}

/// A filter chunk that does not hash to its chunk hash is refused, rather
/// than taken to rule a key in or out.
#[test]
fn a_filter_chunk_that_does_not_match_its_hash_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    let file = writer.manifest().files[0].clone();
    let path = directory
        .path()
        .join(&file.sidecar.as_ref().expect("sidecar").name);
    let mut bytes = std::fs::read(&path).expect("read");
    let (filter, _) = records(&bytes, *b"KF")[0];
    bytes[filter] ^= 1;
    std::fs::write(&path, bytes).expect("write");
    let era = EraFile::open_local(directory.path(), &file, Listing::Corpus, 1)
        .expect("its footer still hashes to the root");
    let cache = RecordCache::new(1 << 20);
    assert!(matches!(
        era.may_change(&Address::new([0x55; 20]), Field::Balance, &cache),
        Err(CorpusError::Invalid { .. })
    ));
}

/// A base holds every key's last value from genesis on and leaves out the
/// keys whose last value is zero, which a read takes them as; it holds no
/// owner index, and only eras from genesis on make one.
#[test]
fn a_base_holds_the_state_after_its_last_block() {
    let account = |byte: u8, value: u64| {
        let mut changes = AccountChanges::new(AlloyAddress::repeat_byte(byte));
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(value),
        }];
        StateDiff::retro_account(changes, &[])
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    for number in 0..20 {
        let mut diffs = vec![account(0x55, number + 1)];
        match number {
            5 => diffs.push(account(0x66, 7)),
            9 => diffs.push(account(0x66, 0)),
            _ => {}
        }
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: if number == 0 {
                    BlockHash::ZERO
                } else {
                    hash(number - 1)
                },
                timestamp: 1_500_000_000 + number,
                state_root: BlockHash::new([0x77; 32]),
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let file = &writer.manifest().files[0];
    let era = EraFile::open_local(directory.path(), file, Listing::Corpus, 1).expect("era");
    let compacted = compact_eras(
        std::slice::from_ref(&era),
        Compaction::Base,
        directory.path(),
        "base",
    )
    .expect("base");
    let base = open_compacted(directory.path(), &compacted);
    let cache = RecordCache::new(1 << 20);
    assert_eq!(
        base.changes(&Address::new([0x55; 20]), Field::Balance, &cache)
            .expect("balance"),
        vec![Change {
            block: 19,
            index: u64::MAX,
            value: ChangeValue::Word(U256::from(20).to_be_bytes()),
        }]
    );
    assert!(
        base.changes(&Address::new([0x66; 20]), Field::Balance, &cache)
            .expect("zeroed")
            .is_empty()
    );
    assert!(
        base.owned_slots(&Address::new([0x55; 20]))
            .expect("owner index")
            .is_empty()
    );

    let mut later = CorpusWriter::open(
        &directory.path().join("later"),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA,
    )
    .expect("writer");
    later.push(&block(BLOCKS_PER_ERA)).expect("push");
    later.flush().expect("flush");
    let file = &later.manifest().files[0];
    let era = EraFile::open_local(&directory.path().join("later"), file, Listing::Corpus, 1)
        .expect("era");
    assert!(compact_eras(&[era], Compaction::Base, directory.path(), "base").is_err());
}

/// Where an account with nothing in it starts or stops existing reads back
/// from its era file, the blocks rebuilt from it, a period and a base.
#[test]
fn an_empty_accounts_existence_reads_back_from_eras_periods_and_bases() {
    let flip = |block_access_index, exists| leani_primitives::EmptyAccountChange {
        block_access_index,
        exists,
    };
    let existing = |byte: u8, existence: &[leani_primitives::EmptyAccountChange]| {
        StateDiff::retro_account_existing(
            AccountChanges::new(AlloyAddress::repeat_byte(byte)),
            &[],
            existence,
        )
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    for number in 0..10 {
        let diffs = match number {
            3 => vec![existing(0x66, &[flip(1, true)])],
            4 => vec![existing(0x77, &[flip(2, true)])],
            7 => vec![existing(0x66, &[flip(2, false)])],
            _ => Vec::new(),
        };
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: if number == 0 {
                    BlockHash::ZERO
                } else {
                    hash(number - 1)
                },
                timestamp: 1_500_000_000 + number,
                state_root: BlockHash::new([0x77; 32]),
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let file = &writer.manifest().files[0];
    let era = EraFile::open_local(directory.path(), file, Listing::Corpus, 1).expect("era");
    let cache = RecordCache::new(1 << 20);
    let word = |value: u64| ChangeValue::Word(U256::from(value).to_be_bytes());
    let (cleared, kept) = (Address::new([0x66; 20]), Address::new([0x77; 20]));
    assert_eq!(
        era.changes(&cleared, Field::Existence, &cache)
            .expect("existence"),
        vec![
            Change {
                block: 3,
                index: 1,
                value: word(1),
            },
            Change {
                block: 7,
                index: 2,
                value: word(0),
            },
        ]
    );
    let blocks = era.read_blocks(1 << 20).expect("blocks");
    assert_eq!(blocks[7].diffs, vec![existing(0x66, &[flip(2, false)])]);

    let period = compact_eras(
        std::slice::from_ref(&era),
        Compaction::Period,
        directory.path(),
        "p",
    )
    .expect("period");
    let period = open_compacted(directory.path(), &period);
    let last = |file: &EraFile, address| {
        file.changes(address, Field::Existence, &cache)
            .expect("existence")
            .into_iter()
            .map(|change| change.value)
            .collect::<Vec<_>>()
    };
    assert_eq!(last(&period, &cleared), [word(0)]);
    assert_eq!(last(&period, &kept), [word(1)]);
    let base = compact_eras(
        std::slice::from_ref(&era),
        Compaction::Base,
        directory.path(),
        "b",
    )
    .expect("base");
    let base = open_compacted(directory.path(), &base);
    assert!(last(&base, &cleared).is_empty());
    assert_eq!(last(&base, &kept), [word(1)]);
}

/// An address index lists the eras that hold each address, by its own
/// changes or by slots attributed to it, names the era files it was built
/// from, and lists nothing for an address no era holds.
#[test]
fn an_address_index_lists_the_eras_holding_each_address() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    let sender = |number: u64| {
        let mut changes = AccountChanges::new(AlloyAddress::repeat_byte(0x55));
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(number),
        }];
        StateDiff::retro_account(changes, &[])
    };
    for number in 0..3 * BLOCKS_PER_ERA {
        let diffs = match number {
            5 | 16_390 => vec![sender(number)],
            // A token balance held by `owner(8_200)`, and the sender.
            8_200 => block(8_200).diffs,
            _ => Vec::new(),
        };
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_500_000_000 + number,
                state_root: BlockHash::new([0x77; 32]),
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let eras: Vec<EraFile> = writer
        .manifest()
        .files
        .iter()
        .map(|file| EraFile::open_local(directory.path(), file, Listing::Corpus, 1).expect("era"))
        .collect();
    assert_eq!(eras.len(), 3);
    let path = directory.path().join("addresses.index");
    let root = write_address_index(&eras, 2, &path).expect("index");
    let index = AddressIndex::open(
        std::sync::Arc::new(std::fs::File::open(&path).expect("open")),
        &path,
        &root.into(),
    )
    .expect("index");
    let cache = RecordCache::new(1 << 20);
    let eras_of = |address: Address| index.eras(&address, &cache).expect("eras");
    assert_eq!(eras_of(Address::new([0x55; 20])), [0, 1, 2]);
    assert_eq!(eras_of(owner(8_200)), [1]);
    assert_eq!(eras_of(Address::new([0x33; 20])), [1]);
    assert_eq!(eras_of(Address::new([0x99; 20])), Vec::<u64>::new());
    let roots: Vec<_> = eras.iter().map(EraFile::content_root).collect();
    assert!(index.covers(&roots));
    assert!(!index.covers(&roots[..2]));
    assert!(!index.covers(&[roots[0], roots[2], roots[1]]));
}

/// A file cut short ends in no footer, so it is refused, not misread.
#[test]
fn a_truncated_era_file_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    let file = writer.manifest().files[0].clone();
    let path = directory.path().join(&file.name);
    let bytes = std::fs::read(&path).expect("read");
    std::fs::write(&path, &bytes[..bytes.len() - 1]).expect("truncate");
    assert!(matches!(
        EraFile::open(&path, &file.root),
        Err(CorpusError::Invalid { .. })
    ));
}

/// A file opens only by the root its manifest lists.
#[test]
fn an_era_file_opened_by_another_root_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let writer = ten_blocks(directory.path());
    let file = writer.manifest().files[0].clone();
    let path = directory.path().join(&file.name);
    EraFile::open(&path, &file.root).expect("its own root");
    let mut other = file.root;
    other.0[0] ^= 1;
    let error = EraFile::open(&path, &other).expect_err("another root");
    assert!(error.to_string().contains("root"), "{error}");
}

/// A request for some addresses reads only their keys from a corpus that
/// keeps everything, and says its diffs are complete for those addresses.
#[tokio::test]
async fn a_request_for_an_address_is_served_from_its_keys() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..=40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let scope = FilterScope {
        addresses: vec![owner(25)],
        ..FilterScope::default()
    };
    let range = BlockRange::new(BlockNumber(20), BlockNumber(30)).expect("range");
    let plan = source
        .plan(&DataRequest {
            allow_filtered: true,
            filters: FilterSet {
                scope: scope.clone(),
                ..FilterSet::default()
            },
            ..request(range, CapabilitySet::of(Capability::StateDiffs))
        })
        .await
        .expect("plan");
    let frames = source
        .open(&plan.chunks[0], budget(), CancellationToken::new())
        .await
        .expect("open")
        .try_collect::<Vec<_>>()
        .await
        .expect("frames");
    assert_eq!(
        frames
            .iter()
            .map(|frame| frame.block.number.0)
            .collect::<Vec<_>>(),
        (20..=30).collect::<Vec<_>>()
    );
    for frame in &frames {
        let expected = if frame.block.number.0 == 25 {
            vec![block(25).diffs[0].clone()]
        } else {
            Vec::new()
        };
        assert_eq!(
            frame.state_diffs,
            Material::Filtered {
                value: expected,
                scope: scope.clone(),
                completeness: Completeness::DatasetDeclared,
            }
        );
    }
}

/// A request for some slots reads only their keys from a corpus that keeps
/// everything, and says its diffs are complete for those slots.
#[tokio::test]
async fn a_request_for_some_slots_is_served_from_their_keys() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..=40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let token = Address::new([0x33; 20]);
    let mut key = [0; 32];
    key[12..].copy_from_slice(&owner(25).0);
    let slot = keccak256([key, [0; 32]].concat()).0;
    let range = BlockRange::new(BlockNumber(20), BlockNumber(30)).expect("range");
    // Slots alone cut the diffs of every account down to them.
    for addresses in [vec![token], Vec::new()] {
        let scope = FilterScope {
            addresses,
            slots: vec![(token, slot)],
            ..FilterScope::default()
        };
        let plan = source
            .plan(&DataRequest {
                allow_filtered: true,
                filters: FilterSet {
                    scope: scope.clone(),
                    ..FilterSet::default()
                },
                ..request(range, CapabilitySet::of(Capability::StateDiffs))
            })
            .await
            .expect("plan");
        let frames = source
            .open(&plan.chunks[0], budget(), CancellationToken::new())
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("frames");
        assert_eq!(
            frames
                .iter()
                .map(|frame| frame.block.number.0)
                .collect::<Vec<_>>(),
            (20..=30).collect::<Vec<_>>()
        );
        for frame in &frames {
            let expected = if frame.block.number.0 == 25 {
                vec![block(25).diffs[0].clone()]
            } else {
                Vec::new()
            };
            assert_eq!(
                frame.state_diffs,
                Material::Filtered {
                    value: expected,
                    scope: scope.clone(),
                    completeness: Completeness::DatasetDeclared,
                },
                "block {} of {scope:?}",
                frame.block.number.0
            );
        }
    }
}

/// A sparse request sends its range's first and last blocks and the blocks
/// that change its slots, each listing the hashes of the blocks left out
/// before it.
#[tokio::test]
async fn a_sparse_request_sends_the_range_ends_and_the_blocks_that_change_its_slots() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..=40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let token = Address::new([0x33; 20]);
    let mut key = [0; 32];
    key[12..].copy_from_slice(&owner(25).0);
    let slot = keccak256([key, [0; 32]].concat()).0;
    let range = BlockRange::new(BlockNumber(20), BlockNumber(30)).expect("range");
    let plan = source
        .plan(&DataRequest {
            allow_filtered: true,
            filters: FilterSet {
                scope: FilterScope {
                    addresses: vec![token],
                    slots: vec![(token, slot)],
                    ..FilterScope::default()
                },
                ..FilterSet::default()
            },
            sparse: true,
            ..request(range, CapabilitySet::of(Capability::StateDiffs))
        })
        .await
        .expect("plan");
    let frames = source
        .open(&plan.chunks[0], budget(), CancellationToken::new())
        .await
        .expect("open")
        .try_collect::<Vec<_>>()
        .await
        .expect("frames");
    assert!(source.leaves_blocks_out());
    let sent = |frame: &BlockFrame| (frame.block.number.0, frame.skipped.clone());
    assert_eq!(
        frames.iter().map(sent).collect::<Vec<_>>(),
        vec![
            (20, Vec::new()),
            (25, (21..=24).map(hash).collect()),
            (30, (26..=29).map(hash).collect()),
        ]
    );
    for frame in &frames[1..] {
        assert_eq!(Some(&frame.block.parent_hash), frame.skipped.last());
    }
}

/// A sampled request sends its range's ends and the last block of each
/// period, each frame carrying every key's last change since the frame
/// before it.
#[tokio::test]
async fn a_sampled_request_folds_each_key_into_its_sample_block() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..=40 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let (token, sender) = (Address::new([0x33; 20]), Address::new([0x55; 20]));
    let range = BlockRange::new(BlockNumber(20), BlockNumber(30)).expect("range");
    let plan = source
        .plan(&DataRequest {
            allow_filtered: true,
            filters: FilterSet {
                scope: FilterScope {
                    addresses: vec![token, sender],
                    sampling: Some(Sampling::Blocks(5)),
                    ..FilterScope::default()
                },
                ..FilterSet::default()
            },
            sparse: true,
            ..request(range, CapabilitySet::of(Capability::StateDiffs))
        })
        .await
        .expect("plan");
    let frames = source
        .open(&plan.chunks[0], budget(), CancellationToken::new())
        .await
        .expect("open")
        .try_collect::<Vec<_>>()
        .await
        .expect("frames");
    let sent = |frame: &BlockFrame| (frame.block.number.0, frame.skipped.clone());
    assert_eq!(
        frames.iter().map(sent).collect::<Vec<_>>(),
        vec![
            (20, Vec::new()),
            (24, (21..=23).map(hash).collect()),
            (29, (25..=28).map(hash).collect()),
            (30, Vec::new()),
        ]
    );
    for (frame, since) in frames.iter().zip([20, 21, 25, 30]) {
        let through = frame.block.number.0;
        let Material::Filtered { value, scope, .. } = &frame.state_diffs else {
            panic!("block {through} carries filtered diffs");
        };
        assert_eq!(scope.sampling, Some(Sampling::Blocks(5)));
        let changes_of = |address| {
            value
                .iter()
                .find(|diff| diff.address == address)
                .expect("a diff of the address")
                .account_writes()
                .expect("decoded diff")
        };
        let (balance, _) = changes_of(sender);
        assert_eq!(
            balance
                .balance_changes
                .iter()
                .map(|change| change.post_balance)
                .collect::<Vec<_>>(),
            vec![U256::from(through * 10)],
            "block {through}"
        );
        let (slots, preimages) = changes_of(token);
        let mut values = slots
            .storage_changes
            .iter()
            .flat_map(|slot| slot.changes.iter().map(|change| change.new_value))
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(
            values,
            (since..=through).map(U256::from).collect::<Vec<_>>(),
            "block {through}"
        );
        assert_eq!(preimages.len(), values.len(), "block {through}");
    }
}

/// The payload offsets and lengths of a file's `kind` records, in file order.
fn records(bytes: &[u8], kind: [u8; 2]) -> Vec<(usize, usize)> {
    let mut found = Vec::new();
    let mut at = 0;
    while at + 8 <= bytes.len() {
        let length = u32::from_le_bytes(bytes[at + 2..at + 6].try_into().expect("length"));
        let length = usize::try_from(length).expect("length");
        if bytes[at..at + 2] == kind {
            found.push((at + 8, length));
        }
        at += 8 + length;
    }
    found
}

/// The frames a request scoped to `address` gets for `range`.
async fn frames_for(
    source: &RetroBalSource,
    range: BlockRange,
    address: Address,
) -> Result<Vec<leani_primitives::BlockFrame>, SourceError> {
    let plan = source
        .plan(&DataRequest {
            allow_filtered: true,
            filters: FilterSet {
                scope: FilterScope {
                    addresses: vec![address],
                    ..FilterScope::default()
                },
                ..FilterSet::default()
            },
            ..request(range, CapabilitySet::of(Capability::StateDiffs))
        })
        .await?;
    source
        .open(&plan.chunks[0], budget(), CancellationToken::new())
        .await?
        .try_collect()
        .await
}

/// A destruction zeroes a contract's slots without the hashing that names
/// their owners, so the era it falls in attributes none of them: a request
/// for an owner still gets the contract's code change there with the slots
/// an earlier era attributed to the owner.
#[tokio::test]
async fn a_request_for_an_owner_follows_its_slots_into_a_later_destruction() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        FIRST,
    )
    .expect("writer");
    let destruction = BLOCKS_PER_ERA + 5;
    let mut gone = AccountChanges::new(AlloyAddress::repeat_byte(0x33));
    gone.code_changes = vec![CodeChange::new(BlockAccessIndex(1), Bytes::new())];
    gone.storage_changes = block(FIRST).diffs[0]
        .account_writes()
        .expect("writes")
        .0
        .storage_changes;
    gone.storage_changes[0].changes[0].new_value = U256::ZERO;
    let gone = StateDiff::retro_account(gone, &[]);
    for number in FIRST..=LAST {
        let mut pushed = block(number);
        if number == destruction {
            pushed.diffs[0] = gone.clone();
        }
        writer.push(&pushed).expect("push");
    }
    writer.flush().expect("flush");
    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let range = BlockRange::new(BlockNumber(BLOCKS_PER_ERA), BlockNumber(LAST)).expect("range");

    let frames = frames_for(&source, range, owner(FIRST))
        .await
        .expect("frames");

    let changed: Vec<(u64, Vec<StateDiff>)> = frames
        .into_iter()
        .filter_map(|frame| match frame.state_diffs {
            Material::Filtered { value, .. } if !value.is_empty() => {
                Some((frame.block.number.0, value))
            }
            _ => None,
        })
        .collect();
    assert_eq!(changed, [(destruction, vec![gone])]);
}

/// A read checks each record it takes against the hash in the entry that
/// locates it, so a file serves the keys of its intact units while one it
/// does not read is damaged, and refuses those of the damaged unit.
#[tokio::test]
async fn a_request_checks_the_units_it_reads() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    let early = AlloyAddress::repeat_byte(0x11);
    for number in 10..2_010 {
        let mut block = block(number);
        if number == 15 {
            let mut account = AccountChanges::new(early);
            account.balance_changes = vec![BalanceChange {
                block_access_index: BlockAccessIndex(1),
                post_balance: U256::from(7),
            }];
            block
                .diffs
                .insert(0, StateDiff::retro_account(account, &[]));
        }
        writer.push(&block).expect("push");
    }
    writer.flush().expect("flush");
    let path = directory.path().join(&writer.manifest().files[0].name);
    let mut bytes = std::fs::read(&path).expect("read");
    let units = records(&bytes, *b"RK");
    assert!(units.len() > 2, "the era spans several key units");
    // Keys sort by address, so the last unit holds the sender's balance and
    // the first one the early account's.
    let (offset, length) = units[units.len() - 1];
    bytes[offset + length / 2] ^= 1;
    std::fs::write(&path, bytes).expect("write");

    let source = RetroBalSource::open(SourceId::new("corpus").expect("id"), directory.path())
        .expect("source");
    let range = BlockRange::new(BlockNumber(10), BlockNumber(2_009)).expect("range");
    let frames = frames_for(&source, range, Address::new([0x11; 20]))
        .await
        .expect("the early account's unit is intact");
    let Material::Filtered { value, .. } = &frames[5].state_diffs else {
        panic!("filtered diffs");
    };
    assert_eq!(value.len(), 1, "block 15 changes the early account");
    assert!(matches!(
        frames_for(&source, range, Address::new([0x55; 20])).await,
        Err(SourceError::CorruptFrame(_))
    ));
}

/// Block `number` writes one token slot that eight nested preimages explain,
/// the same in every block.
fn nested(number: u64) -> RetroBlock {
    let mut preimages = Vec::new();
    let mut inner = [0; 32];
    for level in 0..8 {
        let mut word = [0; 32];
        word[31] = level;
        let preimage = Bytes::from([word, inner].concat());
        inner = keccak256(&preimage).0;
        preimages.push(preimage);
    }
    preimages.sort();
    let mut token = AccountChanges::new(AlloyAddress::repeat_byte(0x66));
    token.storage_changes = vec![SlotChanges {
        slot: U256::from_be_bytes(inner),
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(number),
        }],
    }];
    RetroBlock {
        number,
        hash: hash(number),
        parent_hash: hash(number - 1),
        timestamp: 1_500_000_000 + number,
        state_root: BlockHash::new([0x77; 32]),
        diffs: vec![StateDiff::retro_account(token, &preimages)],
    }
}

/// A file stores a slot's preimages once, but every block that writes the
/// slot carries them, so a read bounds the blocks it rebuilds too.
#[test]
fn blocks_rebuilt_past_the_read_budget_are_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = CorpusWriter::open(
        directory.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        10,
    )
    .expect("writer");
    for number in 10..210 {
        writer.push(&nested(number)).expect("push");
    }
    writer.flush().expect("flush");
    let file = writer.manifest().files[0].clone();
    let path = directory.path().join(&file.name);
    let whole = EraFile::open(&path, &file.root)
        .expect("era")
        .read_blocks(usize::MAX)
        .expect("blocks");
    assert_eq!(whole.last(), Some(&nested(209)));
    let rebuilt: usize = whole
        .iter()
        .flat_map(|block| &block.diffs)
        .map(|diff| diff.encoded.len())
        .sum();
    let error = EraFile::open(&path, &file.root)
        .expect("era")
        .read_blocks(rebuilt / 2)
        .expect_err("the rebuilt blocks are larger");
    assert!(matches!(error, CorpusError::TooLarge { .. }), "{error}");
}

/// A pool whose slot changes three times in block `number`, to values that
/// do not compress, and whose balance changes once.
fn busy(number: u64) -> RetroBlock {
    let preimage = Bytes::from([[0x11; 32], [0; 32]].concat());
    let mut pool = AccountChanges::new(AlloyAddress::repeat_byte(0x66));
    pool.balance_changes = vec![BalanceChange {
        block_access_index: BlockAccessIndex(1),
        post_balance: busy_value(number, 0),
    }];
    pool.storage_changes = vec![SlotChanges {
        slot: U256::from_be_bytes(keccak256(&preimage).0),
        changes: (1..=3)
            .map(|index| StorageChange {
                block_access_index: BlockAccessIndex(index),
                new_value: busy_value(number, index),
            })
            .collect(),
    }];
    RetroBlock {
        number,
        hash: hash(number),
        parent_hash: hash(number - 1),
        timestamp: 1_500_000_000 + number,
        state_root: BlockHash::new([0x77; 32]),
        diffs: vec![StateDiff::retro_account(pool, &[preimage])],
    }
}

fn busy_value(number: u64, index: u64) -> U256 {
    U256::from_be_bytes(keccak256([number.to_be_bytes(), index.to_be_bytes()].concat()).0)
}

/// The busy pool's slot, whose preimage holds `0x11` words.
fn busy_slot() -> [u8; 32] {
    keccak256([[0x11; 32], [0; 32]].concat()).0
}

/// A file read through it counts the bytes it takes.
#[derive(Debug)]
struct Counted {
    file: std::fs::File,
    bytes: std::sync::atomic::AtomicU64,
}

impl leani_retro_bal::RangeRead for Counted {
    fn size(&self) -> std::io::Result<u64> {
        leani_retro_bal::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        self.bytes
            .fetch_add(buffer.len() as u64, std::sync::atomic::Ordering::Relaxed);
        leani_retro_bal::RangeRead::read_exact_at(&self.file, buffer, offset)
    }
}

/// Blocks of era 1 where the busy pool changes, past several units' worth.
const BUSY: std::ops::RangeInclusive<u64> = BLOCKS_PER_ERA..=BLOCKS_PER_ERA + 2_999;

/// The busy blocks as one file, opened through a reader that counts the
/// bytes it takes.
fn busy_era(directory: &std::path::Path) -> (EraFile, std::sync::Arc<Counted>) {
    let mut writer = RunWriter::new("mainnet", 1);
    for number in BUSY {
        writer.push(&busy(number)).expect("push");
    }
    let file = writer.write(directory).expect("write").expect("a file");
    let path = directory.join(&file.name);
    let counted = std::sync::Arc::new(Counted {
        file: std::fs::File::open(&path).expect("open"),
        bytes: std::sync::atomic::AtomicU64::new(0),
    });
    let era = EraFile::open_range(counted.clone(), &path, &file.root).expect("era");
    (era, counted)
}

/// A key whose changes fill several units splits into fragments of whole
/// blocks: its changes read back whole and by range, a read at one block
/// takes one fragment, and the block access indexes of a block that starts
/// a fragment count from the fragment before.
#[test]
fn a_busy_key_splits_into_fragments_a_read_at_one_block_takes_one_of() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (era, counted) = busy_era(directory.path());
    let pool = Address::new([0x66; 20]);
    let slot = Field::Storage(busy_slot());
    let word = |value: U256| ChangeValue::Word(value.to_be_bytes());
    let all: Vec<Change> = BUSY
        .flat_map(|number| {
            (1..=3).map(move |index| Change {
                block: number,
                index,
                value: word(busy_value(number, index)),
            })
        })
        .collect();
    let cache = RecordCache::new(64 << 20);
    assert_eq!(era.changes(&pool, slot, &cache).expect("all"), all);
    let (from, to) = (BUSY.start() + 1_000, BUSY.start() + 1_999);
    assert_eq!(
        era.changes_between(&pool, slot, from, to, &cache)
            .expect("range"),
        all.iter()
            .filter(|change| (from..=to).contains(&change.block))
            .cloned()
            .collect::<Vec<_>>()
    );
    for number in BUSY {
        for index in [None, Some(0), Some(2)] {
            let expected = all
                .iter()
                .rev()
                .find(|change| {
                    change.block < number
                        || (change.block == number
                            && index.is_none_or(|index| change.index <= index))
                })
                .cloned();
            assert_eq!(
                era.last_change(&pool, slot, number, index, &cache)
                    .expect("point"),
                expected,
                "block {number}, index {index:?}"
            );
        }
    }
    let uncached = RecordCache::new(0);
    let before = counted.bytes.load(std::sync::atomic::Ordering::Relaxed);
    era.last_change(&pool, slot, *BUSY.end(), None, &uncached)
        .expect("point");
    let point = counted.bytes.load(std::sync::atomic::Ordering::Relaxed) - before;
    era.changes(&pool, slot, &uncached).expect("all");
    let whole = counted.bytes.load(std::sync::atomic::Ordering::Relaxed) - before - point;
    assert!(
        point < 160 << 10 && whole > 3 * point,
        "a point read took {point} bytes, the key's whole era {whole}"
    );
}

/// The blocks of a file that splits a key read back as they were written,
/// each block with the preimages of the slots it wrote, and a period of it
/// holds each key's last change once.
#[test]
fn a_split_keys_blocks_read_back_whole_and_compact_to_its_last_change() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (era, _) = busy_era(directory.path());
    assert_eq!(
        era.read_blocks(usize::MAX).expect("blocks"),
        BUSY.map(busy).collect::<Vec<_>>()
    );
    let compacted = compact_eras(
        std::slice::from_ref(&era),
        Compaction::Period,
        directory.path(),
        "period",
    )
    .expect("compact");
    let period = open_compacted(directory.path(), &compacted);
    let cache = RecordCache::new(1 << 20);
    let last = *BUSY.end();
    assert_eq!(
        period
            .changes(
                &Address::new([0x66; 20]),
                Field::Storage(busy_slot()),
                &cache
            )
            .expect("slot"),
        vec![Change {
            block: last,
            index: u64::MAX,
            value: ChangeValue::Word(busy_value(last, 3).to_be_bytes()),
        }]
    );
    assert_eq!(
        period
            .changes(&Address::new([0x66; 20]), Field::Balance, &cache)
            .expect("balance"),
        vec![Change {
            block: last,
            index: u64::MAX,
            value: ChangeValue::Word(busy_value(last, 0).to_be_bytes()),
        }]
    );
}

/// The period or base `compacted` describes, opened with its sidecar.
fn open_compacted(directory: &std::path::Path, compacted: &leani_retro_bal::Compacted) -> EraFile {
    let path = directory.join(&compacted.name);
    let era = EraFile::open(&path, &compacted.root).expect("compacted");
    match &compacted.sidecar {
        Some(sidecar) => {
            let at = path.with_file_name(&sidecar.name);
            era.with_sidecar(
                std::sync::Arc::new(std::fs::File::open(&at).expect("sidecar")),
                &at,
                &sidecar.root,
            )
            .expect("sidecar")
        }
        None => era,
    }
}
