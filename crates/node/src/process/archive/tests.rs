use std::{collections::BTreeSet, os::unix::fs::PermissionsExt as _};

use leani_primitives::{
    BlockHash, StateDiff,
    alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
};
use leani_retro_bal::{CorpusWriter, RetroBlock};

use std::{
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use alloy_primitives::B256;
use anyhow::{Result, anyhow};
use leani_archive::{PERIODS_MANIFEST, Periods};
use leani_primitives::{BlockNumber, BlockRange};
use leani_retro_bal::{BLOCKS_PER_ERA, EraFile, Listing, Manifest, ManifestFile, RangeRead};
use tokio_util::sync::CancellationToken;
use url::Url;

use super::*;
use super::{
    bundles::{BUNDLE_BLOCKS, index},
    chain_state::ArchiveChainState,
    generate::{
        GENERATE_LOCK, Publish, Run, follow, generate_all, index_listed, locator_ranges, logs_from,
        pruned, replay_logs,
    },
    indexes::{addresses, index_addresses, keys},
    logs::{in_order, pinned_log_block},
    periods::{
        BASE_LOCK, BASE_SCRATCH, PERIODS_LOCK, base, listed_periods, periods, update_periods,
    },
    release::release,
    serve::{archive_node_config, progress_line, prune_bundles, server_bundles},
    sign::{publish, sign},
    verify::{verify, verify_against, verify_except},
};
use crate::{
    cli::{ArchiveCommand, GenerateArchive},
    config::{Config, StarterFinalityConfig},
    process::Exit,
};

/// Results are kept in their items' order whatever order the work
/// finishes in; after a failure the work under way is handed on to be
/// discarded, and no item starts past it.
#[tokio::test]
async fn work_in_order_keeps_the_results_before_a_failure() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    let started = Arc::new(AtomicUsize::new(0));
    let (mut kept, mut discarded) = (Vec::new(), Vec::new());
    let result = in_order(
        0..20_u32,
        NonZeroUsize::new(3).expect("three"),
        |item| {
            started.fetch_add(1, SeqCst);
            tokio::spawn(async move {
                for _ in item..20 {
                    tokio::task::yield_now().await;
                }
                if item == 5 {
                    return Err(anyhow!("item 5 fails"));
                }
                Ok(item)
            })
        },
        |item, keep| {
            if keep { &mut kept } else { &mut discarded }.push(item);
            Ok(())
        },
    )
    .await;
    assert_eq!(result.expect_err("fails").to_string(), "item 5 fails");
    assert_eq!(kept, [0, 1, 2, 3, 4]);
    assert_eq!(discarded, [6, 7]);
    assert_eq!(started.load(SeqCst), 8, "items 5 to 7 were under way");
}

/// The hash of the test corpora's block `number`.
/// Block `number`'s header as RLP: a list of a hash naming the block,
/// an empty hash, a zero beneficiary, `state_root` and the number, so a
/// base's head decodes its state root from it.
pub(in crate::process) fn header_rlp(number: u64, state_root: BlockHash) -> Vec<u8> {
    let mut fields = Vec::new();
    let mut put = |bytes: &[u8]| {
        fields.push(0x80 + u8::try_from(bytes.len()).expect("short"));
        fields.extend_from_slice(bytes);
    };
    let mut name = [0xab; 32];
    name[24..].copy_from_slice(&number.to_be_bytes());
    put(&name);
    put(&[0; 32]);
    put(&[0; 20]);
    put(&state_root.0);
    let number = number.to_be_bytes();
    put(&number[number.iter().position(|byte| *byte != 0).unwrap_or(8)..]);
    let mut header = vec![0xf8, u8::try_from(fields.len()).expect("short")];
    header.extend_from_slice(&fields);
    header
}

/// Block `number`'s hash in a corpus whose state roots are zero.
pub(in crate::process) fn hash(number: u64) -> BlockHash {
    BlockHash::new(alloy_primitives::keccak256(header_rlp(number, BlockHash::ZERO)).0)
}

fn located_blocks(first: u64, last: u64) -> Vec<(u64, B256, Vec<B256>)> {
    (first..=last)
        .map(|number| (number, B256::from(hash(number).0), Vec::new()))
        .collect()
}

/// The head of a base whose last block is `listed`'s, in a corpus with
/// the state roots `state_root` gives.
pub(in crate::process) fn head(
    state_root: impl Fn(u64) -> BlockHash,
) -> impl Fn(&ManifestFile) -> Result<Vec<u8>> {
    move |listed| Ok(header_rlp(listed.last_block, state_root(listed.last_block)))
}

/// Reducers read the archive's state after a block through
/// [`ArchiveChainState`], and a block past its last one fails.
#[tokio::test]
async fn reducers_read_the_archive_as_chain_state() {
    use leani_processor_api::ChainState as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let archive =
        Arc::new(leani_archive::Archive::open(&corpus(directory.path(), 0)).expect("archive"));
    let chain = ArchiveChainState::opened(archive.into());
    let account = leani_primitives::Address::new([0x55; 20]);
    let read = chain
        .account(account, leani_primitives::BlockNumber(5))
        .await
        .expect("account");
    assert_eq!(read.balance, alloy_primitives::U256::from(6).to_be_bytes());
    assert_eq!(read.code_hash, alloy_primitives::KECCAK256_EMPTY.0);
    assert_eq!(
        chain
            .block_hash(leani_primitives::BlockNumber(5))
            .await
            .expect("hash"),
        Some(hash(5))
    );
    assert_eq!(
        chain
            .block_timestamp(leani_primitives::BlockNumber(5))
            .await
            .expect("timestamp"),
        Some(5)
    );
    assert_eq!(
        chain
            .storage(account, [0; 32], leani_primitives::BlockNumber(5))
            .await
            .expect("slot"),
        [0; 32]
    );
    assert!(
        chain
            .account(account, leani_primitives::BlockNumber(10))
            .await
            .is_err(),
        "past the archive's last block"
    );
}

/// A reducer lists an account's changes over a range of blocks from the
/// archive: whole blocks up to its limit, with the block to ask on from.
/// A range past the archive's history waits for a release.
#[tokio::test]
async fn reducers_list_an_accounts_changes_from_the_archive() {
    use leani_primitives::{BlockNumber, BlockRange};
    use leani_processor_api::{ChainState as _, ChangeScope, Changed, ProcessorError, StateChange};

    let directory = tempfile::tempdir().expect("tempdir");
    let archive =
        Arc::new(leani_archive::Archive::open(&corpus(directory.path(), 0)).expect("archive"));
    let chain = ArchiveChainState::opened(archive.into());
    let account = leani_primitives::Address::new([0x55; 20]);
    let range = |from, to| BlockRange::new(BlockNumber(from), BlockNumber(to)).expect("a range");
    let balance = |block: u64| StateChange {
        block: BlockNumber(block),
        index: 1,
        changed: Changed::Balance(alloy_primitives::U256::from(block + 1).to_be_bytes()),
    };

    let all = chain
        .changes(account, ChangeScope::Account, range(2, 5), 10)
        .await
        .expect("changes");
    assert_eq!(all.changes, (2..=5).map(balance).collect::<Vec<_>>());
    assert_eq!(all.next, None);

    let some = chain
        .changes(account, ChangeScope::Account, range(2, 5), 2)
        .await
        .expect("limited");
    assert_eq!(some.changes, [balance(2), balance(3)]);
    assert_eq!(some.next, Some(BlockNumber(4)));

    let owned = chain
        .changes(account, ChangeScope::Owned, range(8, 9), 10)
        .await
        .expect("owned");
    assert_eq!(owned.changes, [balance(8), balance(9)]);
    let slot = chain
        .changes(account, ChangeScope::Slot([0; 32]), range(0, 9), 10)
        .await
        .expect("a slot");
    assert!(slot.changes.is_empty() && slot.next.is_none());

    let past = chain
        .changes(account, ChangeScope::Account, range(5, 10), 10)
        .await
        .expect_err("past the archive");
    assert!(
        matches!(&past, ProcessorError::Unavailable(what) if what.contains("ends at block 9")),
        "{past}"
    );
    let none = chain
        .changes(account, ChangeScope::Account, range(2, 5), 0)
        .await
        .expect_err("no limit");
    assert!(matches!(none, ProcessorError::Input(_)), "{none}");
}

#[tokio::test]
async fn a_pinned_reducer_cannot_evict_the_current_releases_windows() {
    use leani_processor_api::ChainState as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let source = corpus(directory.path(), 0);
    let open = || Arc::new(leani_archive::Archive::open(&source).expect("archive"));
    let handle = leani_archive::ArchiveHandle::from(open());
    let mut chain = ArchiveChainState::opened(handle.clone());
    let pinned = chain.pin_release().expect("pin");
    let account = leani_primitives::Address::new([0x55; 20]);
    handle.replace(open());
    for block in [1, 2] {
        chain
            .account(account, BlockNumber(block))
            .await
            .expect("warm account");
        chain
            .storage(account, [0; 32], BlockNumber(block))
            .await
            .expect("warm slot");
    }
    pinned
        .account(account, BlockNumber(4))
        .await
        .expect("previous account");
    pinned
        .storage(account, [0; 32], BlockNumber(4))
        .await
        .expect("previous slot");
    chain.read_deadline = Duration::ZERO;
    chain
        .account(account, BlockNumber(3))
        .await
        .expect("current account hit");
    chain
        .storage(account, [0; 32], BlockNumber(3))
        .await
        .expect("current slot hit");
}

#[test]
fn an_archive_accepts_preload_hints_wherever_its_files_are() {
    use leani_processor_api::ChainState as _;

    let unopened = |config| {
        let chain = ArchiveChainState::on_first_read(
            serde_json::from_value(config).expect("config"),
            leani_archive::Expected {
                chain_id: 1,
                genesis_hash: None,
            },
            super::super::ArchiveLocal::default(),
        );
        chain.wants_preload(BlockNumber(1))
    };
    assert!(unopened(serde_json::json!({"corpus":"missing"})));
    assert!(unopened(serde_json::json!({
        "remote":{"url":"http://127.0.0.1:1/", "signers":[]}
    })));

    let directory = tempfile::tempdir().expect("tempdir");
    let archive = leani_archive::Archive::open(&corpus(directory.path(), 0)).expect("archive");
    let last = BlockNumber(archive.corpus().head());
    let local = ArchiveChainState::opened(Arc::new(archive).into());
    assert!(local.wants_preload(last));
    assert!(!local.wants_preload(BlockNumber(last.0 + 1)));
}

#[tokio::test]
async fn a_reducer_finishes_its_state_reads_on_one_release() {
    use leani_processor_api::{ChainState as _, ReducedBlockChainState};

    let directory = tempfile::tempdir().expect("tempdir");
    let source = corpus(directory.path(), 0);
    let handle = leani_archive::ArchiveHandle::from(Arc::new(
        leani_archive::Archive::open(&source).expect("archive"),
    ));
    let chain = Arc::new(ArchiveChainState::opened(handle.clone()));
    let block = BlockNumber(6);
    let account = leani_primitives::Address::new([0x55; 20]);
    let first = ReducedBlockChainState::new(chain.clone(), block);
    let value = first.account(account, block).await.expect("first read");

    let other = corpus_of(&directory.path().join("other"), "mainnet", 0, |_| {
        BlockHash::new([1; 32])
    });
    handle.replace(Arc::new(
        leani_archive::Archive::open(&other).expect("replacement"),
    ));
    let second = ReducedBlockChainState::new(chain, block);
    let replacement = second
        .block_hash(block)
        .await
        .expect("new hash")
        .expect("held");
    assert_ne!(replacement, hash(6));
    assert_eq!(
        first.account(account, block).await.expect("read again"),
        value
    );
    assert_eq!(
        first.block_hash(block).await.expect("commit hash"),
        Some(hash(6))
    );
}

#[tokio::test(start_paused = true)]
async fn a_reducer_waits_only_until_its_deadline_for_a_proof_reader() {
    use leani_processor_api::{ChainState as _, ProcessorError};

    let directory = tempfile::tempdir().expect("tempdir");
    let archive =
        Arc::new(leani_archive::Archive::open(&corpus(directory.path(), 0)).expect("archive"));
    let chain = ArchiveChainState::opened(archive.into())
        .proven_past_it(super::chain_state::Proven::default());
    let read = tokio::time::timeout(
        chain.read_deadline + Duration::from_secs(1),
        chain.block_hash(BlockNumber(10)),
    )
    .await
    .expect("the reader cannot keep the writer waiting indefinitely");
    assert!(matches!(read, Err(ProcessorError::Unavailable(_))));
}

#[tokio::test]
async fn a_wide_repeated_balance_read_keeps_short_histories() {
    use leani_processor_api::ChainState as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let source = corpus(directory.path(), 0);
    let mut chain = ArchiveChainState::opened(leani_archive::ArchiveHandle::from(Arc::new(
        leani_archive::Archive::open(&source).expect("archive"),
    )));
    let address = leani_primitives::Address::new([0x55; 20]);
    for height in 2..=4 {
        if height == 4 {
            chain.read_deadline = Duration::ZERO;
        }
        for n in 1..=192 {
            let value = chain
                .storage(address, [n; 32], BlockNumber(height))
                .await
                .expect("the third pass needs no archive walk");
            assert_eq!(value, [0; 32]);
        }
    }
}

#[tokio::test]
async fn isolated_reads_do_not_displace_recurring_state() {
    use leani_processor_api::ChainState as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let source = corpus(directory.path(), 0);
    let mut chain = ArchiveChainState::opened(leani_archive::ArchiveHandle::from(Arc::new(
        leani_archive::Archive::open(&source).expect("archive"),
    )));
    let address = leani_primitives::Address::new([0x55; 20]);
    for n in [2, 3] {
        chain
            .account(address, BlockNumber(n))
            .await
            .expect("account");
        chain
            .storage(address, [0; 32], BlockNumber(n))
            .await
            .expect("slot");
    }

    // An earlier job reads the same account. Another walks unrelated keys.
    chain
        .account(address, BlockNumber(1))
        .await
        .expect("earlier");
    for n in 1..=160 {
        chain
            .storage(address, [n; 32], BlockNumber(4))
            .await
            .expect("cold key");
    }
    chain.read_deadline = Duration::ZERO;
    assert_eq!(
        chain
            .account(address, BlockNumber(5))
            .await
            .expect("cached account")
            .balance,
        alloy_primitives::U256::from(6).to_be_bytes()
    );
    assert_eq!(
        chain
            .storage(address, [0; 32], BlockNumber(5))
            .await
            .expect("cached slot"),
        [0; 32]
    );
}

#[tokio::test]
async fn recent_state_and_hashes_belong_to_one_archive_release() {
    use leani_processor_api::{ChainState as _, ProcessorError};

    let directory = tempfile::tempdir().expect("tempdir");
    let source = corpus(directory.path(), 0);
    let handle = leani_archive::ArchiveHandle::from(Arc::new(
        leani_archive::Archive::open(&source).expect("archive"),
    ));
    let mut chain = ArchiveChainState::opened(handle.clone());
    let address = leani_primitives::Address::new([0x55; 20]);
    let block = BlockNumber(6);
    for at in [BlockNumber(2), BlockNumber(3)] {
        chain.account(address, at).await.expect("account");
        chain.storage(address, [0; 32], at).await.expect("slot");
    }
    assert_eq!(chain.block_hash(block).await.expect("hash"), Some(hash(6)));

    // An expired I/O budget distinguishes an immediate hit from a second
    // walk of the same (already decoded) records.
    chain.read_deadline = Duration::ZERO;
    for n in [6, 9, 3, 5] {
        let account = chain.account(address, BlockNumber(n)).await.expect("hit");
        assert_eq!(
            account.balance,
            alloy_primitives::U256::from(n + 1).to_be_bytes()
        );
        assert_eq!(
            chain
                .storage(address, [0; 32], BlockNumber(n))
                .await
                .expect("hit"),
            [0; 32]
        );
    }
    assert_eq!(chain.block_hash(block).await.expect("hit"), Some(hash(6)));
    assert_eq!(
        chain
            .block_hash(BlockNumber(7))
            .await
            .expect("same header chunk"),
        Some(hash(7))
    );
    assert!(matches!(
        chain.storage(address, [1; 32], block).await,
        Err(ProcessorError::Unavailable(_))
    ));

    let other = corpus_of(&directory.path().join("other"), "mainnet", 0, |_| {
        BlockHash::new([1; 32])
    });
    handle.replace(Arc::new(
        leani_archive::Archive::open(&other).expect("replacement"),
    ));
    assert!(matches!(
        chain.account(address, block).await,
        Err(ProcessorError::Unavailable(_))
    ));
    assert!(matches!(
        chain.storage(address, [0; 32], block).await,
        Err(ProcessorError::Unavailable(_))
    ));
    assert!(matches!(
        chain.block_hash(block).await,
        Err(ProcessorError::Unavailable(_))
    ));
    chain.read_deadline = Duration::from_secs(30);
    let next = chain
        .block_hash(block)
        .await
        .expect("new hash")
        .expect("held");
    assert_ne!(next, hash(6));
    chain.account(address, block).await.expect("retry");
}

/// A chain state read that may succeed when it is tried again says so, and
/// one no wait heals fails: a proof nobody gave yet, an unattested block and
/// an archive read the network failed against a node with nobody to ask, a
/// block the archive does not hold and bytes it refuses.
#[test]
fn a_chain_state_read_that_may_succeed_later_is_unavailable() {
    use leani_archive::ArchiveError;
    use leani_processor_api::ProcessorError;

    use super::chain_state::{read_failed, unproven};

    let block = leani_primitives::BlockNumber(7);
    for reason in [
        "state_read_timeout",
        "state_proof_unavailable",
        "block_not_attested",
        "block_not_retained",
    ] {
        assert!(
            matches!(unproven(block, reason, 1), ProcessorError::Unavailable(_)),
            "{reason}"
        );
    }
    assert!(matches!(
        unproven(block, "state_not_indexed", 1),
        ProcessorError::Input(_)
    ));
    // What the read waits for: peers, for a block they still keep state
    // for, and an archive release for an older one.
    let waits_for = |behind| unproven(block, "state_read_timeout", behind).to_string();
    assert!(
        waits_for(128).contains("no peer proved"),
        "{}",
        waits_for(128)
    );
    assert!(
        waits_for(129).contains("the next archive release"),
        "{}",
        waits_for(129)
    );
    let network = ArchiveError::Corpus(leani_retro_bal::CorpusError::Io {
        path: "mainnet-00001.erarb".into(),
        source: std::io::Error::other("connection reset"),
    });
    for later in [network, ArchiveError::Deadline] {
        assert!(matches!(read_failed(later), ProcessorError::Unavailable(_)));
    }
    for never in [
        ArchiveError::PastHead { block: 9, head: 8 },
        ArchiveError::Invalid("a range does not hash as released".to_owned()),
    ] {
        assert!(matches!(read_failed(never), ProcessorError::Input(_)));
    }
}

#[test]
fn archive_read_errors_keep_processor_diagnostics_private() {
    use super::chain_state::read_failed;
    use leani_archive::ArchiveError;
    use leani_retro_bal::CorpusError;

    let marker = "operator-only-diagnostic";
    for failure in [
        ArchiveError::Corpus(CorpusError::Io {
            path: marker.into(),
            source: std::io::Error::other(marker),
        }),
        ArchiveError::Corpus(CorpusError::Invalid {
            path: marker.into(),
            reason: marker.into(),
        }),
        ArchiveError::Corpus(CorpusError::Manifest(marker.into())),
        ArchiveError::Invalid(marker.into()),
    ] {
        let error = read_failed(failure);
        assert!(!error.to_string().contains(marker), "{error}");
    }
}

/// On a node that follows its chain, a block past the archive's last is
/// answered by what proves the state of the blocks the node retains, which
/// a read waits for until the node has built it; a block the archive holds
/// is still the archive's.
#[tokio::test]
async fn a_block_past_the_archive_is_read_from_proven_state() {
    use leani_processor_api::ChainState as _;

    #[derive(Debug)]
    struct NoPeers;
    impl leani_rpc::StatePeers for NoPeers {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: leani_rpc::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<alloy_primitives::Bytes>, String>> {
            Box::pin(async { Err("no peer".to_owned()) })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            _: leani_rpc::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<alloy_primitives::Bytes>, String>> {
            Box::pin(async { Err("no peer".to_owned()) })
        }

        fn code(
            &self,
            _: B256,
        ) -> futures::future::BoxFuture<'_, Result<alloy_primitives::Bytes, String>> {
            Box::pin(async { Err("no peer".to_owned()) })
        }
    }

    let directory = tempfile::tempdir().expect("tempdir");
    let archive =
        Arc::new(leani_archive::Archive::open(&corpus(directory.path(), 0)).expect("archive"));
    let proven = super::chain_state::Proven::default();
    let chain = ArchiveChainState::opened(archive.into()).proven_past_it(proven.clone());
    let account = leani_primitives::Address::new([0x55; 20]);
    let past = leani_primitives::BlockNumber(10);

    let store = leani_store_sqlite::SqliteStore::open(leani_store_sqlite::StoreConfig::new(
        directory.path().join("node.sqlite"),
    ))
    .await
    .expect("store");
    let retained = leani_testkit::fixture_frame(past.0, BlockHash::ZERO);
    store
        .store_recent_frame(&retained)
        .await
        .expect("recent frame");
    let build = async {
        // Only once the read waits.
        tokio::task::yield_now().await;
        let config = leani_rpc::RpcConfig {
            state: leani_rpc::StateReads {
                peers: Some(Arc::new(NoPeers)),
                ..leani_rpc::StateReads::default()
            },
            ..leani_rpc::RpcConfig::default()
        };
        proven
            .set(leani_rpc::ProvenState::new(store.clone(), config))
            .expect("set once");
    };
    let (hash, ()) = tokio::join!(chain.block_hash(past), build);
    assert_eq!(hash.expect("hash"), Some(retained.block.hash));
    assert_eq!(
        chain.block_timestamp(past).await.expect("timestamp"),
        Some(retained.block.timestamp)
    );
    let untimed = chain
        .block_timestamp(leani_primitives::BlockNumber(11))
        .await
        .expect_err("not retained");
    assert!(
        matches!(&untimed, leani_processor_api::ProcessorError::Unavailable(why)
            if why.contains("block_not_retained")),
        "{untimed}"
    );

    // The node retains no block 11, so nothing proves its state.
    let unproven = chain
        .account(account, leani_primitives::BlockNumber(11))
        .await
        .expect_err("not retained");
    assert!(
        unproven.to_string().contains("block_not_retained"),
        "{unproven}"
    );
    assert!(
        matches!(
            unproven,
            leani_processor_api::ProcessorError::Unavailable(_)
        ),
        "a release may come to hold the block: {unproven}"
    );
    let archived = chain
        .account(account, leani_primitives::BlockNumber(5))
        .await
        .expect("account");
    assert_eq!(
        archived.balance,
        alloy_primitives::U256::from(6).to_be_bytes()
    );
}

/// An archive a run's reducers may read opens on their first read: a
/// run that reads none never opens it, so an archive it cannot open
/// fails only a run that reads it.
#[tokio::test]
async fn an_unopened_archive_opens_on_the_first_read() {
    use leani_processor_api::ChainState as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let table = |corpus: &Path| -> crate::config::ArchiveConfig {
        toml::from_str(&format!("corpus = {:?}", corpus.display().to_string()))
            .expect("archive table")
    };
    let mainnet = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let missing = ArchiveChainState::on_first_read(
        table(&directory.path().join("none/corpus")),
        mainnet,
        super::super::ArchiveLocal::default(),
    );
    let error = missing
        .block_hash(leani_primitives::BlockNumber(1))
        .await
        .expect_err("the first read opens the archive, which fails");
    assert!(!error.to_string().contains("none/corpus"), "{error}");
    corpus(&directory.path().join("none"), 0);
    assert_eq!(
        missing
            .block_hash(BlockNumber(1))
            .await
            .expect("retry after failed open"),
        Some(hash(1))
    );
    let chain = ArchiveChainState::on_first_read(
        table(&corpus(directory.path(), 0)),
        mainnet,
        super::super::ArchiveLocal::default(),
    );
    assert_eq!(
        chain
            .block_hash(leani_primitives::BlockNumber(5))
            .await
            .expect("hash"),
        Some(hash(5))
    );
}

fn signed_remote_fixture(directory: &Path) -> (PathBuf, String) {
    use std::os::unix::fs::PermissionsExt as _;

    let key = directory.join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let corpus = corpus(&directory.join("corpus"), 2);
    let last = read_corpus(&corpus)
        .expect("manifest")
        .files
        .pop()
        .expect("a file");
    CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer")
    .anchor(last.last_block, BlockHash::new(last.last_hash.0))
    .expect("anchor");
    release(&corpus, None, None, None).expect("release");
    sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
    let signer = fs::read_to_string(corpus.join("release.json.sig"))
        .expect("signature")
        .split_whitespace()
        .next()
        .expect("a signer")
        .to_owned();
    (corpus, signer)
}

#[test]
fn offline_signature_checks_bind_the_file_to_distinct_signers_and_the_network() {
    let dir = tempfile::tempdir().expect("directory");
    let (corpus, _) = signed_remote_fixture(dir.path());
    let file = corpus.join(leani_archive::RELEASE);
    let signature = corpus.join("release.json.sig");
    let bytes = fs::read(&file).expect("release");
    let mut release = leani_archive::Release::parse(&bytes).expect("release");
    let mainnet = leani_chain::ChainRegistry::standard()
        .get("mainnet")
        .expect("mainnet");
    release.genesis_hash = mainnet.genesis_hash;
    let bytes = serde_json::to_vec(&release).expect("release");
    fs::write(&file, &bytes).expect("release");
    let (a, first) = leani_archive::sign_manifest(&bytes, &[7; 32]).expect("first");
    let (b, second) = leani_archive::sign_manifest(&bytes, &[8; 32]).expect("second");
    let check = |threshold, network| {
        let trust = leani_archive::Trust {
            signers: vec![a, b],
            threshold,
        };
        sign::verify_signatures(&file, &trust, network)
    };
    fs::write(&signature, format!("{first}\n{first}\n")).expect("duplicate");
    assert!(check(0, None).is_err());
    assert!(check(2, None).is_err());
    let repeated = leani_archive::Trust {
        signers: vec![a, a],
        threshold: 2,
    };
    assert!(sign::verify_signatures(&file, &repeated, None).is_err());
    fs::write(&signature, format!("{first}\n{second}\n")).expect("both");
    assert!(check(2, Some("mainnet")).is_ok());
    assert!(check(2, Some("sepolia")).is_err());
    fs::write(&file, b"control").expect("other file");
    assert!(check(1, None).is_err());
    let (_, line) = leani_archive::sign_manifest(b"control", &[7; 32]).expect("signature");
    fs::write(&signature, line).expect("control signature");
    assert!(check(1, None).is_ok());
    assert!(check(1, Some("mainnet")).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_finishes_a_signed_switch_before_building_the_next_era() {
    for switched in [false, true] {
        let dir = tempfile::tempdir().expect("directory");
        let (corpus, _) = signed_remote_fixture(dir.path());
        let file = corpus.join(leani_archive::RELEASE);
        let mut release =
            leani_archive::Release::parse(&fs::read(&file).expect("release")).expect("parse");
        let current = release.head;
        release.head.block = leani_archive::BLOCKS_PER_ERA - 1;
        let older = |sequence| {
            let mut release = release.clone();
            release.sequence = sequence;
            let bytes = serde_json::to_vec(&release).expect("release");
            let (_, sig) = leani_archive::sign_manifest(&bytes, &[0x42; 32]).expect("sign");
            (bytes, sig)
        };
        let (previous, old_sig) = older(4);
        let (pending, new_sig) = older(5);
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let receipt = corpus.join(".uploaded-release.json");
        let (endpoint, objects, puts) = super::upload::tests::bucket().await;
        let publish = Publish {
            bucket: super::upload::tests::sepolia(&endpoint),
            key_file: dir.path().join("publisher.key"),
        };
        fs::write(&file, &pending).expect("pending");
        fs::write(&receipt, &previous).expect("receipt");
        fs::write(corpus.join("release.json.sig"), format!("{new_sig}\n")).expect("signature");
        objects.lock().expect("objects").extend([
            (
                key.to_owned(),
                if switched {
                    pending.clone()
                } else {
                    previous.clone()
                },
            ),
            (
                format!("{key}.sig"),
                format!("{new_sig}\n{old_sig}\n").into_bytes(),
            ),
        ]);
        assert!(matches!(
            publish
                .pass(&corpus, None)
                .await
                .expect("finish and advance"),
            Exit::Success
        ));
        let latest = fs::read(&receipt).expect("last receipt");
        assert_eq!(
            leani_archive::Release::parse(&latest).expect("latest").head,
            current
        );
        assert_eq!(objects.lock().expect("objects")[key], latest);
        assert_eq!(
            puts.lock()
                .expect("puts")
                .iter()
                .filter(|name| **name == key)
                .count(),
            if switched { 1 } else { 2 }
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_rotates_signers_and_repairs_a_missing_signature_between_eras() {
    let dir = tempfile::tempdir().expect("directory");
    let (corpus, old) = signed_remote_fixture(dir.path());
    let (endpoint, objects, puts) = super::upload::tests::bucket().await;
    let publish = Publish {
        bucket: super::upload::tests::sepolia(&endpoint),
        key_file: dir.path().join("publisher.key"),
    };
    let pass = async || {
        assert!(matches!(
            publish.pass(&corpus, None).await.expect("publish"),
            Exit::Success
        ));
    };
    let release = fs::read(corpus.join(leani_archive::RELEASE)).expect("release");
    let signature = "leani-archive/v1/ethereum-sepolia/release.json.sig";
    let signers = || {
        let held = objects.lock().expect("objects");
        leani_archive::manifest_signers(
            &release,
            std::str::from_utf8(&held[signature]).expect("sig"),
        )
    };
    pass().await;
    let old = old.parse::<alloy_primitives::Address>().expect("signer");
    assert_eq!(signers(), [old]);
    let (new, line) = leani_archive::sign_manifest(&release, &[7; 32]).expect("sign");
    fs::write(&publish.key_file, alloy_primitives::hex::encode([7; 32])).expect("rotate");
    pass().await;
    let mut both = vec![old, new];
    both.sort();
    assert_eq!(signers(), both, "the rollover needs both signatures");
    fs::write(corpus.join("release.json.sig"), format!("{line}\n")).expect("retire");
    pass().await;
    assert_eq!(signers(), [new]);
    objects.lock().expect("objects").remove(signature);
    pass().await;
    assert_eq!(signers(), [new], "repair the missing signature");
    puts.lock().expect("puts").clear();
    pass().await;
    assert!(puts.lock().expect("puts").is_empty(), "unchanged");
    assert_eq!(
        fs::read(corpus.join(leani_archive::RELEASE)).expect("head"),
        release
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_preload_leaves_one_archive_open_for_the_reducer() {
    use leani_processor_api::ChainState as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let directory = tempfile::tempdir().expect("directory");
    let (corpus, signer) = signed_remote_fixture(directory.path());
    let requests = Arc::new(AtomicUsize::new(0));
    let arrived = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let router = directory_routes(corpus, Arc::default()).layer(axum::middleware::from_fn({
        let requests = requests.clone();
        let arrived = arrived.clone();
        let resume = resume.clone();
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let requests = requests.clone();
            let arrived = arrived.clone();
            let resume = resume.clone();
            async move {
                if request.uri().path().trim_start_matches('/') == leani_archive::RELEASE
                    && requests.fetch_add(1, Ordering::SeqCst) == 0
                {
                    arrived.notify_one();
                    resume.notified().await;
                }
                next.run(request).await
            }
        }
    }));
    let url = serve_archive_routes(router).await;
    let config = serde_json::from_value(serde_json::json!({
        "remote": {"url": url.as_str(), "signers": [signer]}
    }))
    .expect("remote");
    let chain = ArchiveChainState::on_first_read(
        config,
        leani_archive::Expected {
            chain_id: 1,
            genesis_hash: None,
        },
        crate::process::ArchiveLocal::default(),
    );
    let first = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            result = chain.block_hash(BlockNumber(1)) => panic!("read before the release: {result:?}"),
            () = arrived.notified() => {}
        }
    }).await;
    resume.notify_one();
    first.expect("the first preload reached the release");
    let held = chain
        .block_hash(BlockNumber(2))
        .await
        .expect("read after cancellation");
    assert_eq!(held, Some(hash(2)));
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// A chain state over a signed release of a two-era corpus served from
/// `directory`, read with `read_deadline`, whose server stalls while
/// `stalled` is set.
async fn stalled_remote_chain_state(
    directory: &Path,
    stalled: Arc<std::sync::atomic::AtomicBool>,
    read_deadline: Duration,
) -> ArchiveChainState {
    let (corpus, signer) = signed_remote_fixture(directory);
    let url = serve_directory_gated(corpus, stalled).await;
    let config: crate::config::ArchiveConfig = serde_json::from_value(serde_json::json!({
        "remote": {"url": url.as_str(), "signers": [signer]}
    }))
    .expect("config");
    let expected = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let archive = super::super::open_archive(
        config,
        expected,
        crate::process::ArchiveLocal::default(),
        None,
    )
    .await
    .expect("open");
    let mut chain = ArchiveChainState::opened(leani_archive::ArchiveHandle::from(archive));
    chain.read_deadline = read_deadline;
    chain
}

/// A chain state read whose archive server never answers gives up at its
/// deadline as unavailable, not as a fatal input error.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_state_read_gives_up_on_a_stalled_archive() {
    use leani_processor_api::{ChainState as _, ProcessorError};

    let directory = tempfile::tempdir().expect("tempdir");
    let stalled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let chain = stalled_remote_chain_state(
        directory.path(),
        stalled.clone(),
        Duration::from_millis(300),
    )
    .await;
    stalled.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    let error = chain
        .account(
            leani_primitives::Address::new([0x55; 20]),
            leani_primitives::BlockNumber(5),
        )
        .await
        .expect_err("the server never answers");
    assert!(matches!(error, ProcessorError::Unavailable(_)), "{error}");
    assert!(started.elapsed() < Duration::from_secs(10), "gave up late");
}

/// A chain state read of a remote archive whose server answers succeeds
/// within the deadline.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_state_read_of_a_healthy_remote_archive_succeeds() {
    use leani_processor_api::ChainState as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let stalled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let chain =
        stalled_remote_chain_state(directory.path(), stalled, Duration::from_secs(30)).await;
    let read = chain
        .account(
            leani_primitives::Address::new([0x55; 20]),
            leani_primitives::BlockNumber(5),
        )
        .await
        .expect("account");
    assert_eq!(read.balance, alloy_primitives::U256::from(6).to_be_bytes());
}

/// A corpus of `eras` whole eras and the start of the next, each block
/// changing one balance.
pub(in crate::process) fn corpus(directory: &Path, eras: u64) -> PathBuf {
    corpus_of(directory, "mainnet", eras, |_| BlockHash::ZERO)
}

/// The state root after block `number` of [`corpus_of`]: its one account
/// holds `number + 1`, and `empty` exist with nothing in them.
pub(in crate::process) fn holder_root(
    number: u64,
    empty: &[alloy_primitives::Address],
) -> BlockHash {
    let funded = alloy_trie::TrieAccount {
        balance: alloy_primitives::U256::from(number + 1),
        ..alloy_trie::TrieAccount::default()
    };
    let root = alloy_trie::root::state_root_unhashed(
        std::iter::once((alloy_primitives::Address::repeat_byte(0x55), funded)).chain(
            empty
                .iter()
                .map(|address| (*address, alloy_trie::TrieAccount::default())),
        ),
    );
    BlockHash::new(root.0)
}

/// [`corpus`] of `network`, whose headers carry `state_root`.
pub(in crate::process) fn corpus_of(
    directory: &Path,
    network: &str,
    eras: u64,
    state_root: impl Fn(u64) -> BlockHash,
) -> PathBuf {
    corpus_dated(directory, network, eras, state_root, |number| number)
}

/// [`corpus_of`] whose blocks carry `timestamp`, which its block hashes
/// do not commit to: other eras of the same state and hashes.
pub(super) fn corpus_dated(
    directory: &Path,
    network: &str,
    eras: u64,
    state_root: impl Fn(u64) -> BlockHash,
    timestamp: impl Fn(u64) -> u64,
) -> PathBuf {
    let corpus = directory.join("corpus");
    let mut writer = CorpusWriter::open(&corpus, network, 1, &BTreeSet::new(), &BTreeSet::new(), 0)
        .expect("writer");
    for number in 0..eras * BLOCKS_PER_ERA + 10 {
        writer
            .push(&fixture_block(number, &state_root, &timestamp))
            .expect("push");
    }
    writer.flush().expect("flush");
    corpus
}

/// A corpus in `directory/window` continuing the base `base` that
/// `periods` lists, from the block after it through `eras` whole eras
/// more and the start of the next, of the blocks [`corpus_dated`]
/// writes; its periods list the base.
pub(super) fn window_of(
    directory: &Path,
    periods: &Path,
    base: &str,
    eras: u64,
    state_root: impl Fn(u64) -> BlockHash,
    timestamp: impl Fn(u64) -> u64,
) -> PathBuf {
    let listed = Periods::read(periods)
        .expect("periods")
        .files
        .into_iter()
        .find(|file| stem(&file.name) == base)
        .expect("the base");
    let window = directory.join("window");
    let out = window.join("periods");
    fs::create_dir_all(&out).expect("window periods");
    fs::copy(periods.join(&listed.name), out.join(&listed.name)).expect("the base");
    update_periods(&out, 1, |(files, _, _, checked)| {
        checked.insert(listed.name.clone());
        files.insert(base.to_owned(), listed.clone());
    })
    .expect("list the base");
    let continued = leani_retro_bal::ManifestBase {
        name: listed.name.clone(),
        last_block: listed.last_block,
        last_hash: listed.last_hash,
        content_root: listed.content_root.expect("content root"),
    };
    let mut writer = CorpusWriter::open_at_base(
        &window,
        "sepolia",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        &continued,
    )
    .expect("writer");
    let first = listed.last_block + 1;
    for number in first..first + eras * BLOCKS_PER_ERA + 10 {
        writer
            .push(&fixture_block(number, &state_root, &timestamp))
            .expect("push");
    }
    writer.flush().expect("flush");
    window
}

/// [`window_of`] two eras of [`corpus_dated`] and the base after them, two
/// eras more.
pub(super) fn base_window(
    directory: &Path,
    state_root: impl Fn(u64) -> BlockHash + Copy,
) -> PathBuf {
    let number = |number| number;
    let genesis = corpus_dated(directory, "sepolia", 2, state_root, number);
    let periods = genesis.join("periods");
    base(&genesis, &periods, Some(1), &head(state_root)).expect("base");
    window_of(
        directory,
        &periods,
        "sepolia-base-00001",
        2,
        state_root,
        number,
    )
}

/// Block `number` of [`corpus_dated`].
fn fixture_block(
    number: u64,
    state_root: &impl Fn(u64) -> BlockHash,
    timestamp: &impl Fn(u64) -> u64,
) -> RetroBlock {
    let mut changes = AccountChanges::new(alloy_primitives::Address::repeat_byte(0x55));
    changes.balance_changes = vec![BalanceChange {
        block_access_index: BlockAccessIndex(1),
        post_balance: alloy_primitives::U256::from(number + 1),
    }];
    let hashed = |number: u64| {
        BlockHash::new(alloy_primitives::keccak256(header_rlp(number, state_root(number))).0)
    };
    RetroBlock {
        number,
        hash: hashed(number),
        parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hashed),
        timestamp: timestamp(number),
        state_root: state_root(number),
        diffs: vec![StateDiff::retro_account(changes, &[])],
    }
}

/// Periods are compacted from whole eras only, once each, from the era
/// asked for; a base joins them in `periods.json`.
#[test]
fn periods_compact_each_whole_run_once_and_a_base_joins_them() {
    let directory = tempfile::tempdir().expect("tempdir");
    let root = |number| holder_root(number, &[]);
    let corpus = corpus_of(directory.path(), "mainnet", 4, root);
    let out = directory.path().join("periods");
    let names = || -> Vec<(String, u64, u64)> {
        Periods::read(&out)
            .expect("periods")
            .files
            .into_iter()
            .map(|file| {
                (
                    stem(&file.name).to_owned(),
                    file.first_block,
                    file.last_block,
                )
            })
            .collect()
    };
    periods(&corpus, &out, 2, 2, NonZeroUsize::MIN).expect("periods");
    assert_eq!(
        names(),
        vec![(
            "mainnet-period-00002-00003".to_owned(),
            2 * BLOCKS_PER_ERA,
            4 * BLOCKS_PER_ERA - 1
        )]
    );
    let name = Periods::read(&out).expect("periods").files[0].name.clone();
    let written = fs::metadata(out.join(&name))
        .and_then(|metadata| metadata.modified())
        .expect("modified");
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    assert_eq!(names().len(), 2, "the partial fifth era makes no period");
    assert_eq!(
        fs::metadata(out.join(&name))
            .and_then(|metadata| metadata.modified())
            .expect("modified"),
        written,
        "a listed period is kept"
    );
    base(&corpus, &out, Some(2), &head(root)).expect("base");
    assert!(names().contains(&("mainnet-base-00002".to_owned(), 0, 3 * BLOCKS_PER_ERA - 1)));
}

/// A logs corpus takes a block only under the hash the state corpus
/// holds for it.
#[test]
fn a_logs_block_must_carry_the_state_corpus_hash() {
    let mut frame = leani_testkit::fixture_frame(5, BlockHash::ZERO);
    frame.logs = leani_primitives::Material::Complete(Vec::new());
    assert!(pinned_log_block(&frame, Some(frame.block.hash)).is_ok());
    assert!(pinned_log_block(&frame, Some(BlockHash::ZERO)).is_err());
    assert!(
        pinned_log_block(&frame, None).is_err(),
        "a block the corpus lacks"
    );
}

/// A release covers the corpus's whole eras up to its anchor and, as its
/// open era, the run of the era being written, names copies of its
/// manifests by their digests, and is refused for a corpus no anchor
/// covers. Releasing again keeps it until later blocks are anchored, which
/// makes a newer one; blocks past the anchor, which would take the run they
/// extend out of the open era, are refused.
#[test]
#[allow(clippy::too_many_lines)]
fn a_release_names_the_anchored_whole_eras_and_their_manifests() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    assert!(release(&corpus, None, None, None).is_err(), "no anchor");
    let manifest = read_corpus(&corpus).expect("manifest");
    let last = manifest.files.last().expect("last").clone();
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    writer
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    drop(writer);
    release(&corpus, None, None, None).expect("release");
    let bytes = fs::read(corpus.join(leani_archive::RELEASE)).expect("release");
    let written = leani_archive::Release::parse(&bytes).expect("parse");
    assert_eq!(written.head.block, 2 * BLOCKS_PER_ERA - 1);
    assert_eq!(written.head.hash, manifest.files[1].last_hash);
    assert_eq!(written.genesis_hash, B256::from(hash(0).0));
    let copied = fs::read(corpus.join(&written.corpus.name)).expect("corpus manifest");
    assert_eq!(leani_retro_bal::digest(&copied), written.corpus.digest);
    let listed = leani_retro_bal::Manifest::parse(&copied).expect("parse");
    assert_eq!(listed.files.len(), 2, "whole eras");
    let open_of = |release: &leani_archive::Release| {
        let part = release.open.as_ref().expect("an open era");
        let copied = fs::read(corpus.join(&part.name)).expect("open manifest");
        assert_eq!(leani_retro_bal::digest(&copied), part.digest);
        leani_retro_bal::Manifest::parse(&copied).expect("parse")
    };
    let open = open_of(&written);
    assert_eq!(
        open.base.as_ref().map(|base| (&base.name, base.last_block)),
        Some((&manifest.files[1].name, 2 * BLOCKS_PER_ERA - 1))
    );
    assert_eq!(open.files, std::slice::from_ref(&last));
    release(&corpus, None, None, None).expect("again");
    let read = || fs::read(corpus.join(leani_archive::RELEASE)).expect("release");
    assert_eq!(read(), bytes, "nothing new keeps the release");
    // A release that does not parse is no missing one, whose sequence
    // would start again.
    fs::write(corpus.join(leani_archive::RELEASE), b"{").expect("damage");
    assert!(release(&corpus, None, None, None).is_err());
    fs::write(corpus.join(leani_archive::RELEASE), &bytes).expect("restore");

    // Blocks past the anchor extend the run it lies in, and an open era
    // without that run would end before the one it replaces.
    let (zero, number) = (|_| BlockHash::ZERO, |number| number);
    let partial = last.last_block + 5;
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    for block in last.last_block + 1..=partial {
        writer
            .push(&fixture_block(block, &zero, &number))
            .expect("push");
    }
    writer.flush().expect("flush");
    assert!(
        release(&corpus, None, None, None).is_err(),
        "blocks past the anchor"
    );
    assert_eq!(read(), bytes, "a refused release keeps the one before");
    writer
        .anchor(partial, fixture_block(partial, &zero, &number).hash)
        .expect("anchor");
    drop(writer);
    release(&corpus, None, None, None).expect("with later blocks of the era");
    let later = leani_archive::Release::parse(&read()).expect("parse");
    assert_eq!(
        (later.head, &later.corpus),
        (written.head, &written.corpus),
        "the whole eras stay"
    );
    assert!(later.sequence > written.sequence);
    let open = open_of(&later);
    assert_eq!(
        open.files
            .iter()
            .map(|file| (file.first_block, file.last_block))
            .collect::<Vec<_>>(),
        [(2 * BLOCKS_PER_ERA, partial)]
    );

    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        partial + 1,
    )
    .expect("writer");
    let end = 3 * BLOCKS_PER_ERA - 1;
    for block in partial + 1..=end {
        writer
            .push(&fixture_block(block, &zero, &number))
            .expect("push");
    }
    writer.flush().expect("flush");
    writer
        .anchor(end, fixture_block(end, &zero, &number).hash)
        .expect("anchor");
    drop(writer);
    release(&corpus, None, None, None).expect("a newer release");
    let newer = leani_archive::Release::parse(&read()).expect("parse");
    assert_eq!(newer.head.block, end);
    assert!(newer.sequence > later.sequence);
    assert_eq!(newer.open, None, "no era is being written");
}

/// The files of `root` served over HTTP as an archive's server serves
/// them: by path, a `Range` request answered with its bytes.
async fn serve_directory(root: PathBuf) -> Url {
    serve_directory_gated(root, Arc::default()).await
}

/// [`serve_directory`], except that while `stalled` is set a request is
/// accepted and never answered.
async fn serve_directory_gated(root: PathBuf, stalled: Arc<std::sync::atomic::AtomicBool>) -> Url {
    serve_archive_routes(directory_routes(root, stalled)).await
}

fn directory_routes(root: PathBuf, stalled: Arc<std::sync::atomic::AtomicBool>) -> axum::Router {
    use axum::http::{HeaderMap, StatusCode, header};

    axum::Router::new().route(
        "/{*path}",
        axum::routing::get(
            move |axum::extract::Path(path): axum::extract::Path<String>, headers: HeaderMap| {
                let file = root.join(path);
                let stalled = stalled.clone();
                async move {
                    if stalled.load(std::sync::atomic::Ordering::SeqCst) {
                        std::future::pending::<()>().await;
                    }
                    let Ok(bytes) = fs::read(&file) else {
                        return (StatusCode::NOT_FOUND, HeaderMap::new(), Vec::new());
                    };
                    let range = headers
                        .get(header::RANGE)
                        .and_then(|range| range.to_str().ok()?.strip_prefix("bytes="))
                        .and_then(|range| range.split_once('-'))
                        .and_then(|(first, last)| Some((first.parse().ok()?, last.parse().ok()?)));
                    let Some((first, last)) = range else {
                        return (StatusCode::OK, HeaderMap::new(), bytes);
                    };
                    let last = usize::min(last, bytes.len() - 1);
                    let mut answer = HeaderMap::new();
                    answer.insert(
                        header::CONTENT_RANGE,
                        format!("bytes {first}-{last}/{}", bytes.len())
                            .parse()
                            .expect("header"),
                    );
                    (
                        StatusCode::PARTIAL_CONTENT,
                        answer,
                        bytes[first..=last].to_vec(),
                    )
                }
            },
        ),
    )
}

async fn serve_archive_routes(router: axum::Router) -> Url {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = Url::parse(&format!(
        "http://{}/",
        listener.local_addr().expect("address")
    ))
    .expect("url");
    tokio::spawn(async move { axum::serve(listener, router).await });
    url
}

/// A node that reads a remote archive keeps the index bundles its server
/// lists in its data directory from its first start, unless its
/// configuration says not to or names a directory of bundles itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_keeps_its_remote_archives_index_bundles() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let corpus = corpus(&directory.path().join("corpus"), 2);
    let last = read_corpus(&corpus)
        .expect("manifest")
        .files
        .pop()
        .expect("a file");
    let (every, start) = (BTreeSet::new(), last.last_block + 1);
    CorpusWriter::open(&corpus, "mainnet", 1, &every, &every, start)
        .expect("writer")
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    index(&corpus, None).expect("index");
    let listed = read_corpus(&corpus).expect("manifest").bundles;
    assert!(!listed.is_empty());
    release(&corpus, None, None, None).expect("release");
    sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
    let signer = fs::read_to_string(corpus.join("release.json.sig"))
        .expect("signature")
        .split_whitespace()
        .next()
        .expect("a signer")
        .to_owned();
    let url = serve_directory(corpus.clone()).await;
    let chain = leani_chain::ChainRegistry::standard()
        .get("mainnet")
        .expect("mainnet");
    let node = |data: &str, archive: serde_json::Value| {
        let mut config = crate::config::Config::chain_defaults(&chain).expect("defaults");
        config.data_dir = directory.path().join(data);
        config.archive = Some(serde_json::from_value(archive).expect("archive"));
        config
    };
    let remote = serde_json::json!({"url": url.as_str(), "signers": [signer]});
    let expected = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let kept = |config: &crate::config::Config| {
        let held = super::managed_index(&config.data_dir);
        listed
            .iter()
            .filter(|bundle| held.join(&bundle.name).is_file())
            .count()
    };
    let open = async |config: &crate::config::Config| {
        let local = crate::process::archive_local(config).expect("local");
        super::super::open_archive(
            config.archive.clone().expect("archive"),
            expected,
            local,
            None,
        )
        .await
        .expect("open");
    };

    let keeps = node("keeps", serde_json::json!({"remote": remote}));
    open(&keeps).await;
    assert_eq!(kept(&keeps), listed.len());

    let mut without = remote.clone();
    without["index"] = false.into();
    let without = node("without", serde_json::json!({"remote": without}));
    open(&without).await;
    assert_eq!(kept(&without), 0, "index = false fetches none");

    let theirs = node(
        "theirs",
        serde_json::json!({"remote": remote, "index": corpus}),
    );
    open(&theirs).await;
    assert_eq!(kept(&theirs), 0, "a directory the operator names is read");
}

/// A running node reads a newer release of its remote archive once the
/// server publishes one, and keeps the one it reads when the server goes
/// back to an older one.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn a_running_node_reads_a_newer_release() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    // The corpus of `eras` eras and some blocks of the next, anchored at
    // its last block, released after `before` and signed: with the
    // release's head, and the block its open era reaches.
    let published = |eras: u64, before: Option<&Path>, conflict: Option<u64>| {
        let corpus = corpus_of(
            &directory.path().join(format!("eras-{eras}")),
            "mainnet",
            eras,
            |number| BlockHash::new([u8::from(conflict == Some(number)); 32]),
        );
        let last = read_corpus(&corpus)
            .expect("manifest")
            .files
            .pop()
            .expect("a file");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            last.last_block + 1,
        )
        .expect("writer");
        writer
            .anchor(last.last_block, BlockHash::new(last.last_hash.0))
            .expect("anchor");
        drop(writer);
        if let Some(before) = before {
            fs::copy(
                before.join(leani_archive::RELEASE),
                corpus.join(leani_archive::RELEASE),
            )
            .expect("the release before");
        }
        release(&corpus, None, None, None).expect("release");
        sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
        let head = leani_archive::Release::parse(
            &fs::read(corpus.join(leani_archive::RELEASE)).expect("release"),
        )
        .expect("parse")
        .head
        .block;
        (corpus, head, last.last_block)
    };
    let serve = |corpus: &Path, served: &Path| {
        fs::create_dir_all(served).expect("served");
        for entry in fs::read_dir(corpus).expect("corpus") {
            let path = entry.expect("entry").path();
            if path.is_file() {
                fs::copy(&path, served.join(path.file_name().expect("name"))).expect("copy");
            }
        }
    };
    let (older, _, older_reach) = published(2, None, None);
    let (newer, newer_head, newer_reach) = published(3, Some(&older), None);
    let served = directory.path().join("served");
    serve(&older, &served);
    let url = serve_directory(served.clone()).await;
    let signer = fs::read_to_string(served.join("release.json.sig"))
        .expect("signature")
        .split_whitespace()
        .next()
        .expect("a signer")
        .to_owned();
    let config: crate::config::ArchiveConfig = serde_json::from_value(serde_json::json!({
        "remote": {"url": url.as_str(), "signers": [signer]}
    }))
    .expect("config");
    let expected = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let kept = crate::process::ArchiveLocal {
        releases: Some(Arc::new(
            leani_archive::Releases::open(&directory.path().join("releases.json"))
                .expect("releases"),
        )),
        ..crate::process::ArchiveLocal::default()
    };
    let live = leani_archive::ArchiveHandle::from(
        super::super::open_archive(config.clone(), expected, kept.clone(), None)
            .await
            .expect("open"),
    );
    assert_eq!(live.current().head(), older_reach);
    let refresh = || super::super::refresh_release(&live, None, &config, expected, &kept);
    assert!(!refresh().await.expect("the same release"), "nothing newer");
    serve(&newer, &served);
    assert!(refresh().await.expect("a newer release"), "swapped");
    assert_eq!(live.current().head(), newer_reach);
    assert!(!refresh().await.expect("again"), "the same release again");
    serve(&older, &served);
    assert!(refresh().await.is_err(), "an older release is refused");
    assert_eq!(live.current().head(), newer_reach, "and the newer kept");
    // The older corpus released again after the newer release.
    let shorter = directory.path().join("shorter");
    serve(&older, &shorter);
    fs::copy(
        newer.join(leani_archive::RELEASE),
        shorter.join(leani_archive::RELEASE),
    )
    .expect("the newer release");
    release(&shorter, None, None, None).expect("release");
    sign(&key, &[shorter.join(leani_archive::RELEASE)]).expect("sign");
    serve(&shorter, &served);
    assert!(
        refresh().await.is_err(),
        "a newer release that ends before the one the node reads"
    );
    assert_eq!(live.current().head(), newer_reach);
    let (conflicting, later_head, _) = published(4, Some(&newer), Some(newer_head));
    assert!(later_head > newer_head);
    serve(&conflicting, &served);
    let error = refresh()
        .await
        .expect_err("the previous finalized head changed");
    assert!(
        error.to_string().contains(&newer_head.to_string()),
        "{error:#}"
    );
    assert_eq!(live.current().head(), newer_reach);
    serve(&newer, &served);
    assert!(!refresh().await.expect("the kept generation still loads"));
}

/// A newer release a running node cannot record moves nothing: the
/// node's tail stays on the release it kept, so a node started again
/// while the server is down opens that release with its tail.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn a_refresh_that_cannot_record_leaves_the_tail_on_the_kept_release() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let published = |eras: u64, before: Option<&Path>| {
        let corpus = corpus(&directory.path().join(format!("eras-{eras}")), eras);
        let last = read_corpus(&corpus)
            .expect("manifest")
            .files
            .pop()
            .expect("a file");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            last.last_block + 1,
        )
        .expect("writer");
        writer
            .anchor(last.last_block, BlockHash::new(last.last_hash.0))
            .expect("anchor");
        drop(writer);
        if let Some(before) = before {
            fs::copy(
                before.join(leani_archive::RELEASE),
                corpus.join(leani_archive::RELEASE),
            )
            .expect("the release before");
        }
        release(&corpus, None, None, None).expect("release");
        sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
        corpus
    };
    let serve = |corpus: &Path, served: &Path| {
        fs::create_dir_all(served).expect("served");
        for entry in fs::read_dir(corpus).expect("corpus") {
            let path = entry.expect("entry").path();
            if path.is_file() {
                fs::copy(&path, served.join(path.file_name().expect("name"))).expect("copy");
            }
        }
    };
    let older = published(2, None);
    let newer = published(3, Some(&older));
    let served = directory.path().join("served");
    serve(&older, &served);
    let url = serve_directory(served.clone()).await;
    let signer = fs::read_to_string(served.join("release.json.sig"))
        .expect("signature")
        .split_whitespace()
        .next()
        .expect("a signer")
        .to_owned();
    let config: crate::config::ArchiveConfig = serde_json::from_value(serde_json::json!({
        "remote": {"url": url.as_str(), "signers": [signer]}
    }))
    .expect("config");
    let expected = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let releases = directory.path().join("releases.json");
    let local = || crate::process::ArchiveLocal {
        releases: Some(Arc::new(
            leani_archive::Releases::open(&releases).expect("releases"),
        )),
        tail_directory: Some(directory.path().join("tail")),
        ..crate::process::ArchiveLocal::default()
    };
    let kept = local();
    let live = leani_archive::ArchiveHandle::from(
        super::super::open_archive(config.clone(), expected, kept.clone(), None)
            .await
            .expect("open"),
    );
    let older_head = live.current().head();
    serve(&newer, &served);
    // A directory where the record is written first fails the record.
    fs::create_dir(releases.with_extension("partial")).expect("blocker");
    assert!(
        super::super::refresh_release(&live, None, &config, expected, &kept)
            .await
            .is_err()
    );
    assert_eq!(live.current().head(), older_head);
    fs::remove_dir(releases.with_extension("partial")).expect("unblock");
    for name in ["release.json", "release.json.sig"] {
        fs::remove_file(served.join(name)).expect("the server has none");
    }
    let reopened = super::super::open_archive(config, expected, local(), None)
        .await
        .expect("the kept release opens with the tail");
    assert_eq!(reopened.head(), older_head);
}

/// A node whose server gives a newer release that does not hold the
/// blocks its tail continues starts on the release it recorded, and does
/// not record the newer one: it starts the same way the next time.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_starts_on_its_recorded_release_when_a_newer_one_contradicts_its_tail() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let served = directory.path().join("served");
    // A corpus released and signed, after the release in `before` when
    // one is given, and served.
    let publish = |corpus: PathBuf, before: Option<&Path>| {
        let last = read_corpus(&corpus)
            .expect("manifest")
            .files
            .pop()
            .expect("a file");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            last.last_block + 1,
        )
        .expect("writer");
        writer
            .anchor(last.last_block, BlockHash::new(last.last_hash.0))
            .expect("anchor");
        drop(writer);
        if let Some(before) = before {
            fs::copy(
                before.join(leani_archive::RELEASE),
                corpus.join(leani_archive::RELEASE),
            )
            .expect("the release before");
        }
        release(&corpus, None, None, None).expect("release");
        sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
        fs::create_dir_all(&served).expect("served");
        for entry in fs::read_dir(&corpus).expect("corpus") {
            let path = entry.expect("entry").path();
            if path.is_file() {
                fs::copy(&path, served.join(path.file_name().expect("name"))).expect("copy");
            }
        }
        corpus
    };
    let recorded = publish(corpus(&directory.path().join("recorded"), 2), None);
    let url = serve_directory(served.clone()).await;
    let signer = fs::read_to_string(served.join("release.json.sig"))
        .expect("signature")
        .split_whitespace()
        .next()
        .expect("a signer")
        .to_owned();
    let config: crate::config::ArchiveConfig = serde_json::from_value(serde_json::json!({
        "remote": {"url": url.as_str(), "signers": [signer]}
    }))
    .expect("config");
    let expected = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let local = || crate::process::ArchiveLocal {
        releases: Some(Arc::new(
            leani_archive::Releases::open(&directory.path().join("releases.json"))
                .expect("releases"),
        )),
        tail_directory: Some(directory.path().join("tail")),
        ..crate::process::ArchiveLocal::default()
    };
    let head = super::super::open_archive(config.clone(), expected, local(), None)
        .await
        .expect("open")
        .head();

    // Three eras of blocks with other state roots, and so other hashes.
    publish(
        corpus_of(&directory.path().join("other"), "mainnet", 3, |_| {
            BlockHash::new([1; 32])
        }),
        Some(&recorded),
    );
    for _ in 0..2 {
        let started = super::super::open_archive(config.clone(), expected, local(), None)
            .await
            .expect("the recorded release opens with the tail");
        assert_eq!(started.head(), head);
    }
}

/// The logs a running node reads take the blocks of a newer logs corpus
/// once a newer release replaced the one it started with: the planner
/// picks them for blocks only the newer corpus holds.
#[test]
fn live_logs_take_the_blocks_of_a_newer_logs_corpus() {
    use leani_source_api::{FieldProjection, FilterSet, SelectionPolicy, VerificationPolicy};

    let logs = |last: u64| -> Arc<dyn leani_source_api::HistorySource> {
        let range = BlockRange::new(BlockNumber(0), BlockNumber(last)).expect("range");
        Arc::new(leani_testkit::ScriptedHistorySource::from_frames(
            leani_testkit::fixture_source_descriptor("archive-logs", range),
            Vec::new(),
        ))
    };
    let live = crate::process::LiveLogs::new(logs(99));
    live.replace(logs(199));
    let request = leani_source_api::DataRequest {
        chain_id: leani_primitives::ChainId(1),
        range: BlockRange::new(BlockNumber(150), BlockNumber(160)).expect("range"),
        required: leani_primitives::CapabilitySet::of(leani_primitives::Capability::Logs),
        log_fields: leani_primitives::LogFieldSet::ALL,
        allow_filtered: false,
        projection: FieldProjection::default(),
        filters: FilterSet::default(),
        minimum_finality: leani_primitives::Finality::Finalized,
        verification_policy: VerificationPolicy::CompleteCryptographic,
        sparse: false,
    };
    let descriptors = [leani_source_api::HistorySource::descriptor(live.as_ref()).clone()];
    let chosen =
        leani_source_api::select_source(&descriptors, &request, SelectionPolicy::default());
    assert!(chosen.is_ok(), "{chosen:?}");
}

/// `leani archive verify --against` passes a server that publishes the
/// signed corpus as it is and reads its release and head as a node does,
/// and fails one that sends a byte of a file otherwise.
#[tokio::test(flavor = "multi_thread")]
async fn verify_against_compares_a_server_with_the_published_corpus() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let last = read_corpus(&corpus).expect("manifest").files[1].clone();
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    writer
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    drop(writer);
    release(&corpus, None, None, None).expect("release");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
    let served = directory.path().join("served");
    fs::create_dir_all(&served).expect("served");
    for entry in fs::read_dir(&corpus).expect("corpus") {
        let path = entry.expect("entry").path();
        if path.is_file() {
            fs::copy(&path, served.join(path.file_name().expect("name"))).expect("copy");
        }
    }
    let url = serve_directory(served.clone()).await;
    let checked = || {
        let (corpus, url) = (corpus.clone(), url.clone());
        tokio::task::spawn_blocking(move || verify_against(&corpus, None, None, None, &url))
    };
    let passed = checked().await.expect("join");
    assert!(matches!(passed, Ok(Exit::Success)), "{passed:?}");
    let era = served.join(&last.name);
    let mut bytes = fs::read(&era).expect("era");
    bytes[0] ^= 1;
    fs::write(&era, bytes).expect("spoil");
    let failed = checked().await.expect("join");
    assert!(matches!(failed, Ok(Exit::Failure)), "{failed:?}");
}

/// `leani archive verify --against` finds the head of a release with an
/// open era in the last whole era's file, which the runs follow.
#[tokio::test(flavor = "multi_thread")]
async fn verify_against_passes_a_server_whose_release_has_an_open_era() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let run = read_corpus(&corpus).expect("manifest").files[2].clone();
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        run.last_block + 1,
    )
    .expect("writer");
    writer
        .anchor(run.last_block, BlockHash::new(run.last_hash.0))
        .expect("anchor");
    drop(writer);
    release(&corpus, None, None, None).expect("release");
    let released = leani_archive::Release::parse(
        &fs::read(corpus.join(leani_archive::RELEASE)).expect("release"),
    )
    .expect("a release");
    assert!(released.open.is_some(), "the release names an open era");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    sign(&key, &[corpus.join(leani_archive::RELEASE)]).expect("sign");
    let url = serve_directory(corpus.clone()).await;
    let passed =
        tokio::task::spawn_blocking(move || verify_against(&corpus, None, None, None, &url))
            .await
            .expect("join");
    assert!(matches!(passed, Ok(Exit::Success)), "{passed:?}");
}

/// `leani archive publish` refuses a key others can read and an output
/// that is its source before it verifies, and releases nothing while
/// verify fails; once it passes, it releases and signs the corpus with
/// the periods beside it and lays out in `--out` what a server stores of
/// them but the release, so a server holding that and then the release
/// passes `verify --against`.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn publish_releases_only_what_verifies_and_lays_out_the_server() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let last = read_corpus(&corpus).expect("manifest").files[1].clone();
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    writer
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    drop(writer);
    let beside = directory.path().join("periods");
    periods(&corpus, &beside, 2, 0, NonZeroUsize::MIN).expect("periods");
    let locator = corpus.join("locator");
    let located = alloy_primitives::keccak256(b"a transaction");
    let add = |hashes: &[(u64, B256, Vec<B256>)]| {
        let opened = leani_archive::Locator::open(&locator);
        let mut adding = opened.adding(1 << 20).expect("adding");
        adding.add(hashes).expect("add");
        adding.finish().expect("finish");
    };
    // A release names a locator that places every era it names.
    let first = read_corpus(&corpus).expect("manifest").files[0].clone();
    add(&located_blocks(first.first_block, last.last_block - 1));
    add(&[(last.last_block, last.last_hash, vec![located])]);
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).expect("mode");
    let out = directory.path().join("upload");
    let published = |out: PathBuf| {
        let (corpus, beside, key) = (corpus.clone(), beside.clone(), key.clone());
        tokio::task::spawn_blocking(move || {
            publish(
                &corpus,
                Some(&beside),
                None,
                None,
                &key,
                &out,
                NonZeroUsize::MIN,
            )
        })
    };

    let shared = published(out.clone()).await.expect("join");
    assert!(shared.is_err(), "a key others can read: {shared:?}");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let onto = published(corpus.clone()).await.expect("join");
    assert!(onto.is_err(), "its own corpus as the output: {onto:?}");
    assert!(!corpus.join(leani_archive::RELEASE).exists());

    let era = corpus.join(&last.name);
    let kept = fs::read(&era).expect("era");
    let mut spoiled = kept.clone();
    // Within the first record: no reader reads the version record before it.
    spoiled[16] ^= 1;
    fs::write(&era, &spoiled).expect("spoil");
    let refused = published(out.clone()).await.expect("join");
    assert!(matches!(refused, Ok(Exit::Failure)), "{refused:?}");
    assert!(!corpus.join(leani_archive::RELEASE).exists());
    assert!(!out.exists());

    fs::write(&era, &kept).expect("restore");
    let passed = published(out.clone()).await.expect("join");
    assert!(matches!(passed, Ok(Exit::Success)), "{passed:?}");
    assert!(out.join(&last.name).is_file());
    let staged_periods = fs::read_dir(out.join("periods"))
        .expect("the periods where the server keeps them")
        .count();
    assert!(staged_periods > 0);
    let segment = fs::read_dir(out.join("locator"))
        .expect("the corpus's own locator where the server keeps it")
        .map(|entry| entry.expect("entry").path())
        .find(|path| path.is_dir())
        .expect("its segment");
    assert_eq!(
        fs::read_dir(&segment).expect("segment").count(),
        257,
        "every bucket of the segment and its hashes"
    );
    assert!(
        !out.join(leani_archive::RELEASE).exists(),
        "the release goes up last"
    );
    let signature = format!(
        "{}{}",
        leani_archive::RELEASE,
        leani_archive::SIGNATURE_SUFFIX
    );
    for name in [leani_archive::RELEASE, &signature] {
        fs::copy(corpus.join(name), out.join(name)).expect("release");
    }
    let url = serve_directory(out.clone()).await;
    let (served, held, beside_held, locator_held) =
        (url.clone(), corpus.clone(), beside.clone(), locator.clone());
    let checked = tokio::task::spawn_blocking(move || {
        verify_against(
            &held,
            Some(&beside_held),
            None,
            Some(&locator_held),
            &served,
        )
    })
    .await
    .expect("join");
    assert!(matches!(checked, Ok(Exit::Success)), "{checked:?}");

    // A node reads the transaction's place from the server's locator.
    let read_place = || {
        let (served, held, signature) = (url.clone(), corpus.clone(), signature.clone());
        tokio::task::spawn_blocking(move || {
            let runtime = tokio::runtime::Handle::current();
            let bytes = fs::read(held.join(leani_archive::RELEASE)).expect("release");
            let signatures = fs::read_to_string(held.join(&signature)).expect("signature");
            let signers = leani_archive::manifest_signers(&bytes, &signatures);
            let release = leani_archive::read_release(
                &served,
                &leani_archive::Trust {
                    threshold: signers.len(),
                    signers,
                },
                leani_archive::Expected {
                    chain_id: 1,
                    genesis_hash: None,
                },
                &runtime,
                None,
            )
            .expect("the served release");
            leani_archive::open_remote_locator(&served, &release, &runtime, None)
                .expect("opened")
                .expect("the release names a locator")
                .locate(&located)
        })
    };
    assert_eq!(
        read_place().await.expect("join").expect("located"),
        [leani_archive::Located::Transaction {
            block: last.last_block,
            position: 0
        }]
    );

    // A bucket the server holds other bytes of is an error, not a hash the
    // locator lacks.
    let bucket = fs::read_dir(&segment)
        .expect("segment")
        .map(|entry| entry.expect("entry").path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&format!("{:02x}-", located[0])))
        })
        .expect("the transaction's bucket");
    let mut bytes = fs::read(&bucket).expect("bucket");
    bytes[0] ^= 1;
    fs::write(&bucket, bytes).expect("other bytes");
    assert!(read_place().await.expect("join").is_err());

    // A locator that changed after its release is not laid out.
    add(&[(1, alloy_primitives::keccak256(b"a later block"), Vec::new())]);
    let layout = leani_archive::Layout {
        corpus: &corpus,
        periods: Some(&beside),
        logs: None,
        locator: Some(&locator),
    };
    let changed = leani_archive::stage(layout, &directory.path().join("again"));
    assert!(
        changed
            .as_ref()
            .is_err_and(|error| error.to_string().contains("changed after it was released")),
        "{changed:?}"
    );
}

/// A follow stops as soon as it is asked to, during a run or the pause
/// after one, instead of running on until a signal kills it.
#[tokio::test]
async fn a_follow_stops_once_asked_to() {
    let runs = std::sync::atomic::AtomicUsize::new(0);
    let stop = CancellationToken::new();
    let paused = tokio::time::timeout(
        Duration::from_secs(10),
        follow(Duration::from_secs(3_600), &stop, || async {
            runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            stop.cancel();
        }),
    )
    .await
    .expect("stops during the pause");
    assert!(matches!(paused, Exit::Interrupted));
    assert_eq!(runs.load(std::sync::atomic::Ordering::Relaxed), 1);
    let stop = CancellationToken::new();
    let stopping = stop.clone();
    drop(tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        stopping.cancel();
    }));
    let hung = tokio::time::timeout(
        Duration::from_secs(10),
        follow(Duration::from_secs(3_600), &stop, std::future::pending),
    )
    .await
    .expect("stops during a run");
    assert!(matches!(hung, Exit::Interrupted));
}

/// `leani archive generate index` writes an index bundle per period of
/// blocks next to the corpus manifest, named by its hash, and the
/// manifest lists each by its name, size, hash and blocks. Writing them
/// again keeps the bundle of a range whose files stayed, which a node
/// then fetches no more, and replaces one whose files changed. Blocks of
/// an era that is not whole yet change no bundle, and then the manifest
/// is left as it is; a kept bundle whose bytes changed is written again.
#[test]
fn index_bundles_are_written_per_period_and_kept_while_their_files_stay() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), crate::cli::PERIOD_ERAS + 1);
    index(&corpus, None).expect("index");
    let listed = read_corpus(&corpus).expect("manifest").bundles;
    assert_eq!(listed.len(), 2, "a closed period and the eras after it");
    for (range, bundle) in (0..).zip(&listed) {
        let bytes = fs::read(corpus.join(&bundle.name)).expect("bundle");
        let hash = B256::from(*blake3::hash(&bytes).as_bytes());
        assert_eq!(
            bundle,
            &leani_retro_bal::ManifestBundle {
                name: format!(
                    "mainnet-index-{range:05}-{}.bundle",
                    alloy_primitives::hex::encode(hash)
                ),
                bytes: bytes.len() as u64,
                hash,
                first_block: range * BUNDLE_BLOCKS,
                last_block: (range + 1) * BUNDLE_BLOCKS - 1,
            }
        );
    }
    let next = read_corpus(&corpus)
        .expect("manifest")
        .files
        .last()
        .expect("a file")
        .last_block
        + 1;
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        next,
    )
    .expect("writer");
    let push = |writer: &mut CorpusWriter, blocks: std::ops::Range<u64>| {
        for number in blocks {
            writer
                .push(&fixture_block(number, &|_| BlockHash::ZERO, &|number| {
                    number
                }))
                .expect("push");
        }
        writer.flush().expect("flush");
    };
    push(&mut writer, next..next + 10);
    let partial = fs::read(corpus.join("manifest.json")).expect("manifest");
    index(&corpus, None).expect("index");
    assert_eq!(
        fs::read(corpus.join("manifest.json")).expect("manifest"),
        partial,
        "an era that is not whole yet changes no bundle"
    );
    push(&mut writer, next + 10..next + BLOCKS_PER_ERA);
    drop(writer);
    let first = corpus.join(&listed[0].name);
    let inode =
        |path: &Path| std::os::unix::fs::MetadataExt::ino(&fs::metadata(path).expect("bundle"));
    let written = inode(&first);
    index(&corpus, None).expect("index");
    let again = read_corpus(&corpus).expect("manifest").bundles;
    assert_eq!(again[0], listed[0], "the closed period's bundle stays");
    assert_eq!(inode(&first), written, "unwritten");
    assert_ne!(again[1].name, listed[1].name);
    assert!(
        !corpus.join(&listed[1].name).exists(),
        "the bundle it replaced"
    );

    // A listed bundle is kept only while its bytes are the ones listed.
    let mut damaged = fs::read(&first).expect("bundle");
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    fs::write(&first, damaged).expect("damage");
    index(&corpus, None).expect("index");
    assert_eq!(
        B256::from(*blake3::hash(&fs::read(&first).expect("bundle")).as_bytes()),
        listed[0].hash,
        "written again"
    );
}

/// The bundles are listed in the manifest they were built from: one
/// written meanwhile, as by a replay adding an era, is not replaced by
/// the older listing.
#[test]
fn bundles_are_not_listed_in_a_manifest_written_meanwhile() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let before = read_corpus(&corpus).expect("manifest");
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        2 * BLOCKS_PER_ERA,
    )
    .expect("writer");
    for number in 2 * BLOCKS_PER_ERA..3 * BLOCKS_PER_ERA {
        writer
            .push(&fixture_block(number, &|_| BlockHash::ZERO, &|number| {
                number
            }))
            .expect("push");
    }
    writer.flush().expect("flush");
    drop(writer);
    let error = super::bundles::bundle(&corpus, None, before)
        .expect_err("a manifest written meanwhile")
        .to_string();
    assert!(error.contains("was written while"), "{error}");
    assert_eq!(read_corpus(&corpus).expect("manifest").files.len(), 3);
}

/// An edit of a periods listing keeps the piece size it names: the files
/// a bucket holds for it are in pieces of that size.
#[test]
fn an_edited_periods_listing_keeps_its_piece_size() {
    let directory = tempfile::tempdir().expect("tempdir");
    let listing = Periods {
        format: leani_archive::PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 1,
        piece_bytes: Some(64 << 20),
        files: Vec::new(),
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: Vec::new(),
    };
    fs::write(
        directory.path().join(PERIODS_MANIFEST),
        serde_json::to_vec(&listing).expect("json"),
    )
    .expect("listing");
    update_periods(directory.path(), 1, |_| ()).expect("edit");
    let edited = Periods::read(directory.path()).expect("periods");
    assert_eq!(edited.piece_bytes, Some(64 << 20));
    assert!(edited.sequence > 1);
}

/// `leani archive verify` passes a corpus, its periods and its address
/// index as they were written, and fails once a byte of a record that
/// no read touches changes.
#[test]
fn verify_finds_a_changed_byte_in_a_record_no_read_touches() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 4);
    let out = directory.path().join("periods");
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    addresses(&corpus, &out, None, NonZeroUsize::MIN).expect("addresses");
    let verified =
        || verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Success));
    let era = corpus.join(&read_corpus(&corpus).expect("manifest").files[1].name);
    let mut bytes = fs::read(&era).expect("era");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(&era, bytes).expect("spoil");
    assert!(matches!(verified(), Exit::Failure));
}

/// A release names the archive's locator only once it places every
/// block of every era the release names and of the runs of its open era: a
/// locator that lacks one would answer its hashes as unknown. It keeps the
/// locator the release before names while nothing else changed, unless that
/// one's manifest is one a node no longer reads, and names the locator
/// again once its open era grew.
#[test]
fn a_release_names_only_a_locator_that_places_every_era() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let manifest = read_corpus(&corpus).expect("manifest");
    let last = manifest.files.last().expect("last").clone();
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    writer
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    drop(writer);
    let locator = corpus.join("locator");
    let add = |first: u64, last: u64| {
        let opened = leani_archive::Locator::open(&locator);
        let mut adding = opened.adding(1 << 20).expect("adding");
        adding.add(&located_blocks(first, last)).expect("add");
        adding.finish().expect("finish");
    };
    let released = || {
        release(&corpus, None, None, Some(&locator)).expect("release");
        let bytes = fs::read(corpus.join(leani_archive::RELEASE)).expect("release");
        leani_archive::Release::parse(&bytes).expect("parse")
    };
    let (first, second) = (&manifest.files[0], &manifest.files[1]);
    add(second.first_block, second.last_block);
    assert_eq!(released().locator, None, "the locator lacks era 0");
    add(first.first_block, first.first_block);
    add(first.first_block + 2, first.last_block);
    assert_eq!(released().locator, None, "an interior block is missing");
    add(first.first_block + 1, first.first_block + 1);
    assert_eq!(released().locator, None, "the open era is missing");
    add(last.first_block, last.last_block);
    let current = released().locator.expect("the locator places every era");

    let held = |name: &str| locator.join(Path::new(name).file_name().expect("name"));
    let mut rootless: serde_json::Value =
        serde_json::from_slice(&fs::read(held(&current.name)).expect("manifest")).expect("json");
    for segment in rootless["segments"].as_array_mut().expect("segments") {
        segment.as_object_mut().expect("segment").remove("roots");
    }
    let rootless = serde_json::to_vec(&rootless).expect("json");
    let digest = leani_retro_bal::digest(&rootless);
    let name = leani_archive::PartKind::Locator.name(&digest);
    fs::write(held(&name), &rootless).expect("a manifest without roots");
    let path = corpus.join(leani_archive::RELEASE);
    let mut before: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).expect("release")).expect("json");
    before["locator"] =
        serde_json::json!({ "name": name, "bytes": rootless.len(), "digest": digest });
    fs::write(&path, serde_json::to_vec(&before).expect("json")).expect("release");
    assert_eq!(released().locator, Some(current.clone()));

    let (zero, number) = (|_| BlockHash::ZERO, |number| number);
    let grown = last.last_block + 3;
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    for block in last.last_block + 1..=grown {
        writer
            .push(&fixture_block(block, &zero, &number))
            .expect("push");
    }
    writer.flush().expect("flush");
    writer.anchor(grown, hash(grown)).expect("anchor");
    drop(writer);
    assert_eq!(released().locator, None, "the open era's new blocks");
    add(last.last_block + 1, grown);
    let later = released().locator.expect("the locator places the open era");
    assert_ne!(later, current, "the locator follows the open era");
    let listed = |part: &leani_archive::ReleasePart| {
        leani_archive::LocatorManifest::parse(&fs::read(held(&part.name)).expect("manifest"))
            .expect("parse")
            .segments
    };
    let (before, after) = (listed(&current), listed(&later));
    assert_eq!(
        after[..after.len() - 1],
        before[..before.len() - 1],
        "only the open era's segment is written again"
    );
}

/// A release whose locator's newest segment has a bucket cut within an
/// entry is refused before it writes or signs anything.
#[test]
fn a_release_refuses_a_locator_whose_newest_bucket_is_cut_short() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let manifest = read_corpus(&corpus).expect("manifest");
    let last = manifest.files.last().expect("last").clone();
    let mut writer = CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer");
    writer
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    drop(writer);
    let locator = corpus.join("locator");
    for file in &manifest.files {
        let opened = leani_archive::Locator::open(&locator);
        let mut adding = opened.adding(1 << 20).expect("adding");
        adding
            .add(&[(file.last_block, file.last_hash, Vec::new())])
            .expect("add");
        adding.finish().expect("finish");
    }
    let newest = fs::read_dir(&locator)
        .expect("locator")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.is_dir())
        .max()
        .expect("a segment");
    let bucket = fs::read_dir(&newest)
        .expect("segment")
        .map(|entry| entry.expect("entry").path())
        .find(|path| {
            path.extension().is_some_and(|extension| extension == "loc")
                && path.file_stem().is_some_and(|stem| stem.len() == 2)
                && fs::metadata(path).is_ok_and(|metadata| metadata.len() > 0)
        })
        .expect("a bucket with entries");
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&bucket)
        .expect("bucket");
    let length = file.metadata().expect("metadata").len();
    file.set_len(length - 5).expect("truncate");

    assert!(
        release(&corpus, None, None, Some(&locator)).is_err(),
        "a cut bucket"
    );
    assert!(
        !corpus.join(leani_archive::RELEASE).exists(),
        "no release is written"
    );
}

/// A release is refused while the corpus's anchor names another hash
/// than the block the corpus holds there, as a manifest put back from
/// elsewhere may: its provenance would sign a block the archive lacks.
#[test]
fn a_release_refuses_an_anchor_of_another_hash_than_its_block() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let manifest = read_corpus(&corpus).expect("manifest");
    let last = manifest.files.last().expect("last");
    CorpusWriter::open(
        &corpus,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer")
    .anchor(last.last_block, BlockHash::new(last.last_hash.0))
    .expect("anchor");
    assert!(release(&corpus, None, None, None).is_ok());

    let path = corpus.join("manifest.json");
    let mut restored: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).expect("manifest")).expect("json");
    restored["anchor"]["hash"] = serde_json::json!(B256::repeat_byte(9));
    fs::write(&path, serde_json::to_vec(&restored).expect("json")).expect("manifest");
    assert!(release(&corpus, None, None, None).is_err());
}

/// A local export can start with a catalog entry for an absent file.
#[tokio::test]
async fn steps_from_the_erae_mirror_leave_what_it_starts_after() {
    let directory = tempfile::tempdir().expect("tempdir");
    let dir = corpus(directory.path(), 2);
    let mirror = directory.path().join("erae");
    fs::create_dir_all(&mirror).expect("mirror");
    let short = hex::encode(&hash(3 * BLOCKS_PER_ERA - 1).0[..4]);
    fs::write(
        mirror.join("checksums_sha256.txt"),
        format!("{}  mainnet-00002-{short}.erae\n", "00".repeat(32)),
    )
    .expect("catalog");
    let run = Run {
        dir: dir.clone(),
        state: directory.path().join("state"),
        to_block: None,
        endpoint: Some(url::Url::from_directory_path(&mirror).expect("url")),
        exports: None,
        config: directory.path().join("leani.toml"),
        chain: leani_chain::ChainRegistry::standard()
            .get("mainnet")
            .expect("chain"),
        publish: None,
        packing: tokio::sync::Mutex::default(),
    };
    let stepped = run.mirrored_steps().await;
    assert!(matches!(stepped, Ok(Exit::Success)), "{stepped:?}");
    assert!(!dir.join("logs").exists() && !dir.join("locator").exists());
}

#[tokio::test]
async fn a_missing_early_era_does_not_hide_a_later_locator_gap() {
    let directory = tempfile::tempdir().expect("tempdir");
    let dir = corpus(directory.path(), 2);
    let mirror = directory.path().join("erae");
    fs::create_dir(&mirror).expect("mirror");
    let name = leani_source_erae::export::era_filename("mainnet", 1, hash(2 * BLOCKS_PER_ERA - 1));
    fs::write(mirror.join(&name), b"truncated").expect("era");
    fs::write(
        mirror.join(leani_source_erae::CATALOG_FILE),
        format!("{}  {name}\n", "42".repeat(32)),
    )
    .expect("catalog");
    let run = Run {
        dir,
        state: directory.path().join("state"),
        to_block: None,
        endpoint: Some(Url::from_directory_path(&mirror).expect("url")),
        exports: None,
        config: directory.path().join("leani.toml"),
        chain: leani_chain::ChainRegistry::standard()
            .get("mainnet")
            .expect("chain"),
        publish: None,
        packing: tokio::sync::Mutex::default(),
    };
    let error = run
        .mirrored_steps()
        .await
        .expect_err("the second era is corrupt");
    assert!(
        format!("{error:#}").contains("read blocks 8192"),
        "{error:#}"
    );
}

/// `leani archive verify` checks an era's reads file with its era: it
/// passes one as written and fails once the listing names the reads
/// file of other blocks, or a byte of the reads file changes.
#[test]
fn verify_checks_an_eras_reads_file_with_it() {
    let list = hex::decode(
        include_str!("../../../../primitives/tests/fixtures/sepolia_bal_12072511.hex").trim(),
    )
    .expect("list hex");
    let write = |directory: &Path, root: u8| -> PathBuf {
        let corpus = directory.join("corpus");
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        for number in 0..10 {
            let mut block =
                fixture_block(number, &|_| BlockHash::new([root; 32]), &|number| number);
            block.diffs = StateDiff::from_block_access_list(&list).expect("list");
            writer.push(&block).expect("push");
        }
        writer.flush().expect("flush");
        corpus
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = write(&directory.path().join("one"), 1);
    let other = write(&directory.path().join("other"), 2);
    let verified = || verify(&corpus, None, None, None, NonZeroUsize::MIN, None).expect("verify");
    let listing = |reads: &leani_retro_bal::ManifestSidecar| {
        let mut manifest = read_corpus(&corpus).expect("manifest");
        manifest.files[0].reads = Some(reads.clone());
        fs::write(
            corpus.join(leani_retro_bal::MANIFEST),
            serde_json::to_vec_pretty(&manifest).expect("json"),
        )
        .expect("manifest");
    };
    assert!(matches!(verified(), Exit::Success));
    let own = read_corpus(&corpus).expect("manifest").files[0]
        .reads
        .clone()
        .expect("reads");
    let foreign = read_corpus(&other).expect("manifest").files[0]
        .reads
        .clone()
        .expect("reads");
    fs::copy(other.join(&foreign.name), corpus.join(&foreign.name)).expect("copy");
    listing(&foreign);
    assert!(
        matches!(verified(), Exit::Failure),
        "the reads of other blocks"
    );
    listing(&own);
    assert!(matches!(verified(), Exit::Success));
    let path = corpus.join(&own.name);
    let mut bytes = fs::read(&path).expect("reads");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(&path, bytes).expect("spoil");
    assert!(matches!(verified(), Exit::Failure), "a changed byte");
}

/// A publish checks an entry again until the bucket holds each of its
/// files: an era that went up before its sidecar is checked with it.
#[test]
fn verify_checks_an_entry_until_each_of_its_files_went_up() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 2);
    let era = read_corpus(&corpus).expect("manifest").files[0].clone();
    let sidecar = era.sidecar.as_ref().expect("sidecar");
    fs::write(corpus.join(&sidecar.name), b"torn").expect("spoil");
    let verified = |uploaded: &[&str]| {
        let uploaded = uploaded.iter().map(|name| (*name).to_owned()).collect();
        verify_except(
            &corpus,
            None,
            None,
            None,
            NonZeroUsize::MIN,
            None,
            &uploaded,
        )
        .expect("verify")
    };
    assert!(
        matches!(verified(&[&era.name]), Exit::Failure),
        "the sidecar is yet to go up"
    );
    assert!(
        matches!(verified(&[&era.name, &sidecar.name]), Exit::Success),
        "both went up"
    );
}

/// A period is checked against the eras it was compacted from while their
/// files are here: one that outlives eras a prune took is checked by its
/// own records.
#[test]
fn verify_checks_a_period_whose_eras_a_prune_took() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 4);
    let out = directory.path().join("periods");
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    let era = read_corpus(&corpus).expect("manifest").files[1].clone();
    for name in era.names() {
        fs::remove_file(corpus.join(name)).expect("remove");
    }
    let noted: Vec<&str> = era.names().collect();
    fs::write(corpus.join(".pruned"), noted.join("\n")).expect("pruned");
    assert!(matches!(
        verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify"),
        Exit::Success
    ));

    // One put back under its name is checked like any other.
    fs::write(corpus.join(&era.name), b"not the era").expect("restore");
    assert!(matches!(
        verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify"),
        Exit::Failure
    ));
}

/// An era that went missing without a prune noting it excuses no check of
/// a period over it, though the era itself went up and is checked no more.
#[test]
fn verify_refuses_a_period_whose_uploaded_era_went_missing() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 4);
    let out = directory.path().join("periods");
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    let era = read_corpus(&corpus).expect("manifest").files[1].clone();
    for name in era.names() {
        fs::remove_file(corpus.join(name)).expect("remove");
    }
    let uploaded = era.names().map(str::to_owned).collect();
    assert!(matches!(
        verify_except(
            &corpus,
            Some(&out),
            None,
            None,
            NonZeroUsize::MIN,
            None,
            &uploaded
        )
        .expect("verify"),
        Exit::Failure
    ));
}

/// A base's state root needs none of its eras, so a base that outlives
/// eras a prune took is still held to its head's.
#[test]
fn verify_checks_the_state_of_a_base_whose_eras_a_prune_took() {
    let directory = tempfile::tempdir().expect("tempdir");
    // Headers of zero state roots, which the records do not hash to.
    let corpus = corpus_of(directory.path(), "sepolia", 1, |_| BlockHash::ZERO);
    let out = directory.path().join("periods");
    fs::create_dir_all(&out).expect("out");
    let manifest = read_corpus(&corpus).expect("manifest");
    let era = manifest.files[0].clone();
    let building = out.join("building");
    let scratch = tempfile::tempdir_in(&out).expect("scratch");
    let built = leani_retro_bal::build_base(
        &corpus,
        &manifest,
        0,
        header_rlp(era.last_block, BlockHash::ZERO),
        &[],
        &building,
        scratch.path(),
        3,
    )
    .expect("base");
    drop(scratch);
    assert_ne!(built.state_root, built.header_root);
    let stem = "sepolia-base-00000".to_owned();
    let name = leani_retro_bal::place_rooted(&building, &stem, &B256::from(built.root), "erarb")
        .expect("place");
    let entry = ManifestFile {
        name: name.clone(),
        first_block: 0,
        last_block: era.last_block,
        last_hash: era.last_hash,
        bytes: built.bytes,
        root: B256::from(built.root),
        content_root: Some(B256::from(built.content_root)),
        sidecar: None,
        reads: None,
    };
    update_periods(&out, manifest.chain_id, |(listed, _, _, checked)| {
        checked.insert(name);
        listed.insert(stem, entry);
    })
    .expect("list");
    let verified =
        || verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Failure));
    for name in era.names() {
        fs::remove_file(corpus.join(name)).expect("remove");
    }
    let noted: Vec<&str> = era.names().collect();
    fs::write(corpus.join(".pruned"), noted.join("\n")).expect("pruned");
    assert!(matches!(verified(), Exit::Failure));
}

/// `leani archive verify` refuses a corpus whose eras do not chain: an
/// era whose first block's parent is not the last block of the era
/// before, though each era hashes to its listing.
#[test]
fn verify_refuses_eras_that_do_not_chain() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(&directory.path().join("one"), 2);
    let other = corpus_of(&directory.path().join("other"), "mainnet", 2, |number| {
        holder_root(number, &[])
    });
    let verified = || verify(&corpus, None, None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Success));
    let foreign = read_corpus(&other).expect("manifest").files[1].clone();
    let sidecar = foreign.sidecar.as_ref().expect("sidecar").name.clone();
    for name in [&foreign.name, &sidecar] {
        fs::copy(other.join(name), corpus.join(name)).expect("copy");
    }
    let mut manifest = read_corpus(&corpus).expect("manifest");
    manifest.files[1] = foreign;
    manifest.anchor = None;
    fs::write(
        corpus.join(leani_retro_bal::MANIFEST),
        serde_json::to_vec_pretty(&manifest).expect("json"),
    )
    .expect("manifest");
    assert!(matches!(verified(), Exit::Failure));
}

/// Verify refuses a base a node refuses once a read reaches it: one
/// whose eras the corpus no longer holds, here the same blocks with other
/// timestamps, though its state and window still match them.
#[test]
fn verify_refuses_a_base_of_other_eras() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 2, state_root);
    let out = directory.path().join("periods");
    base(&corpus, &out, Some(1), &head(state_root)).expect("base");
    let verified =
        || verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Success));
    fs::remove_dir_all(&corpus).expect("the eras the base was built from");
    corpus_dated(directory.path(), "sepolia", 2, state_root, |number| {
        number + 1
    });
    assert!(matches!(verified(), Exit::Failure));
}

/// Verify refuses a base its listing does not name checked, as a node
/// refuses it.
#[test]
fn verify_refuses_a_base_its_listing_does_not_name_checked() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 2, state_root);
    let out = directory.path().join("periods");
    base(&corpus, &out, Some(1), &head(state_root)).expect("base");
    let verified =
        || verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Success));
    let mut listed = Periods::read(&out).expect("periods");
    assert!(!listed.checked.is_empty(), "the base is listed checked");
    listed.checked.clear();
    fs::write(
        out.join(PERIODS_MANIFEST),
        serde_json::to_vec_pretty(&listed).expect("json"),
    )
    .expect("periods");
    assert!(matches!(verified(), Exit::Failure));
    // A file pruned from the directory does not excuse the ones still there.
    fs::write(out.join(".pruned"), "sepolia-period-00000-00031-00.erarb\n").expect("pruned");
    assert!(matches!(verified(), Exit::Failure));
}

/// `leani archive verify` holds a logs era to the block hashes of the
/// state corpus: one of other blocks after the parent they share fails.
#[test]
fn verify_refuses_a_logs_era_of_other_blocks() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 1);
    let era = read_corpus(&corpus).expect("manifest").files[0].clone();
    let written = |name: &str, hash: &dyn Fn(u64) -> BlockHash| {
        let logs = directory.path().join(name);
        let mut writer = leani_retro_bal::LogsWriter::open(&logs, "mainnet", 1).expect("writer");
        let mut blocks = writer.era();
        for number in era.first_block..=era.last_block {
            blocks
                .push(&leani_retro_bal::LogBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    logs: Vec::new(),
                })
                .expect("block");
        }
        writer
            .commit(blocks.write().expect("era").expect("entry"))
            .expect("commit");
        logs
    };
    let verified = |logs: &Path| {
        verify(&corpus, None, Some(logs), None, NonZeroUsize::MIN, None).expect("verify")
    };
    assert!(matches!(verified(&written("logs", &hash)), Exit::Success));
    let other = written("other", &|number| {
        BlockHash::new(alloy_primitives::keccak256(number.to_be_bytes()).0)
    });
    assert!(matches!(verified(&other), Exit::Failure));
}

/// `leani archive verify` checks each index bundle the manifest lists
/// against the hash it lists it by.
#[test]
fn verify_refuses_an_index_bundle_of_other_bytes() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 1);
    index(&corpus, None).expect("bundles");
    let verified = || verify(&corpus, None, None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Success));
    let bundle = corpus.join(&read_corpus(&corpus).expect("manifest").bundles[0].name);
    let mut bytes = fs::read(&bundle).expect("bundle");
    bytes[0] ^= 1;
    fs::write(&bundle, bytes).expect("other bytes");
    assert!(matches!(verified(), Exit::Failure));
}

/// A listed period compacted from other eras than the corpus's, as one
/// kept from before the eras were written again, is compacted again.
#[test]
fn a_listed_period_of_other_eras_is_compacted_again() {
    let directory = tempfile::tempdir().expect("tempdir");
    let before = corpus_of(&directory.path().join("before"), "mainnet", 2, |_| {
        BlockHash::ZERO
    });
    let again = corpus_of(&directory.path().join("again"), "mainnet", 2, |_| {
        BlockHash::new([1; 32])
    });
    let out = directory.path().join("periods");
    let sources = || {
        let listed = Periods::read(&out).expect("periods").files[0].clone();
        EraFile::open_local(&out, &listed, Listing::Periods, 1)
            .expect("period")
            .sources()
            .expect("sources")
            .expect("compacted")
            .1
    };
    let roots = |corpus: &Path| -> Vec<B256> {
        read_corpus(corpus).expect("manifest").files[..2]
            .iter()
            .map(|file| file.content_root.expect("root"))
            .collect()
    };
    periods(&before, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    assert_eq!(sources(), roots(&before));
    periods(&again, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    assert_eq!(sources(), roots(&again));
}

/// Each write of `periods.json` is a newer generation, as each of a
/// corpus manifest's is.
#[test]
fn each_periods_write_is_a_newer_generation() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 4);
    let out = directory.path().join("periods");
    let sequence = || Periods::read(&out).expect("periods").sequence;
    periods(&corpus, &out, 2, 2, NonZeroUsize::MIN).expect("periods");
    let first = sequence();
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    assert!(first > 1_700_000_000, "numbered by the time");
    assert!(sequence() > first);
}

/// A base is listed once it hashes to the state root in its last
/// block's header, and is left unlisted when that differs.
#[test]
fn a_base_is_listed_only_when_it_matches_its_last_header() {
    let state_root = |number: u64| {
        let account = alloy_trie::TrieAccount {
            balance: alloy_primitives::U256::from(number + 1),
            ..alloy_trie::TrieAccount::default()
        };
        let root = alloy_trie::root::state_root_unhashed([(
            alloy_primitives::Address::repeat_byte(0x55),
            account,
        )]);
        BlockHash::new(root.0)
    };
    for right in [true, false] {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus_of(directory.path(), "sepolia", 1, |number| {
            if right {
                state_root(number)
            } else {
                BlockHash::ZERO
            }
        });
        let out = directory.path().join("periods");
        let built = base(
            &corpus,
            &out,
            Some(0),
            &head(|number| {
                if right {
                    state_root(number)
                } else {
                    BlockHash::ZERO
                }
            }),
        );
        assert_eq!(built.is_ok(), right, "{built:?}");
        let listed = out.join(PERIODS_MANIFEST).exists()
            && Periods::read(&out)
                .expect("periods")
                .files
                .iter()
                .any(|file| stem(&file.name) == "sepolia-base-00000");
        assert_eq!(listed, right);
        if right {
            let verified = verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None);
            assert!(matches!(verified, Ok(Exit::Success)), "{verified:?}");
            let left = fs::read_dir(&out)
                .expect("out")
                .filter(|entry| {
                    let name = entry.as_ref().expect("entry").file_name();
                    name.to_string_lossy().contains("scratch")
                })
                .count();
            assert_eq!(left, 0, "the check's scratch space is gone");
        }
    }
}

/// An edit of `periods.json` waits while another holds its lock, then
/// edits what that one wrote, so an edit from another command running at
/// the same time is kept.
#[test]
fn periods_edits_wait_for_each_other_and_keep_both() {
    let directory = tempfile::tempdir().expect("tempdir");
    let out = directory.path();
    let entry = |stem: &str, era: u64| {
        let root = B256::repeat_byte(u8::try_from(era + 1).expect("era"));
        let name = leani_retro_bal::rooted_name(stem, &root, "erarb");
        fs::write(out.join(&name), b"a period").expect("file");
        ManifestFile {
            name,
            first_block: era * BLOCKS_PER_ERA,
            last_block: (era + 2) * BLOCKS_PER_ERA - 1,
            last_hash: B256::ZERO,
            bytes: 8,
            root,
            content_root: Some(root),
            sidecar: None,
            reads: None,
        }
    };
    let first = entry("mainnet-period-00000-00001", 0);
    update_periods(out, 1, |(listed, _, _, _)| {
        listed.insert("mainnet-period-00000-00001".to_owned(), first)
    })
    .expect("first edit");
    let held = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(out.join(PERIODS_LOCK))
        .expect("lock file");
    held.lock().expect("held");
    let second = entry("mainnet-period-00002-00003", 2);
    let (done, landed) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            update_periods(out, 1, |(listed, _, _, _)| {
                listed.insert("mainnet-period-00002-00003".to_owned(), second)
            })
            .expect("second edit");
            done.send(()).expect("done");
        });
        assert!(
            landed.recv_timeout(Duration::from_millis(200)).is_err(),
            "it waits while the lock is held"
        );
        drop(held);
        landed
            .recv_timeout(Duration::from_secs(10))
            .expect("it lands once the lock is free");
    });
    let listed = Periods::read(out).expect("periods").files;
    assert_eq!(listed.len(), 2, "both edits kept: {listed:?}");
}

/// A base builds on the checked base and the periods listed before it,
/// reading only the eras after them, and holds what one built from
/// genesis holds: with the eras they span gone it is built still.
#[test]
fn a_base_builds_on_the_base_and_periods_before_it() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 5, state_root);
    let content_root = |out: &Path| {
        Periods::read(out)
            .expect("periods")
            .files
            .iter()
            .find(|file| stem(&file.name) == "sepolia-base-00004")
            .and_then(|file| file.content_root)
            .expect("the base through era 4")
    };
    let genesis = directory.path().join("from-genesis");
    base(&corpus, &genesis, Some(4), &head(state_root)).expect("base from genesis");
    let out = directory.path().join("periods");
    base(&corpus, &out, Some(1), &head(state_root)).expect("base through era 1");
    periods(&corpus, &out, 2, 2, NonZeroUsize::MIN).expect("period of eras 2 and 3");
    for era in &read_corpus(&corpus).expect("manifest").files[..4] {
        fs::remove_file(corpus.join(&era.name)).expect("an era gone");
    }
    base(&corpus, &out, Some(4), &head(state_root)).expect("base on base and period");
    assert_eq!(content_root(&out), content_root(&genesis));
}

/// With no base listed, a base builds on the periods from genesis,
/// reading only the eras after them, and holds what one built from the
/// eras holds: with the eras the periods span gone it is built still.
#[test]
fn a_first_base_builds_on_the_periods_from_genesis() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 5, state_root);
    let content_root = |out: &Path| {
        Periods::read(out)
            .expect("periods")
            .files
            .iter()
            .find(|file| stem(&file.name) == "sepolia-base-00004")
            .and_then(|file| file.content_root)
            .expect("the base through era 4")
    };
    let genesis = directory.path().join("from-genesis");
    base(&corpus, &genesis, Some(4), &head(state_root)).expect("base from genesis");
    let out = directory.path().join("periods");
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods of eras 0-1 and 2-3");
    for era in &read_corpus(&corpus).expect("manifest").files[..4] {
        fs::remove_file(corpus.join(&era.name)).expect("an era gone");
    }
    base(&corpus, &out, Some(4), &head(state_root)).expect("base on the periods");
    assert_eq!(content_root(&out), content_root(&genesis));
}

/// A run's replay writes the logs corpus of a new archive, and goes on
/// with one that reaches its state's head; one that lags is left to the
/// logs step.
#[test]
fn a_run_replays_its_logs_unless_they_lag() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 1);
    let logs = corpus.join("logs");
    assert_eq!(replay_logs(&corpus, None).expect("new"), Some(logs.clone()));
    assert_eq!(
        replay_logs(&corpus, Some(5)).expect("no logs"),
        None,
        "eraE fills them"
    );
    let mut writer = leani_retro_bal::LogsWriter::open(&logs, "mainnet", 1).expect("logs");
    for number in 0..BLOCKS_PER_ERA {
        writer
            .push(&leani_retro_bal::LogBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: number,
                state_root: BlockHash::ZERO,
                logs: Vec::new(),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    assert_eq!(
        replay_logs(&corpus, Some(BLOCKS_PER_ERA - 1)).expect("reaching"),
        Some(logs)
    );
    assert_eq!(
        replay_logs(&corpus, Some(BLOCKS_PER_ERA)).expect("lagging"),
        None,
        "a block short"
    );
}

/// A base built on a corpus continuing an earlier base holds what one
/// built from genesis through the same era holds, and names the same
/// eras as its sources.
#[test]
fn a_base_on_a_continued_corpus_is_the_base_from_genesis() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let genesis = corpus_of(directory.path(), "sepolia", 5, state_root);
    let genesis_periods = genesis.join("periods");
    base(&genesis, &genesis_periods, Some(1), &head(state_root)).expect("base through era 1");
    let from_genesis = directory.path().join("from-genesis");
    base(&genesis, &from_genesis, Some(4), &head(state_root)).expect("base from genesis");
    let window = window_of(
        directory.path(),
        &genesis_periods,
        "sepolia-base-00001",
        3,
        state_root,
        |number| number,
    );
    let out = window.join("periods");
    base(&window, &out, Some(4), &head(state_root)).expect("base on the window");
    let built = |periods: &Path| {
        let listed = Periods::read(periods)
            .expect("periods")
            .files
            .into_iter()
            .find(|file| stem(&file.name) == "sepolia-base-00004")
            .expect("the base through era 4");
        let sources = EraFile::open_local(periods, &listed, Listing::Periods, 1)
            .and_then(|base| base.sources())
            .expect("sources");
        (listed.content_root, sources)
    };
    assert_eq!(built(&out), built(&from_genesis));
}

/// A corpus continuing a base is generated and released as one from
/// genesis is, from its first era: its periods, the bases of the years
/// after its own and an index of its eras, and a release of its eras
/// that names the base and the genesis of the chain its chain ID names,
/// publishes the base with them and verifies.
#[test]
fn a_corpus_continuing_a_base_is_generated_and_released_from_it() {
    let state_root = |number| holder_root(number, &[]);
    // Era 4 holds the first block of a year.
    let new_year = 1_640_995_200;
    let timestamp = move |number: u64| {
        if number / BLOCKS_PER_ERA < 4 {
            new_year - 1
        } else {
            new_year + number
        }
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let genesis = corpus_dated(directory.path(), "sepolia", 2, state_root, timestamp);
    let genesis_periods = genesis.join("periods");
    base(&genesis, &genesis_periods, Some(1), &head(state_root)).expect("base through era 1");
    let window = window_of(
        directory.path(),
        &genesis_periods,
        "sepolia-base-00001",
        4,
        state_root,
        timestamp,
    );
    let out = window.join("periods");

    periods(&window, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    base(&window, &out, Some(4), &head(state_root)).expect("base on the window");
    addresses(&window, &out, None, NonZeroUsize::MIN).expect("address index");
    index(&window, Some(&out)).expect("bundles");
    let (listed, addresses_listed, _, _) = listed_periods(&out).expect("listing");
    assert_eq!(
        listed.keys().map(String::as_str).collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "sepolia-base-00001",
            "sepolia-base-00004",
            "sepolia-period-00002-00003",
            "sepolia-period-00004-00005",
        ])
    );
    let [addresses_listed] = &addresses_listed[..] else {
        panic!("one segment of the address index: {addresses_listed:?}");
    };
    assert_eq!(
        (addresses_listed.first_block, addresses_listed.last_block),
        (2 * BLOCKS_PER_ERA, 6 * BLOCKS_PER_ERA - 1)
    );

    let last = read_corpus(&window)
        .expect("manifest")
        .files
        .last()
        .expect("last")
        .clone();
    CorpusWriter::open(
        &window,
        "sepolia",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer")
    .anchor(last.last_block, BlockHash::new(last.last_hash.0))
    .expect("anchor");
    release(&window, Some(&out), None, None).expect("release");
    let released = leani_archive::Release::parse(
        &fs::read(window.join(leani_archive::RELEASE)).expect("release"),
    )
    .expect("parse");
    assert_eq!(
        released.genesis_hash,
        leani_chain::ethereum_mainnet().genesis_hash
    );
    assert_eq!(released.head.block, 6 * BLOCKS_PER_ERA - 1);
    let corpus_part =
        Manifest::parse(&fs::read(window.join(&released.corpus.name)).expect("corpus part"))
            .expect("parse");
    assert_eq!(
        corpus_part.base.map(|base| stem(&base.name).to_owned()),
        Some("sepolia-base-00001".to_owned())
    );
    assert_eq!(
        corpus_part.files.first().map(|file| file.first_block),
        Some(2 * BLOCKS_PER_ERA)
    );
    let layout = leani_archive::Layout {
        corpus: &window,
        periods: Some(&out),
        logs: None,
        locator: None,
    };
    assert!(
        leani_archive::published(layout)
            .expect("published")
            .iter()
            .any(|(name, _)| name.starts_with("periods/sepolia-base-00001-")),
        "the release publishes the base the corpus continues"
    );
    assert!(matches!(
        verify(&window, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify"),
        Exit::Success
    ));
}

/// Every step goes on from what it finds: the logs and locator of the
/// eras they lack, from the first such era, and an address index only when
/// none is listed through the last whole era.
#[test]
fn every_step_goes_on_from_what_it_finds() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 3, state_root);
    let manifest = read_corpus(&corpus).expect("manifest");
    let last = manifest.files.last().expect("a file").last_block;
    let (logs, locator) = (
        directory.path().join("logs"),
        directory.path().join("locator"),
    );
    assert_eq!(logs_from(&corpus, &logs).expect("logs"), Some(0));
    let mut writer = leani_retro_bal::LogsWriter::open(&logs, "sepolia", 1).expect("logs writer");
    let hash = |number: u64| BlockHash::new(alloy_primitives::keccak256(number.to_be_bytes()).0);
    let mut write_logs = |first: u64, last: u64| {
        let mut era = writer.era();
        for number in first..=last {
            era.push(&leani_retro_bal::LogBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: number,
                state_root: BlockHash::ZERO,
                logs: Vec::new(),
            })
            .expect("block");
        }
        writer
            .commit(era.write().expect("era").expect("entry"))
            .expect("commit");
    };
    for file in &manifest.files[..2] {
        write_logs(file.first_block, file.last_block);
    }
    assert_eq!(logs_from(&corpus, &logs).expect("logs"), Some(2));
    // The partial last era has grown past the logs written of it.
    let (whole, partial) = (&manifest.files[2], &manifest.files[3]);
    write_logs(whole.first_block, whole.last_block);
    write_logs(partial.first_block, partial.last_block - 5);
    assert_eq!(logs_from(&corpus, &logs).expect("logs"), Some(3));
    let missing = |eras: &[u64]| {
        locator_ranges(&manifest.files, &locator, &eras.iter().copied().collect()).expect("locator")
    };
    assert_eq!(missing(&[0, 1, 2, 3]), [(0, last)]);
    assert_eq!(
        missing(&[0, 2, 3]),
        [(0, manifest.files[0].last_block), (whole.first_block, last)]
    );
    assert_eq!(missing(&[2]), [(whole.first_block, whole.last_block)]);
    assert!(missing(&[]).is_empty());
    let opened = leani_archive::Locator::open(&locator);
    let mut adding = opened.adding(1 << 20).expect("adding");
    for file in &manifest.files[..2] {
        adding
            .add(&[(file.last_block, file.last_hash, Vec::new())])
            .expect("add");
    }
    adding.finish().expect("finish");
    assert_eq!(missing(&[0, 1, 2, 3]), [(whole.first_block, last)]);
    let mut adding = opened.adding(1 << 20).expect("adding");
    adding
        .add(&[(partial.last_block, partial.last_hash, Vec::new())])
        .expect("add");
    adding.finish().expect("finish");
    assert_eq!(
        missing(&[0, 1, 2, 3]),
        [(whole.first_block, whole.last_block)],
        "skip the partial era replay already added after the gap"
    );
    let out = directory.path().join("periods");
    assert!(!index_listed(&corpus, &out).expect("index"));
    addresses(&corpus, &out, None, NonZeroUsize::MIN).expect("addresses");
    assert!(index_listed(&corpus, &out).expect("index"));
    // An index that ends with the corpus but starts after its first
    // era, as one listed before the corpus grew at its start, leaves
    // eras without an index.
    update_periods(&out, manifest.chain_id, |(_, addresses, _, _)| {
        addresses[0].first_block += BLOCKS_PER_ERA;
    })
    .expect("listing");
    assert!(!index_listed(&corpus, &out).expect("index"));
}

/// A published archive keeps on its bucket every file its release
/// names, and here what later runs read: the eras of the bundle ranges
/// its packs hold go, era 0 and the packs stay, and the listings keep what
/// went. A file the bucket held at its
/// size before the run stays as it is. A later run on what is left
/// extends the index from it, releases the new era and uploads only
/// what changed.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn a_published_archive_keeps_what_later_runs_read() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("publisher.key");
    fs::write(&key, alloy_primitives::hex::encode([0x42; 32])).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let state_root = |number| holder_root(number, &[]);
    let timestamp = |number| number;
    let corpus = corpus_of(directory.path(), "sepolia", 36, state_root);
    let out = corpus.join("periods");
    let headers = |eras| packs::tests::dated(eras, state_root, timestamp);
    let steps = || -> Result<()> {
        addresses(&corpus, &out, None, NonZeroUsize::MIN)?;
        packs::build(
            &corpus,
            &out,
            None,
            &headers,
            NonZeroUsize::MIN,
            packs::SPANS,
        )?;
        index(&corpus, Some(&out))?;
        Ok(())
    };
    let anchor = || {
        let last = read_corpus(&corpus)
            .expect("manifest")
            .files
            .last()
            .expect("last")
            .clone();
        CorpusWriter::open(
            &corpus,
            "sepolia",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            last.last_block + 1,
        )
        .expect("writer")
        .anchor(last.last_block, BlockHash::new(last.last_hash.0))
        .expect("anchor");
    };
    steps().expect("steps");
    anchor();
    let unheld = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (endpoint, objects, puts) = super::upload::tests::observed_bucket(None, {
        let (listing, unheld) = (corpus.join(packs::LISTING_LOCK), unheld.clone());
        move |key, _| {
            let listing = fs::File::open(&listing).expect("the packs' lock");
            if listing.try_lock().is_ok() {
                unheld.lock().expect("unheld").push(key.to_owned());
            }
        }
    })
    .await;
    let prefix = "leani-archive/v1/ethereum-sepolia/";
    let before = read_corpus(&corpus).expect("manifest").files;
    let (early, torn) = (&before[2].name, &before[3].name);
    objects.lock().expect("objects").extend([
        (
            format!("{prefix}{early}"),
            fs::read(corpus.join(early)).expect("era"),
        ),
        (format!("{prefix}{torn}"), b"torn".to_vec()),
    ]);
    let publish = Publish {
        bucket: super::upload::tests::sepolia(&endpoint),
        key_file: key,
    };
    let exports = directory.path().join("erae");
    fs::create_dir_all(&exports).expect("erae");
    let exported = "sepolia-00036-00000036.erae";
    fs::write(exports.join(exported), b"era 36").expect("era");
    fs::write(
        exports.join(leani_source_erae::CATALOG_FILE),
        format!(
            "{}  {exported}\n",
            alloy_primitives::hex::encode(<sha2::Sha256 as sha2::Digest>::digest(b"era 36"))
        ),
    )
    .expect("catalog");
    let runs = super::release::open_runs(&corpus).expect("runs");
    let blocks: Vec<String> = runs
        .iter()
        .map(|run| crate::process::erae_export::run_name("sepolia", run).expect("name"))
        .collect();
    assert!(!blocks.is_empty(), "the corpus is writing an era");
    fs::create_dir_all(exports.join("open")).expect("open");
    for name in &blocks {
        fs::write(exports.join("open").join(name), b"a run's blocks").expect("blocks");
    }
    assert!(matches!(
        publish
            .pass(&corpus, Some((&exports, "sepolia")))
            .await
            .expect("publish"),
        Exit::Success
    ));
    let sent = puts.lock().expect("puts").clone();
    let order = |key: String| sent.iter().position(|sent| *sent == key).expect("sent");
    let release = leani_archive::Release::parse(
        &fs::read(corpus.join(leani_archive::RELEASE)).expect("release"),
    )
    .expect("release");
    assert_eq!(
        release.open_blocks,
        blocks
            .iter()
            .map(|name| leani_archive::BlocksFile {
                name: name.clone(),
                pieces: 0
            })
            .collect::<Vec<_>>(),
        "the release lists the blocks of each run of its open era"
    );
    for name in &blocks {
        assert!(
            order(format!("{prefix}erae/open/{name}"))
                < order(format!("{prefix}{}", leani_archive::RELEASE)),
            "a run's blocks go up before a release that lists them"
        );
    }
    assert!(
        order(format!("{prefix}erae/{exported}"))
            < order(format!("{prefix}{}", leani_archive::RELEASE)),
        "an era's eraE file goes up before a release that names the era"
    );
    assert!(
        !sent.contains(&format!("{prefix}{early}")),
        "a file the bucket holds at its size stays"
    );
    assert!(
        sent.contains(&format!("{prefix}{torn}")),
        "one at another size goes up again"
    );

    let layout = leani_archive::Layout {
        corpus: &corpus,
        periods: Some(&out),
        logs: None,
        locator: None,
    };
    let held = |name: &str| {
        objects
            .lock()
            .expect("objects")
            .contains_key(&format!("{prefix}{name}"))
    };
    let names = leani_archive::published(layout).expect("published");
    assert!(
        names.iter().all(|(name, _)| held(name)),
        "the bucket holds the release"
    );
    let eras = read_corpus(&corpus).expect("manifest").files;
    let here = |name: &str| corpus.join(name).exists();
    assert!(here(&eras[0].name), "era 0 names the genesis hash");
    assert!(
        eras[1..32].iter().all(|era| !here(&era.name)),
        "range 0 went"
    );
    assert!(
        eras[32..].iter().all(|era| here(&era.name)),
        "the range the packs end in stays"
    );
    assert!(pruned(&corpus).expect("pruned").contains(&eras[1].name));
    assert!(
        matches!(
            verify(&corpus, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify"),
            Exit::Success
        ),
        "a pruned archive checks what is left"
    );
    let packed = || -> Vec<String> {
        let packs = packs::listed_packs(&corpus)
            .expect("packs")
            .expect("listed");
        (packs.files.into_iter())
            .map(|pack| format!("packs/{}", pack.name))
            .collect()
    };
    let packs_before = packed();
    assert_eq!(packs_before.len(), 3, "one whole and two of changes");
    assert!(packs_before.iter().all(|name| held(name)));
    // The address index's segments: the first period, and the eras after it.
    let segments = Periods::read(&out).expect("periods").address_indexes;
    let [kept, replaced] = [&segments[0].name, &segments[1].name];
    assert_eq!(segments.len(), 2);
    assert!(held(&format!("periods/{kept}")) && held(&format!("periods/{replaced}")));

    let mut writer = CorpusWriter::open(
        &corpus,
        "sepolia",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        36 * BLOCKS_PER_ERA + 10,
    )
    .expect("writer");
    for number in 36 * BLOCKS_PER_ERA + 10..37 * BLOCKS_PER_ERA + 10 {
        writer
            .push(&fixture_block(number, &state_root, &timestamp))
            .expect("push");
    }
    writer.flush().expect("flush");
    drop(writer);
    anchor();
    steps().expect("steps on a pruned archive");
    puts.lock().expect("puts").clear();
    assert!(matches!(
        publish.pass(&corpus, None).await.expect("publish again"),
        Exit::Success
    ));
    let release = leani_archive::Release::parse(
        &fs::read(corpus.join(leani_archive::RELEASE)).expect("release"),
    )
    .expect("parse");
    assert_eq!(release.head.block, 37 * BLOCKS_PER_ERA - 1);
    let (_, index, _, _) = listed_periods(&out).expect("listing");
    assert_eq!(
        index.iter().map(|segment| &segment.name).next(),
        Some(kept),
        "an era more leaves the first segment as it was"
    );
    assert_eq!(
        index.last().expect("index").last_block,
        37 * BLOCKS_PER_ERA - 1
    );
    assert!(held(&format!("periods/{kept}")));
    assert!(
        held(&format!("periods/{replaced}")),
        "the index the release before named stays for the nodes still on it"
    );
    assert!(
        leani_archive::published(layout)
            .expect("published")
            .iter()
            .all(|(name, _)| held(name)),
        "what the newer release names stays"
    );
    assert!(
        pruned(&corpus).expect("pruned").contains(&eras[1].name),
        "a later run keeps what went listed"
    );
    let packs_now = packed();
    assert_eq!(
        packs_now[..2],
        packs_before[..2],
        "an era more joins the last"
    );
    assert_ne!(packs_now[2], packs_before[2]);
    assert!(
        held(&packs_before[2]),
        "the pack the release before named stays for the nodes still on it"
    );
    let sent = puts.lock().expect("puts").clone();
    assert!(sent.iter().any(|key| key.ends_with(leani_archive::RELEASE)));
    assert!(
        !eras[..36]
            .iter()
            .any(|era| sent.contains(&format!("{prefix}{}", era.name))),
        "the eras the bucket holds stay there"
    );
    assert!(
        unheld.lock().expect("unheld").is_empty(),
        "a pack built meanwhile is not listed before a pass ends"
    );
}

/// The era of the corpus's anchor stays when the packs and the bucket hold
/// its whole range: the next release checks the anchor against its header.
#[test]
fn a_prune_keeps_the_anchors_era() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 32, state_root);
    let out = corpus.join("periods");
    addresses(&corpus, &out, None, NonZeroUsize::MIN).expect("address index");
    let headers = |eras| packs::tests::dated(eras, state_root, |number| number);
    let jobs = NonZeroUsize::MIN;
    packs::build(&corpus, &out, None, &headers, jobs, packs::SPANS).expect("packs");
    index(&corpus, Some(&out)).expect("index");
    let mut manifest = read_corpus(&corpus).expect("manifest");
    let last = manifest.files[31].clone();
    manifest.anchor = Some(leani_retro_bal::ManifestAnchor {
        block: last.last_block,
        hash: last.last_hash,
    });
    manifest.write(&corpus).expect("anchor");
    release(&corpus, Some(&out), None, None).expect("release");

    let endpoint = Url::parse("http://127.0.0.1:1/").expect("url");
    let bucket = super::upload::tests::sepolia(&endpoint);
    let layout = leani_archive::Layout {
        corpus: &corpus,
        periods: Some(&out),
        logs: None,
        locator: None,
    };
    let names = leani_archive::published(layout).expect("published");
    let ledger = names
        .iter()
        .fold(format!("# {}\n", bucket.url()), |ledger, (name, _)| {
            ledger + name + "\n"
        });
    fs::write(corpus.join(".uploaded"), ledger).expect("ledger");
    let uploaded = super::upload::Uploaded::open(&corpus, &bucket).expect("ledger");
    let prune = || super::prune::prune(&corpus, Some(&out), None, &uploaded).expect("prune");
    prune();
    let here = |era: usize| corpus.join(&manifest.files[era].name).exists();
    assert!(here(0) && here(31) && (1..31).all(|era| !here(era)));
    release(&corpus, Some(&out), None, None).expect("a release after it");
}

/// A release of a corpus with packs lists the address indexes and the base
/// the corpus continues, not the periods, later bases and key indexes its
/// directory still has.
#[test]
fn a_release_with_packs_lists_no_periods() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let genesis = corpus_of(directory.path(), "sepolia", 2, state_root);
    let genesis_periods = genesis.join("periods");
    base(&genesis, &genesis_periods, Some(1), &head(state_root)).expect("base through era 1");
    let window = window_of(
        directory.path(),
        &genesis_periods,
        "sepolia-base-00001",
        2,
        state_root,
        |number| number,
    );
    let out = window.join("periods");
    periods(&window, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    base(&window, &out, Some(3), &head(state_root)).expect("a later base");
    keys(&window, &out, 2, 0, NonZeroUsize::MIN).expect("key index");
    addresses(&window, &out, None, NonZeroUsize::MIN).expect("address index");
    let last = read_corpus(&window)
        .expect("manifest")
        .files
        .last()
        .expect("last")
        .clone();
    CorpusWriter::open(
        &window,
        "sepolia",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        last.last_block + 1,
    )
    .expect("writer")
    .anchor(last.last_block, BlockHash::new(last.last_hash.0))
    .expect("anchor");
    let released = || {
        release(&window, Some(&out), None, None).expect("release");
        let pointer = fs::read(window.join(leani_archive::RELEASE)).expect("release");
        let pointer = leani_archive::Release::parse(&pointer).expect("parse");
        let part = pointer.periods.expect("periods").name;
        Periods::parse(&fs::read(window.join(part)).expect("part")).expect("parse")
    };
    let before = released();
    assert_eq!((before.files.len(), before.keys.len()), (3, 1));

    index(&window, Some(&out)).expect("index");
    let headers = |eras| packs::tests::dated(eras, state_root, |number| number);
    packs::build(
        &window,
        &out,
        None,
        &headers,
        NonZeroUsize::MIN,
        packs::SPANS,
    )
    .expect("packs");
    let packed = released();
    let names: Vec<&str> = packed.files.iter().map(|file| stem(&file.name)).collect();
    assert_eq!(names, ["sepolia-base-00001"]);
    assert_eq!(packed.checked, [packed.files[0].name.clone()]);
    assert!(packed.keys.is_empty());
    assert_eq!(packed.address_indexes, before.address_indexes);

    // A bundle from before the packs serves, whatever else it holds, and
    // goes on to when an era of it is gone.
    let bundles = read_corpus(&window).expect("manifest").bundles;
    let era = window.join(&read_corpus(&window).expect("manifest").files[0].name);
    fs::remove_file(&era).expect("remove");
    index(&window, Some(&out)).expect("index");
    assert_eq!(read_corpus(&window).expect("manifest").bundles, bundles);

    let left_out = super::release::unreleased(&window, &out).expect("left out");
    let left_out: Vec<&str> = left_out.iter().map(|name| stem(name)).collect();
    let of = |file: &ManifestFile| format!("periods/{}", stem(&file.name));
    let later: Vec<String> = (before.files[1..].iter().chain(&before.keys))
        .map(of)
        .collect();
    assert!(later.iter().all(|name| left_out.contains(&name.as_str())));
    assert!(!left_out.contains(&"periods/sepolia-base-00001"));
}

/// Following the chain writes new eras' eraE files into the mirror the
/// steps read, so it refuses a mirror that is not a folder.
#[tokio::test]
async fn following_needs_an_erae_folder() {
    let generate = |endpoint: &str| GenerateArchive {
        network: "ethereum-mainnet".to_owned(),
        command: None,
        dir: Some(PathBuf::from("/nonexistent/archive")),
        state: Some(PathBuf::from("/nonexistent/state")),
        to_block: None,
        erae_endpoint: Some(Url::parse(endpoint).expect("url")),
        yes: true,
        follow: true,
        every: Duration::from_secs(600),
        publish_to: None,
        key_file: None,
        region: "auto".to_owned(),
    };
    let refused = Box::pin(generate_all(
        generate("https://mirror.example/erae/"),
        Path::new("x.toml"),
    ))
    .await
    .expect_err("a remote mirror");
    assert!(refused.to_string().contains("file://"), "{refused:#}");
}

/// A base listed but not checked starts no chain, though it names the
/// eras from genesis as its sources: a later base reads those eras.
#[test]
fn a_base_does_not_build_on_an_unchecked_base() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 5, state_root);
    let out = directory.path().join("periods");
    base(&corpus, &out, Some(1), &head(state_root)).expect("base through era 1");
    let mut listed = Periods::read(&out).expect("periods");
    listed.checked.clear();
    fs::write(
        out.join(PERIODS_MANIFEST),
        serde_json::to_vec_pretty(&listed).expect("json"),
    )
    .expect("periods");
    for era in &read_corpus(&corpus).expect("manifest").files[..2] {
        fs::remove_file(corpus.join(&era.name)).expect("an era gone");
    }
    let built = base(&corpus, &out, Some(4), &head(state_root));
    assert!(
        built.is_err_and(|error| error.to_string().contains("No such file")),
        "the eras the unchecked base holds are read"
    );
}

/// A child another thread forks holds a copy of the lock's descriptor
/// until it execs: a base build right after the last one waits it out.
#[test]
fn a_base_builds_while_a_forked_copy_of_the_last_lock_closes() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 1, state_root);
    let out = directory.path().join("periods");
    fs::create_dir_all(&out).expect("out");
    let held = fs::File::create(out.join(BASE_LOCK)).expect("lock file");
    held.try_lock().expect("lock");
    let copy = held.try_clone().expect("copy");
    drop(held);
    let closing = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        drop(copy);
    });
    base(&corpus, &out, Some(0), &head(state_root)).expect("base");
    closing.join().expect("copy closed");
}

/// A base build removes the scratch space a stopped build left in its
/// output directory.
#[test]
fn a_base_build_removes_what_a_stopped_one_left() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 1, state_root);
    let out = directory.path().join("periods");
    let stale = out.join(format!("{BASE_SCRATCH}stopped")).join("leaves");
    fs::create_dir_all(&stale).expect("stale scratch");
    base(&corpus, &out, Some(0), &head(state_root)).expect("base");
    assert!(!out.join(format!("{BASE_SCRATCH}stopped")).exists());
}

/// A base build computes its state root in scratch space of its own:
/// a directory already in its output, whatever its name, stays as it was.
#[test]
fn a_base_build_leaves_the_rest_of_its_output_alone() {
    let state_root = |number| holder_root(number, &[]);
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "sepolia", 1, state_root);
    let out = directory.path().join("periods");
    let kept = out.join("root-scratch").join("kept");
    fs::create_dir_all(kept.parent().expect("parent")).expect("directory");
    fs::write(&kept, b"not the build's").expect("file");
    base(&corpus, &out, Some(0), &head(state_root)).expect("base");
    assert_eq!(fs::read(&kept).expect("kept file"), b"not the build's");
    let left: Vec<_> = fs::read_dir(&out)
        .expect("out")
        .map(|entry| entry.expect("entry").file_name())
        .filter(|name| name.to_string_lossy().contains("scratch") && name != "root-scratch")
        .collect();
    assert!(
        left.is_empty(),
        "the build's scratch space is gone: {left:?}"
    );
}

/// A base keeps the accounts its eras leave existing with nothing in
/// them, which its header's state root holds; one whose root differs is
/// refused and leaves the base listed before it as it was.
#[test]
fn a_base_matches_its_header_with_the_empty_accounts_its_eras_keep() {
    let empty = alloy_primitives::Address::repeat_byte(0x66);
    let directory = tempfile::tempdir().expect("tempdir");
    let roots = |number: u64| holder_root(number, &[empty][..usize::from(number >= 3)]);
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let hashed = |number: u64| {
        BlockHash::new(alloy_primitives::keccak256(header_rlp(number, roots(number))).0)
    };
    for number in 0..2 * BLOCKS_PER_ERA {
        let mut changes = AccountChanges::new(alloy_primitives::Address::repeat_byte(0x55));
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: alloy_primitives::U256::from(number + 1),
        }];
        let mut diffs = vec![StateDiff::retro_account(changes, &[])];
        if number == 3 {
            diffs.push(StateDiff::retro_account_existing(
                AccountChanges::new(empty),
                &[],
                &[leani_primitives::EmptyAccountChange {
                    block_access_index: 1,
                    exists: true,
                }],
            ));
        }
        writer
            .push(&RetroBlock {
                number,
                hash: hashed(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hashed),
                timestamp: number,
                state_root: roots(number),
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let out = directory.path().join("periods");
    base(&corpus, &out, Some(0), &head(roots)).expect("checked base");
    let listed = || -> Vec<(String, bool)> {
        let periods = Periods::read(&out).expect("periods");
        periods
            .files
            .iter()
            .map(|file| (file.name.clone(), periods.checked.contains(&file.name)))
            .collect()
    };
    let checked = listed();
    assert_eq!(
        checked
            .iter()
            .map(|(name, checked)| (stem(name), *checked))
            .collect::<Vec<_>>(),
        [("mainnet-base-00000", true)]
    );
    let kept = fs::read(out.join(&checked[0].0)).expect("base");
    let without_it = |number| holder_root(number, &[]);
    assert!(
        base(&corpus, &out, Some(0), &head(without_it)).is_err(),
        "a header without the empty account"
    );
    assert_eq!(listed(), checked);
    assert_eq!(fs::read(out.join(&checked[0].0)).expect("base"), kept);
    assert!(!out.join("mainnet-base-00000.erarb.partial").exists());
}

/// An address index of the whole eras is listed in `periods.json`, and
/// later periods and bases keep it there.
#[test]
fn an_address_index_is_listed_and_kept_by_later_runs() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_of(directory.path(), "mainnet", 2, |number| {
        holder_root(number, &[])
    });
    let out = directory.path().join("periods");
    let listed = || Periods::read(&out).expect("periods").address_indexes;
    addresses(&corpus, &out, None, NonZeroUsize::MIN).expect("addresses");
    let index = listed();
    assert_eq!(
        index
            .iter()
            .map(|segment| (stem(&segment.name), segment.first_block, segment.last_block))
            .collect::<Vec<_>>(),
        [("mainnet-addresses-00000-00001", 0, 2 * BLOCKS_PER_ERA - 1)]
    );
    periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods");
    base(
        &corpus,
        &out,
        None,
        &head(|number| holder_root(number, &[])),
    )
    .expect("base");
    assert_eq!(listed(), index);
}

/// The address index is kept in the segments its split names. An era
/// more changes the last segment alone, and segments merge where the
/// split says, without the era files a prune took, into the segments one
/// build from every era writes. No replaced segment's file is left.
#[test]
fn the_address_index_grows_by_its_last_segment_and_merges_segments() {
    // Periods of two eras and years of four, split as the real ones are.
    fn split(head: u64) -> Vec<(u64, u64)> {
        let next = head + 1;
        [
            (0, next / 4 * 4),
            (next / 4 * 4, next / 2 * 2),
            (next / 2 * 2, next),
        ]
        .into_iter()
        .filter(|(first, end)| first < end)
        .map(|(first, end)| (first, end - 1))
        .collect()
    }
    let directory = tempfile::tempdir().expect("tempdir");
    let [stepped, whole] = ["stepped", "whole"].map(|name| directory.path().join(name));
    let (pruned, kept) = (corpus(&stepped, 5), corpus(&whole, 5));
    let out = directory.path().join("periods");
    let listed = |out: &Path| Periods::read(out).expect("periods").address_indexes;
    let spans = |out: &Path| -> Vec<(u64, u64)> {
        listed(out)
            .iter()
            .map(|segment| {
                (
                    segment.first_block / BLOCKS_PER_ERA,
                    segment.last_block / BLOCKS_PER_ERA,
                )
            })
            .collect()
    };
    let expected: [&[(u64, u64)]; 5] = [
        &[(0, 0)],
        &[(0, 1)],
        &[(0, 1), (2, 2)],
        &[(0, 3)],
        &[(0, 3), (4, 4)],
    ];
    let mut first = None;
    for (head, expected) in expected.into_iter().enumerate() {
        if head == 3 {
            // As a prune leaves the eras the segments at hand cover.
            for era in &read_corpus(&pruned).expect("manifest").files[..3] {
                fs::remove_file(pruned.join(&era.name)).expect("remove");
            }
        }
        index_addresses(&pruned, &out, Some(head as u64), NonZeroUsize::MIN, split)
            .expect("addresses");
        assert_eq!(spans(&out), expected, "through era {head}");
        if head == 1 {
            first = Some(listed(&out)[0].clone());
        }
        if head == 2 {
            assert_eq!(Some(&listed(&out)[0]), first.as_ref(), "kept as it was");
        }
    }
    let fresh = directory.path().join("fresh");
    index_addresses(&kept, &fresh, Some(4), NonZeroUsize::MIN, split).expect("addresses");
    let names =
        |out: &Path| -> Vec<String> { listed(out).into_iter().map(|file| file.name).collect() };
    assert_eq!(names(&out), names(&fresh), "named by the same roots");
    let mut left: Vec<String> = fs::read_dir(&out)
        .expect("out")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.contains("-addresses-"))
        .collect();
    left.sort();
    assert_eq!(left, names(&out));
}

/// A run of eras with an era file that is gone, as after a prune, is
/// not compacted; the runs whose files are there are.
#[test]
fn a_period_of_eras_that_are_gone_is_left_out() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus(directory.path(), 4);
    let out = directory.path().join("periods");
    let gone = read_corpus(&corpus).expect("manifest").files[0]
        .name
        .clone();
    fs::remove_file(corpus.join(gone)).expect("remove");
    assert!(matches!(
        periods(&corpus, &out, 2, 0, NonZeroUsize::MIN).expect("periods"),
        Exit::Success
    ));
    let listed: Vec<String> = Periods::read(&out)
        .expect("periods")
        .files
        .iter()
        .map(|file| stem(&file.name).to_owned())
        .collect();
    assert_eq!(listed, ["mainnet-period-00002-00003"]);
}

/// Key indexes are listed in `periods.json` by runs of eras counted
/// from genesis: one of each complete run, kept by later runs of the
/// command, and one of the whole eras after the last complete run,
/// which the index of the eras a longer corpus holds there replaces.
/// Each checks against the eras it covers; one listed for other eras
/// fails the check.
#[test]
fn key_indexes_are_listed_by_runs_and_the_last_one_grows() {
    let directory = tempfile::tempdir().expect("tempdir");
    let [shorter, longer] = ["shorter", "longer"].map(|name| directory.path().join(name));
    let (three, four) = (corpus(&shorter, 3), corpus(&longer, 4));
    let out = directory.path().join("periods");
    let listed = || Periods::read(&out).expect("periods").keys;
    let spans = |keys: &[ManifestFile]| -> Vec<(String, u64, u64)> {
        keys.iter()
            .map(|index| {
                let name = stem(&index.name).to_owned();
                (name, index.first_block, index.last_block)
            })
            .collect()
    };
    let era = BLOCKS_PER_ERA;
    keys(&three, &out, 2, 0, NonZeroUsize::MIN).expect("keys");
    let first = listed();
    assert_eq!(
        spans(&first),
        [
            ("mainnet-keys-00000-00001".to_owned(), 0, 2 * era - 1),
            ("mainnet-keys-00002-00002".to_owned(), 2 * era, 3 * era - 1)
        ]
    );
    keys(&three, &out, 2, 0, NonZeroUsize::MIN).expect("keys");
    assert_eq!(listed(), first, "indexes of the same eras are kept");

    keys(&four, &out, 2, 0, NonZeroUsize::MIN).expect("keys");
    let grown = listed();
    assert_eq!(grown[0], first[0]);
    assert_eq!(
        spans(&grown[1..]),
        [("mainnet-keys-00002-00003".to_owned(), 2 * era, 4 * era - 1)]
    );
    assert!(
        !out.join(&first[1].name).exists(),
        "the index it grew from is removed"
    );
    let verified =
        || verify(&four, Some(&out), None, None, NonZeroUsize::MIN, None).expect("verify");
    assert!(matches!(verified(), Exit::Success));
    update_periods(&out, 1, |(_, _, keys, _)| {
        for index in keys.values_mut() {
            index.last_block = 2 * era - 1;
        }
    })
    .expect("listing");
    assert!(
        matches!(verified(), Exit::Failure),
        "an index of two eras listed for one"
    );

    let pruned = directory.path().join("pruned");
    let gone = read_corpus(&four).expect("manifest").files[0].name.clone();
    fs::remove_file(four.join(gone)).expect("remove");
    keys(&four, &pruned, 2, 0, NonZeroUsize::MIN).expect("keys");
    assert_eq!(
        spans(&Periods::read(&pruned).expect("periods").keys),
        [("mainnet-keys-00002-00003".to_owned(), 2 * era, 4 * era - 1)],
        "a run with an era file that is gone gets no index"
    );
}

/// A key file that others can read is refused; a signature names the
/// key's address, and signing keeps the other signers' signatures of the
/// same bytes but not stale ones.
#[test]
fn a_signature_names_its_key_and_a_shared_key_file_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("publisher.key");
    fs::write(&key, format!("0x{}\n", "07".repeat(32))).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).expect("chmod");
    let manifest = directory.path().join("manifest.json");
    fs::write(&manifest, b"{}").expect("manifest");
    assert!(sign(&key, std::slice::from_ref(&manifest)).is_err());
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("chmod");
    let (other, their_line) = leani_archive::sign_manifest(b"{}", &[9; 32]).expect("sign");
    let (_, stale) = leani_archive::sign_manifest(b"[]", &[5; 32]).expect("sign");
    let path = directory.path().join("manifest.json.sig");
    fs::write(&path, format!("{their_line}\n{stale}\n")).expect("sig");
    sign(&key, std::slice::from_ref(&manifest)).expect("sign");
    let signatures = fs::read_to_string(&path).expect("sig");
    let (expected, _) = leani_archive::sign_manifest(b"{}", &[7; 32]).expect("sign");
    let mut signers = leani_archive::manifest_signers(b"{}", &signatures);
    signers.sort();
    let mut both = vec![expected, other];
    both.sort();
    assert_eq!(signers, both);
    assert_eq!(signatures.lines().count(), 2, "the stale line is dropped");
}

/// `leani archive serve --no-live` runs Mainnet's defaults as an
/// archive-only node: no chain followed, no processors, JSON-RPC where
/// wallets look.
#[test]
fn archive_serve_configures_an_archive_only_node() {
    let cli = <crate::cli::Cli as clap::Parser>::try_parse_from([
        "leani",
        "archive",
        "serve",
        "--no-live",
        "--max-response-bytes",
        "64MiB",
        "--remote",
        "https://data.example.org/archive/",
        "--signer",
        "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
        "--erae-endpoint",
        "https://data.example.org/erae/",
    ])
    .expect("flags");
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(serve),
    } = cli.command
    else {
        panic!("not archive serve: {:?}", cli.command);
    };
    let config = archive_node_config(&serve, None).expect("config");
    let archive = config.archive.clone().expect("archive");
    let remote = archive.remote.expect("remote");
    assert_eq!(remote.url.as_str(), "https://data.example.org/archive/");
    assert_eq!(
        remote.signers,
        ["0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb"]
    );
    assert_eq!(
        archive.local.as_ref().map(|local| local.max_disk.bytes()),
        Some(20 << 30)
    );
    assert_eq!(archive.index, None);
    assert_eq!(
        remote.index,
        Some(true),
        "the node keeps the server's index bundles"
    );
    assert_eq!(config.rpc.max_response_bytes.bytes(), 64 << 20);
    assert_eq!(config.data_dir, Path::new("./data"));
    assert_eq!(config.rpc.http_bind.to_string(), "127.0.0.1:8545");
    assert_eq!(config.rpc.ws_bind.to_string(), "127.0.0.1:18546");
    assert_eq!(config.api.bind.to_string(), "127.0.0.1:18080");
    assert_eq!(
        config.sources.live.kind.primary(),
        crate::config::LiveSourceKind::Disabled
    );
    assert!(matches!(
        config.finality.kind,
        crate::config::FinalitySourceKind::Disabled
    ));
    assert!(
        config.rpc.proof_endpoints.is_empty(),
        "no endpoint learns what a history node reads"
    );
    assert!(config.processors.is_empty());
    let history: Vec<_> = config
        .sources
        .history
        .iter()
        .map(|source| {
            (
                source.id.as_str(),
                source.endpoint.as_ref().map(Url::as_str),
            )
        })
        .collect();
    assert_eq!(
        history,
        [
            ("archive-erae", Some("https://data.example.org/erae/")),
            ("erae", None),
            ("xatu", None)
        ],
        "blocks come from the named mirror first, then from the public one and Xatu"
    );
    config.validate().expect("valid");
}

/// `leani archive serve` reads blocks from the `erae/` folder of its
/// archive first, and from the chain's public mirror where that folder
/// holds no era.
#[test]
fn archive_serve_reads_blocks_from_its_archives_erae_first() {
    let cli = <crate::cli::Cli as clap::Parser>::try_parse_from([
        "leani",
        "archive",
        "serve",
        "--no-live",
        "--network",
        "sepolia",
        "--signer",
        "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
    ])
    .expect("flags");
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(serve),
    } = cli.command
    else {
        panic!("not archive serve: {:?}", cli.command);
    };
    let config = archive_node_config(&serve, None).expect("config");
    let history: Vec<_> = config
        .sources
        .history
        .iter()
        .map(|source| {
            (
                source.id.as_str(),
                source.endpoint.as_ref().map(Url::as_str),
            )
        })
        .collect();
    assert_eq!(
        history,
        [
            (
                "archive-erae",
                Some("https://archive.leani.dev/v2/ethereum-sepolia/erae/")
            ),
            ("erae", None)
        ]
    );
    assert!(matches!(
        config.rpc.historical_mode,
        crate::config::HistoricalMode::OnDemand
    ));
    config.validate().expect("valid");
}

/// `archive serve` answers 32 history requests (blocks, receipts, logs,
/// a call's header) at once, each with the memory a node's default gives
/// one.
#[test]
fn archive_serve_answers_history_requests_side_by_side() {
    let cli = <crate::cli::Cli as clap::Parser>::try_parse_from([
        "leani",
        "archive",
        "serve",
        "--no-live",
        "--network",
        "sepolia",
        "--signer",
        "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
    ])
    .expect("flags");
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(serve),
    } = cli.command
    else {
        panic!("not archive serve: {:?}", cli.command);
    };
    let defaults = Config::ethereum_mainnet_defaults()
        .expect("defaults")
        .budgets;

    let config = archive_node_config(&serve, None).expect("config");

    assert_eq!(config.budgets.source_concurrency, 32);
    assert_eq!(
        config.budgets.memory_bytes / 32,
        defaults.memory_bytes / u64::try_from(defaults.source_concurrency).expect("slots")
    );
    config.validate().expect("valid");
}

/// `--ws-port` and `--api-port` move the websocket and leani's own API,
/// so a second archive node runs beside another on one machine.
#[test]
fn archive_serve_takes_its_ports() {
    let cli = <crate::cli::Cli as clap::Parser>::try_parse_from([
        "leani",
        "archive",
        "serve",
        "--no-live",
        "--remote",
        "https://data.example.org/archive/",
        "--signer",
        "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
        "--port",
        "18555",
        "--ws-port",
        "18556",
        "--api-port",
        "18090",
    ])
    .expect("flags");
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(serve),
    } = cli.command
    else {
        panic!("not archive serve: {:?}", cli.command);
    };
    let config = archive_node_config(&serve, None).expect("config");
    assert_eq!(config.rpc.http_bind.to_string(), "127.0.0.1:18555");
    assert_eq!(config.rpc.ws_bind.to_string(), "127.0.0.1:18556");
    assert_eq!(config.api.bind.to_string(), "127.0.0.1:18090");
    config.validate().expect("valid");
}

/// Without `--remote`, `leani archive serve` reads the chain's archive
/// on archive.leani.dev and trusts the releases its publisher signed;
/// `--signer` names the signers to trust instead, and another archive
/// has no signer until one is named. Blocks come from Mainnet's eraE
/// mirror unless `--erae-endpoint` names another.
#[test]
fn archive_serve_trusts_only_its_default_archives_publisher() {
    let parse = |flags: &[&str]| {
        <crate::cli::Cli as clap::Parser>::try_parse_from(
            ["leani", "archive", "serve"].iter().chain(flags),
        )
    };
    assert!(
        parse(&["--remote", "https://data.example.org/archive/"]).is_err(),
        "no signer"
    );
    let remote = |flags: &[&str]| {
        let Ok(crate::cli::Cli {
            command:
                crate::cli::Command::Archive {
                    command: ArchiveCommand::Serve(serve),
                },
            ..
        }) = parse(flags)
        else {
            panic!("not archive serve: {flags:?}");
        };
        let config = archive_node_config(&serve, None).expect("config");
        let remote = config
            .archive
            .clone()
            .and_then(|archive| archive.remote)
            .expect("remote");
        config.validate().expect("valid");
        (remote.url.to_string(), remote.signers)
    };
    assert_eq!(
        remote(&["--no-live"]),
        (
            "https://archive.leani.dev/v2/ethereum-mainnet/".to_owned(),
            vec!["0xD8170Fe83DA7B3a1b93e2D2A551160B70bC06576".to_owned()]
        ),
        "the chain's archive on archive.leani.dev and its publisher"
    );
    assert_eq!(
        remote(&[
            "--no-live",
            "--network",
            "sepolia",
            "--signer",
            "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
        ]),
        (
            "https://archive.leani.dev/v2/ethereum-sepolia/".to_owned(),
            vec!["0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb".to_owned()]
        ),
        "the named signer alone"
    );
    let cli = parse(&[
        "--remote",
        "https://data.example.org/archive/",
        "--signer",
        "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
    ])
    .expect("flags");
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(serve),
    } = cli.command
    else {
        panic!("not archive serve: {:?}", cli.command);
    };
    let erae = |config: &Config| {
        config
            .sources
            .history
            .iter()
            .find(|source| source.id == "erae")
            .and_then(|source| source.endpoint.clone())
    };
    let config = archive_node_config(&serve, None).expect("config");
    let mainnet = Config::ethereum_mainnet_defaults().expect("defaults");
    assert_eq!(erae(&config), erae(&mainnet), "Mainnet's mirror");
}

/// The server's index bundles download side by side, so a node's first start
/// does not wait for a round trip per bundle.
#[tokio::test]
async fn index_bundles_download_side_by_side() {
    const LISTED: usize = 4;

    let directory = tempfile::tempdir().expect("tempdir");
    let valid = directory.path().join("valid.bundle");
    leani_archive::write_bundle(&[], &valid).expect("bundle");
    let bytes = fs::read(&valid).expect("bytes");
    // Answers no request before all of them are in.
    let all = Arc::new(tokio::sync::Barrier::new(LISTED));
    let router = axum::Router::new().route(
        "/archive/{name}",
        axum::routing::get({
            let bytes = bytes.clone();
            move || async move {
                all.wait().await;
                bytes
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let remote = Url::parse(&format!("http://{address}/archive/")).expect("url");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let listed: Vec<_> = (0..LISTED)
        .map(|n| leani_retro_bal::ManifestBundle {
            name: format!("mainnet-index-{n:05}-aaaa.bundle"),
            bytes: bytes.len() as u64,
            hash: B256::from(*blake3::hash(&bytes).as_bytes()),
            first_block: n as u64 * BUNDLE_BLOCKS,
            last_block: (n as u64 + 1) * BUNDLE_BLOCKS - 1,
        })
        .collect();
    let held = directory.path().join("index");

    let kept = tokio::time::timeout(
        Duration::from_secs(10),
        server_bundles(&remote, &held, &listed),
    )
    .await
    .expect("every bundle is asked for before the first is answered");

    assert_eq!(kept, Some(held.clone()));
    for bundle in &listed {
        assert_eq!(fs::read(held.join(&bundle.name)).expect("kept"), bytes);
    }
    server.abort();
}

/// A bundle listed for two ranges downloads once: two downloads side by side
/// would write the same file.
#[tokio::test]
async fn an_index_bundle_listed_twice_downloads_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let directory = tempfile::tempdir().expect("tempdir");
    let valid = directory.path().join("valid.bundle");
    leani_archive::write_bundle(&[], &valid).expect("bundle");
    let bytes = fs::read(&valid).expect("bytes");
    let requests = Arc::new(AtomicUsize::new(0));
    let router = axum::Router::new().route(
        "/archive/{name}",
        axum::routing::get({
            let (bytes, requests) = (bytes.clone(), requests.clone());
            move || async move {
                requests.fetch_add(1, Ordering::SeqCst);
                bytes
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let remote = Url::parse(&format!("http://{address}/archive/")).expect("url");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let listed = [0, 1].map(|n| leani_retro_bal::ManifestBundle {
        name: "mainnet-index-aaaa.bundle".to_owned(),
        bytes: bytes.len() as u64,
        hash: B256::from(*blake3::hash(&bytes).as_bytes()),
        first_block: n * BUNDLE_BLOCKS,
        last_block: (n + 1) * BUNDLE_BLOCKS - 1,
    });
    let held = directory.path().join("index");

    let kept = server_bundles(&remote, &held, &listed).await;

    assert_eq!(kept, Some(held.clone()));
    assert_eq!(fs::read(held.join(&listed[0].name)).expect("kept"), bytes);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    server.abort();
}

/// Each bundle the manifest lists is downloaded once per listing and kept
/// only when it is the listed one; one the manifest no longer lists is
/// removed.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn archive_serve_keeps_the_servers_index_bundle() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::http::StatusCode;

    let directory = tempfile::tempdir().expect("tempdir");
    let valid = directory.path().join("valid.bundle");
    leani_archive::write_bundle(&[], &valid).expect("bundle");
    let published = Arc::new(Mutex::new((StatusCode::NOT_FOUND, Vec::new())));
    let requests = Arc::new(AtomicUsize::new(0));
    let router = axum::Router::new().route(
        "/archive/{name}",
        axum::routing::get({
            let published = published.clone();
            let requests = requests.clone();
            move || {
                requests.fetch_add(1, Ordering::SeqCst);
                let answer = published
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                async move { answer }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let remote = Url::parse(&format!(
        "http://{}/archive/",
        listener.local_addr().expect("address")
    ))
    .expect("url");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let held = directory.path().join("data/archive/index");
    let kept = held.join("mainnet-index-00000-aaaa.bundle");
    let named = |name: &str, bytes: &[u8]| leani_retro_bal::ManifestBundle {
        name: name.to_owned(),
        bytes: bytes.len() as u64,
        hash: B256::from(*blake3::hash(bytes).as_bytes()),
        first_block: 0,
        last_block: BUNDLE_BLOCKS - 1,
    };
    let listing = |bytes: &[u8]| named("mainnet-index-00000-aaaa.bundle", bytes);
    let serve_all = |status, bytes: &[u8], listed: Vec<leani_retro_bal::ManifestBundle>| {
        *published.lock().unwrap_or_else(PoisonError::into_inner) = (status, bytes.to_vec());
        let (remote, held) = (remote.clone(), held.clone());
        async move {
            let kept = server_bundles(&remote, &held, &listed).await;
            prune_bundles(&held, &listed);
            kept
        }
    };
    let serve = |status, bytes: &[u8], listed: Option<leani_retro_bal::ManifestBundle>| {
        serve_all(status, bytes, listed.into_iter().collect())
    };

    let bytes = fs::read(&valid).expect("bytes");
    assert_eq!(
        serve(StatusCode::OK, &bytes, None).await,
        None,
        "a bundle the manifest does not list is not fetched"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        serve(StatusCode::NOT_FOUND, b"", Some(listing(&bytes))).await,
        None,
        "none published"
    );
    assert_eq!(
        serve(StatusCode::FORBIDDEN, b"", Some(listing(&bytes))).await,
        None,
        "a refusal, as object stores answer for a missing file, leaves it out"
    );
    assert_eq!(
        serve(StatusCode::OK, b"no bundle", Some(listing(&bytes))).await,
        None,
        "one that is not the listed bundle is dropped"
    );
    assert!(!kept.exists());
    assert_eq!(
        serve(StatusCode::OK, &bytes, Some(listing(&bytes))).await,
        Some(held.clone())
    );
    assert_eq!(fs::read(&kept).expect("kept"), bytes);
    assert_eq!(
        serve(StatusCode::NOT_FOUND, b"", Some(listing(&bytes))).await,
        Some(held.clone()),
        "taken from disk while the manifest lists it"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    let newer = directory.path().join("newer.bundle");
    let file: Arc<dyn RangeRead> = Arc::new(fs::File::open(&valid).expect("open"));
    leani_archive::write_bundle(
        &[(
            "mainnet-00000-aaaaaaaa.erarb".to_owned(),
            file,
            vec![(0, 4)],
        )],
        &newer,
    )
    .expect("bundle");
    let newer = fs::read(&newer).expect("bytes");
    assert_eq!(
        serve(StatusCode::OK, &newer, Some(listing(&newer))).await,
        Some(held.clone())
    );
    assert_eq!(
        fs::read(&kept).expect("kept"),
        newer,
        "a bundle listed anew is fetched again"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 5);
    let next = named("mainnet-index-00001-bbbb.bundle", &newer);
    assert_eq!(
        serve_all(StatusCode::OK, &newer, vec![listing(&newer), next.clone()]).await,
        Some(held.clone())
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        6,
        "of two listed, only the one not held is fetched"
    );
    assert_eq!(
        serve_all(StatusCode::NOT_FOUND, b"", vec![next]).await,
        Some(held.clone())
    );
    assert!(!kept.exists(), "one listed no more is removed");
    assert!(held.join("mainnet-index-00001-bbbb.bundle").exists());
    // An operator's directory: only index bundles go.
    let theirs = [
        "manifest.json",
        "mainnet-00000-aaaa.erarb",
        "mainnet-addresses-00001-bbbb.index",
        "notes.txt",
    ];
    for name in theirs {
        fs::write(held.join(name), b"theirs").expect("file");
    }
    fs::write(held.join("mainnet-index-cccc.bundle"), b"older").expect("bundle");
    assert_eq!(
        serve_all(
            StatusCode::NOT_FOUND,
            b"",
            vec![named("mainnet-index-00001-bbbb.bundle", &newer)]
        )
        .await,
        Some(held.clone())
    );
    for name in theirs {
        assert!(held.join(name).exists(), "{name} stays");
    }
    assert!(
        !held.join("mainnet-index-cccc.bundle").exists(),
        "an index bundle listed no more goes"
    );
    let cli = <crate::cli::Cli as clap::Parser>::try_parse_from([
        "leani",
        "archive",
        "serve",
        "--remote",
        remote.as_str(),
        "--signer",
        "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
        "--data-dir",
        directory.path().join("data").to_str().expect("path"),
        "--no-index",
    ])
    .expect("flags");
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(no_index),
    } = cli.command
    else {
        panic!("not archive serve");
    };
    let config = archive_node_config(&no_index, None).expect("config");
    assert_eq!(
        crate::process::archive_local(&config)
            .expect("local")
            .managed_index,
        None,
        "--no-index keeps no bundle, so the node asks for none"
    );
    server.abort();
}

/// A node that runs processors keeps the server's index bundles only when
/// its configuration asks for them; one that runs none keeps them unless it
/// declines.
#[test]
fn a_node_with_processors_keeps_index_bundles_only_when_asked() {
    let directory = tempfile::tempdir().expect("tempdir");
    let chain = leani_chain::ChainRegistry::standard()
        .get("mainnet")
        .expect("mainnet");
    let mut config = crate::config::Config::chain_defaults(&chain).expect("defaults");
    config.data_dir = directory.path().to_owned();
    let full: crate::config::Config =
        toml::from_str(include_str!("../../../../../config/modes/full.toml")).expect("full");
    assert!(!full.processors.is_empty());
    let mut remote = serde_json::json!({
        "url": "https://data.example.org/archive/",
        "signers": ["0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb"],
    });
    for (index, alone, with_processors) in [
        (None, true, false),
        (Some(true), true, true),
        (Some(false), false, false),
    ] {
        if let Some(index) = index {
            remote["index"] = index.into();
        }
        config.archive =
            Some(serde_json::from_value(serde_json::json!({"remote": remote})).expect("archive"));
        for (processors, keeps) in [
            (Vec::new(), alone),
            (full.processors.clone(), with_processors),
        ] {
            config.processors = processors;
            let kept = crate::process::archive_local(&config)
                .expect("local")
                .managed_index;
            assert_eq!(
                kept.is_some(),
                keeps,
                "{index:?} with {} processors",
                config.processors.len()
            );
        }
    }
}

/// `leani archive serve` refuses a configuration it cannot run, and a
/// data directory another node holds, before it asks the server for
/// anything or writes a file there.
#[tokio::test]
async fn a_serve_it_cannot_run_reads_and_writes_nothing() {
    let directory = tempfile::tempdir().expect("tempdir");
    let data = directory.path().join("data");
    let serve = |remote: &str| {
        let cli = <crate::cli::Cli as clap::Parser>::try_parse_from([
            "leani",
            "archive",
            "serve",
            "--remote",
            remote,
            "--signer",
            "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
            "--data-dir",
            data.to_str().expect("path"),
            "--no-live",
        ])
        .expect("flags");
        let crate::cli::Command::Archive { command } = cli.command else {
            panic!("not archive serve");
        };
        command
    };
    let registry = crate::ProcessorRegistry::standard();
    let config = directory.path().join("leani.toml");
    let refused = super::run(serve("http://archive.example/v1/"), &registry, &config)
        .await
        .expect_err("plain HTTP to another host");
    assert!(
        format!("{refused:#}").contains("archive.remote.url"),
        "{refused:#}"
    );
    assert!(!data.join("archive").exists(), "nothing written");
    let held = crate::local_state::lock_runtime_directory(&data).expect("lock");
    let unreachable = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
    let remote = format!("http://{}/v1/", unreachable.local_addr().expect("address"));
    drop(unreachable);
    let refused = super::run(serve(&remote), &registry, &config)
        .await
        .expect_err("a data directory in use");
    assert!(
        format!("{refused:#}").contains("already in use"),
        "{refused:#}"
    );
    assert!(!data.join("archive").exists(), "nothing written");
    drop(held);
}

/// `leani archive serve --network` runs the defaults of that chain with
/// its public eraE mirror, or `--erae-endpoint`'s; a chain without a
/// public mirror needs one named.
#[test]
fn archive_serve_runs_the_chain_it_names() {
    let serve = |flags: &[&str]| {
        let cli = <crate::cli::Cli as clap::Parser>::try_parse_from(
            [
                "leani",
                "archive",
                "serve",
                "--remote",
                "https://data.example.org/archive/",
                "--signer",
                "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
            ]
            .iter()
            .chain(flags),
        )
        .expect("flags");
        let crate::cli::Command::Archive {
            command: ArchiveCommand::Serve(serve),
        } = cli.command
        else {
            panic!("not archive serve");
        };
        serve
    };
    let erae = |config: &Config, id: &str| {
        config
            .sources
            .history
            .iter()
            .find(|source| source.id == id)
            .map(|source| source.endpoint.clone())
    };
    let sepolia = archive_node_config(&serve(&["--network", "sepolia"]), None).expect("config");
    assert_eq!(sepolia.chain.chain_id, 11_155_111);
    assert_eq!(erae(&sepolia, "erae"), Some(None), "its public mirror");
    assert!(
        matches!(
            sepolia.rpc.historical_mode,
            crate::config::HistoricalMode::OnDemand
        ),
        "JSON-RPC serves the mirror's blocks"
    );
    let mirror = "https://erae.example.org/hoodi/";
    let hoodi = archive_node_config(
        &serve(&["--network", "hoodi", "--erae-endpoint", mirror]),
        None,
    )
    .expect("config");
    assert_eq!(hoodi.chain.chain_id, 560_048);
    assert_eq!(
        erae(&hoodi, "archive-erae"),
        Some(Some(Url::parse(mirror).expect("url")))
    );
    let chain = leani_chain::ChainRegistry::standard()
        .get("ethereum-hoodi")
        .expect("hoodi");
    assert!(
        super::super::erae_config_for(&chain, None).is_err(),
        "no public mirror"
    );
    assert_eq!(
        erae(&hoodi, "erae"),
        None,
        "no public mirror to fall back on"
    );
    let unmirrored = archive_node_config(&serve(&["--network", "hoodi"]), None).expect("config");
    assert_eq!(
        erae(&unmirrored, "archive-erae"),
        Some(Some(
            Url::parse("https://data.example.org/archive/erae/").expect("url")
        )),
        "the archive's own mirror"
    );
}

/// `leani archive serve` of another archive with `flags`, as the command
/// line parses it.
fn serve(flags: &[&str]) -> Result<Box<crate::cli::ServeArchive>, clap::Error> {
    let cli = <crate::cli::Cli as clap::Parser>::try_parse_from(
        [
            "leani",
            "archive",
            "serve",
            "--remote",
            "https://data.example.org/archive/",
            "--signer",
            "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb",
        ]
        .iter()
        .chain(flags),
    )?;
    let crate::cli::Command::Archive {
        command: ArchiveCommand::Serve(serve),
    } = cli.command
    else {
        panic!("not archive serve: {:?}", cli.command);
    };
    Ok(serve)
}

/// An extension wallet calls from its extension's origin and a page from
/// its site's, whether or not the node follows the chain.
#[test]
fn archive_serve_allows_the_origins_it_is_given() {
    let wallet = "chrome-extension://nkbihfbeogaeaoehlefnkodbefgpgknn";
    let called = archive_node_config(
        &serve(&[
            "--no-live",
            "--allow-origin",
            wallet,
            "--allow-origin",
            "https://App.Example/",
        ])
        .expect("flags"),
        None,
    )
    .expect("config");
    assert_eq!(called.rpc.allowed_origins, [wallet, "https://app.example"]);
    called.validate().expect("valid");
    assert!(
        serve(&["--allow-origin", "app.example"]).is_err(),
        "an origin names its scheme"
    );
}

/// The command line is checked once before the checkpoint is known.
#[test]
fn archive_serve_takes_a_head_state_with_the_chain_it_follows() {
    let holding = serve(&["--head-state", "/srv/state"]).expect("flags");
    archive_node_config(&holding, None)
        .expect("config")
        .validate()
        .expect("valid before the checkpoint");
    let checkpoint = StarterFinalityConfig {
        checkpoint: format!("0x{}", "11".repeat(32)),
        checkpoint_slot: 13_000_000,
        endpoints: vec![Url::parse("https://beacon.example/").expect("url")],
        kind: None,
    };
    let live = archive_node_config(&holding, Some(checkpoint))
        .expect("config")
        .validate()
        .expect("valid");
    assert_eq!(live.get().head_state(), Some(Path::new("/srv/state")));
    assert!(serve(&["--no-live", "--head-state", "/srv/state"]).is_err());
}

/// `leani archive serve` follows the chain by default, with state past
/// the archive's last block from execution peers first and only from the
/// endpoints it names; `--no-live` follows none, and refuses what only
/// following needs.
#[test]
fn archive_serve_follows_the_chain_unless_told_not_to() {
    let urls = |urls: &[Url]| urls.iter().map(Url::to_string).collect::<Vec<_>>();

    let checkpoint = || StarterFinalityConfig {
        checkpoint: format!("0x{}", "11".repeat(32)),
        checkpoint_slot: 13_000_000,
        endpoints: vec![Url::parse("https://beacon.example/").expect("url")],
        kind: None,
    };
    let following = serve(&[]).expect("flags");
    assert!(!following.no_live);
    let live = archive_node_config(&following, Some(checkpoint())).expect("config");
    assert_eq!(
        live.sources.live.kind.primary(),
        crate::config::LiveSourceKind::P2p
    );
    assert!(matches!(
        live.finality.kind,
        crate::config::FinalitySourceKind::ConsensusP2p
    ));
    assert!(
        !live.finality.endpoints.is_empty(),
        "its Beacon API endpoints back consensus P2P"
    );
    assert_eq!(live.finality.checkpoint, checkpoint().checkpoint);
    assert!(
        live.processors.is_empty(),
        "the node follows the chain for JSON-RPC alone"
    );
    assert!(live.confirmation.is_some());
    assert!(live.archive.is_some());
    assert!(live.state_from_peers(), "execution peers are asked first");
    assert!(
        live.rpc.proof_endpoints.is_empty(),
        "no endpoint learns what the node reads unless it is named"
    );
    assert!(live.rpc.transaction_relays.is_empty(), "sending is opt-in");
    live.validate().expect("valid");

    let own = archive_node_config(
        &serve(&[
            "--proof-endpoint",
            "http://127.0.0.1:8547/",
            "--relay",
            "https://relay.example/",
        ])
        .expect("flags"),
        Some(checkpoint()),
    )
    .expect("config");
    assert_eq!(urls(&own.rpc.proof_endpoints), ["http://127.0.0.1:8547/"]);
    assert_eq!(
        urls(&own.rpc.transaction_relays),
        ["https://relay.example/"]
    );
    assert!(serve(&["--no-live"]).expect("flags").no_live);
    assert!(
        serve(&["--no-live", "--relay", "https://relay.example/"]).is_err(),
        "a node that follows no chain sends nothing"
    );
    assert!(
        serve(&["--no-live", "--proof-endpoint", "http://127.0.0.1:8547/"]).is_err(),
        "nor proves state past the archive"
    );
    assert!(
        serve(&["--no-live", "--yes"]).is_err(),
        "nor takes a checkpoint"
    );
}

#[test]
fn a_progress_line_shows_the_share_downloaded() {
    let seconds = Duration::from_secs;
    assert_eq!(
        progress_line(94_500_000, 189_000_000, seconds(8)),
        "███████████████░░░░░░░░░░░░░░░  50%  95 of 189 MB  12 MB/s"
    );
    assert_eq!(
        progress_line(200_000_000, 189_000_000, seconds(10)),
        "██████████████████████████████ 100%  189 of 189 MB  20 MB/s",
        "more than the server announced fills the bar once"
    );
    assert_eq!(
        progress_line(0, 0, seconds(1)),
        "░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░   0%  0 of 0 MB  0 MB/s",
        "nothing to download"
    );
}

#[test]
fn sign_and_release_wait_for_the_lock_of_a_running_generate() {
    let directory = tempfile::tempdir().expect("tempdir");
    let key = directory.path().join("key");
    fs::write(&key, format!("{}\n", "11".repeat(32))).expect("key");
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
    let file = directory.path().join(leani_archive::RELEASE);
    fs::write(&file, b"{}").expect("release");
    let held = fs::File::create(directory.path().join(GENERATE_LOCK)).expect("lock");
    held.try_lock().expect("hold the lock");

    let signed = sign(&key, std::slice::from_ref(&file));
    let released = release(directory.path(), None, None, None);
    for refused in [signed.map(|_| ()), released.map(|_| ())] {
        let message = format!("{:#}", refused.expect_err("refused while locked"));
        assert!(
            message.contains("another archive generate runs in"),
            "{message}"
        );
    }
    let signature = format!(
        "{}{}",
        leani_archive::RELEASE,
        leani_archive::SIGNATURE_SUFFIX
    );
    assert!(!directory.path().join(signature).exists());
}
