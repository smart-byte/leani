use std::{collections::BTreeSet, path::PathBuf};

use alloy_eip7928::{
    AccountChanges, BalanceChange, BlockAccessIndex, CodeChange, NonceChange, SlotChanges,
    StorageChange,
};
use leani_primitives::{BlockHash, StateDiff};
use leani_retro_bal::{CorpusWriter, EraFile, RangeRead, RecordCache, RetroBlock};
use std::sync::Arc;

use super::*;
use crate::packs::tests::packs_of;

pub(crate) const EOA: Address = Address::repeat_byte(0xaa);
pub(crate) const CONTRACT: Address = Address::repeat_byte(0xcc);
const CODE: [u8; 2] = [0x60, 0x01];
/// Touched into existence with nothing in it at block 7's first
/// transaction, and deleted by block 16's.
pub(crate) const EMPTY: Address = Address::repeat_byte(0xee);
const LAST: u64 = 30;

#[test]
fn archive_read_errors_separate_the_file_name_from_the_public_message() {
    let path = Path::new("operator-only-directory").join("mainnet-00001.erarb");
    let io = |source| {
        ArchiveError::Corpus(CorpusError::Io {
            path: path.clone(),
            source,
        })
    };
    for (error, message) in [
        (
            io(std::io::ErrorKind::NotFound.into()),
            "a required archive file was not found",
        ),
        (
            io(std::io::Error::other("operator-only-diagnostic")),
            "an archive file could not be read",
        ),
        (
            ArchiveError::Corpus(CorpusError::Invalid {
                path: path.clone(),
                reason: "operator-only-diagnostic".into(),
            }),
            "an archive file is invalid",
        ),
    ] {
        assert_eq!(error.file_name(), path.file_name());
        assert_eq!(error.client_message(), message);
    }
    let limit = ArchiveError::Corpus(CorpusError::TooLarge {
        number: 1,
        bytes: 42,
        limit: 32,
    });
    assert_eq!(limit.file_name(), None);
    assert_eq!(
        limit.client_message(),
        "the corpus era from block 1 needs 42 decoded bytes, past the 32 a read may hold"
    );
}

#[test]
fn a_cold_era_opens_once_and_a_waiter_can_time_out_independently() {
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::{Duration, Instant},
    };

    let temp = tempfile::tempdir().expect("tempdir");
    let path = corpus_to(temp.path(), LAST).to_owned();
    let manifest = leani_retro_bal::Manifest::read(&path)
        .expect("manifest")
        .expect("present");
    let name = manifest.files[0].name.clone();
    let opens = Arc::new(AtomicUsize::new(0));
    let seen = opens.clone();
    let (signal, opening) = mpsc::channel();
    let (finish, release) = mpsc::channel();
    let release = Mutex::new(release);
    let corpus = Corpus::with_manifest(
        manifest,
        path.clone(),
        Box::new(move |file| {
            if file == name && seen.fetch_add(1, Ordering::Relaxed) == 0 {
                signal.send(()).expect("signal open");
                release
                    .lock()
                    .expect("release")
                    .recv_timeout(Duration::from_secs(5))
                    .expect("released");
            }
            Ok(Arc::new(std::fs::File::open(path.join(file))?) as Arc<dyn RangeRead>)
        }),
    )
    .expect("corpus");

    std::thread::scope(|scope| {
        let leader = scope.spawn(|| corpus.file(0));
        opening
            .recv_timeout(Duration::from_secs(5))
            .expect("open began");
        let stopped = Stop::at(Some(Instant::now() + Duration::from_millis(50)));
        let waited = stopped.enter(|| corpus.file(0));
        let memory = crate::without_waiting(|| corpus.file(0));
        let follower = scope.spawn(|| corpus.file(0));
        finish.send(()).expect("finish opening");
        let first = leader.join().expect("leader").expect("file");
        let second = follower.join().expect("follower").expect("file");
        assert_eq!(opens.load(Ordering::Relaxed), 1);
        assert!(matches!(waited, Err(ArchiveError::Deadline)));
        assert!(memory.is_err());
        assert!(Arc::ptr_eq(&first, &second));
        assert!(crate::without_waiting(|| corpus.file(0)).is_ok());
    });
}

pub(crate) fn hash(number: u64) -> BlockHash {
    BlockHash::new(B256::from(U256::from(number + 1)).0)
}

pub(crate) fn balance(index: u64, value: u64) -> BalanceChange {
    BalanceChange::new(BlockAccessIndex(index), U256::from(value))
}

fn slot(index: u64, value: u64) -> SlotChanges {
    SlotChanges::new(
        U256::from(1),
        vec![StorageChange::new(
            BlockAccessIndex(index),
            U256::from(value),
        )],
    )
}

/// The EOA starts with 100, pays 10 in block 5 and 40 in block 12, and gets
/// 10 back after block 20's transactions. The contract is deployed in block
/// 3 with slot 1 at 7, set to 9 in block 14, and destroyed in block 22.
fn changes(number: u64) -> Vec<AccountChanges> {
    let mut eoa = AccountChanges::new(EOA);
    let mut contract = AccountChanges::new(CONTRACT);
    match number {
        0 => eoa.balance_changes = vec![balance(0, 100)],
        3 => {
            contract.code_changes = vec![CodeChange::new(
                BlockAccessIndex(1),
                Bytes::from_static(&CODE),
            )];
            contract.nonce_changes = vec![NonceChange::new(BlockAccessIndex(1), 1)];
            contract.storage_changes = vec![slot(1, 7)];
        }
        5 => {
            eoa.balance_changes = vec![balance(1, 90)];
            eoa.nonce_changes = vec![NonceChange::new(BlockAccessIndex(1), 1)];
        }
        12 => {
            eoa.balance_changes = vec![balance(2, 50)];
            eoa.nonce_changes = vec![NonceChange::new(BlockAccessIndex(2), 2)];
        }
        14 => contract.storage_changes = vec![slot(1, 9)],
        20 => eoa.balance_changes = vec![balance(3, 60)],
        22 => {
            contract.code_changes = vec![CodeChange::new(BlockAccessIndex(2), Bytes::new())];
            contract.nonce_changes = vec![NonceChange::new(BlockAccessIndex(2), 0)];
            contract.storage_changes = vec![slot(2, 0)];
        }
        // Past the blocks most tests read: a change every few blocks, two
        // in one block now and then.
        later if later > LAST => {
            if later % 7 == 0 {
                eoa.balance_changes = vec![balance(1, later)];
                eoa.nonce_changes = vec![NonceChange::new(BlockAccessIndex(1), later)];
            }
            if later % 11 == 0 {
                contract.storage_changes = vec![SlotChanges::new(
                    U256::from(1),
                    vec![
                        StorageChange::new(BlockAccessIndex(1), U256::from(later)),
                        StorageChange::new(BlockAccessIndex(2), U256::from(later + 1)),
                    ],
                )];
            }
            if later % 13 == 0 {
                contract.code_changes = vec![CodeChange::new(
                    BlockAccessIndex(1),
                    Bytes::from(later.to_be_bytes().to_vec()),
                )];
            }
        }
        _ => {}
    }
    [eoa, contract]
        .into_iter()
        .filter(|account| {
            !account.balance_changes.is_empty()
                || !account.nonce_changes.is_empty()
                || !account.code_changes.is_empty()
                || !account.storage_changes.is_empty()
        })
        .collect()
}

/// Block `number` with the [`changes`] of its accounts.
fn block(number: u64) -> RetroBlock {
    RetroBlock {
        number,
        hash: hash(number),
        parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
        timestamp: 1_000 + number,
        state_root: BlockHash::ZERO,
        diffs: changes(number)
            .into_iter()
            .map(|account| StateDiff::retro_account(account, &[]))
            .chain(matches!(number, 7 | 16).then(|| {
                StateDiff::retro_account_existing(
                    AccountChanges::new(EMPTY),
                    &[],
                    &[leani_primitives::EmptyAccountChange {
                        block_access_index: 1,
                        exists: number == 7,
                    }],
                )
            }))
            .collect(),
    }
}

/// The corpus in `directory` of [`block`]s 0 to `last`.
pub(crate) fn corpus_to(directory: &Path, last: u64) -> &Path {
    corpus_otherwise(directory, last, None)
}

/// [`corpus_to`], where block `otherwise` leaves the EOA another balance.
fn corpus_otherwise(directory: &Path, last: u64, otherwise: Option<u64>) -> &Path {
    let mut writer = CorpusWriter::open(
        directory,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    for number in 0..=last {
        let mut block = block(number);
        if otherwise == Some(number) {
            let mut eoa = AccountChanges::new(EOA);
            eoa.balance_changes = vec![balance(5, number + 1)];
            let address = leani_primitives::Address::new(EOA.into_array());
            block.diffs.retain(|diff| diff.address != address);
            block.diffs.insert(0, StateDiff::retro_account(eoa, &[]));
        }
        writer.push(&block).expect("push");
    }
    writer.flush().expect("flush");
    directory
}

/// Write a checked base over the first `eras` files of the corpus in `corpus`
/// to its `periods` directory, which is returned with what it lists.
pub(crate) fn base_over(corpus: &Path, eras: usize) -> (PathBuf, Periods) {
    let manifest = leani_retro_bal::Manifest::read(corpus)
        .expect("manifest")
        .expect("listed");
    let files: Vec<_> = manifest.files[..eras]
        .iter()
        .map(|file| {
            EraFile::open_local(corpus, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let directory = corpus.join("periods");
    std::fs::create_dir_all(&directory).expect("periods");
    let base = leani_retro_bal::compact_eras(
        &files,
        leani_retro_bal::Compaction::Base,
        &directory,
        "mainnet-base",
    )
    .expect("base");
    let last = &manifest.files[eras - 1];
    let periods = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        checked: vec![base.name.clone()],
        files: vec![leani_retro_bal::ManifestFile {
            name: base.name,
            first_block: 0,
            last_block: last.last_block,
            last_hash: last.last_hash,
            bytes: base.bytes,
            root: base.root,
            content_root: Some(base.content_root),
            sidecar: base.sidecar,
            reads: None,
        }],
        address_indexes: Vec::new(),
        keys: Vec::new(),
    };
    std::fs::write(
        directory.join(PERIODS_MANIFEST),
        serde_json::to_vec(&periods).expect("json"),
    )
    .expect("manifest");
    (directory, periods)
}

/// The corpus of blocks 0 to `LAST`.
fn archive(directory: &Path) -> Archive {
    Archive::open(corpus_to(&directory.join("corpus"), LAST)).expect("archive")
}

#[test]
fn a_storage_window_opens_older_files_only_when_the_first_lookup_needs_them() {
    let directory = tempfile::tempdir().expect("tempdir");
    let boundary = leani_retro_bal::BLOCKS_PER_ERA;
    let head = boundary + 32;
    let path = corpus_to(directory.path(), head);
    let remote = || Archive::new(Corpus::open(path).expect("corpus").with_prefetch(8));
    let archive = remote();
    let slot = B256::from(U256::from(1));
    let window = archive
        .storage_window(CONTRACT, slot, head, head)
        .expect("recent write");
    assert_eq!(window.get(head), Some(U256::from(head / 11 * 11 + 1)));
    let earlier_open = |a: &Archive| crate::without_waiting(|| a.corpus().file(0)).is_ok();
    assert!(!earlier_open(&archive), "unneeded earlier file");

    let window = archive
        .storage_window(CONTRACT, slot, boundary, head)
        .expect("write from the previous era");
    assert_eq!(
        window.get(boundary),
        Some(U256::from(boundary / 11 * 11 + 1))
    );
    assert!(earlier_open(&archive));

    let point = remote();
    let direct = point
        .storage(CONTRACT, slot, At::block(head))
        .expect("point");
    assert_eq!(direct.value, U256::from(head / 11 * 11 + 1));
    assert!(
        earlier_open(&point),
        "interactive reads still overlap filters"
    );
}

#[test]
fn block_windows_match_point_state_through_deployments_deletions_and_rewrites() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = Archive::open(corpus_to(directory.path(), 300)).expect("archive");
    let slot = B256::from(U256::from(1));
    for (first, last) in [(0, 0), (0, 30), (2, 256), (29, 300), (271, u64::MAX)] {
        let account = archive
            .account_window(CONTRACT, first, last)
            .expect("account");
        let eoa = archive.account_window(EOA, first, last).expect("eoa");
        let storage = archive
            .storage_window(CONTRACT, slot, first, last)
            .expect("storage");
        let end = last.min(300);
        assert_eq!(
            (account.first(), account.last(), storage.last()),
            (first, end, end)
        );
        assert_eq!(storage.get(end + 1), None);
        if first > 0 {
            assert_eq!(account.get(first - 1), None);
        }
        for block in (first..=end).rev() {
            let at = At::block(block);
            assert_eq!(
                account.get(block),
                Some(archive.account(CONTRACT, at).expect("contract").value)
            );
            assert_eq!(
                eoa.get(block),
                Some(archive.account(EOA, at).expect("eoa").value)
            );
            assert_eq!(
                storage.get(block),
                Some(archive.storage(CONTRACT, slot, at).expect("slot").value)
            );
        }
    }
    assert!(matches!(
        archive.account_window(EOA, 301, 302),
        Err(ArchiveError::PastHead { .. })
    ));
}

/// A file's last block has the hash the file is listed with, which takes no
/// read.
#[test]
fn a_files_last_hash_comes_from_its_listing() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    std::fs::remove_dir_all(directory.path().join("corpus")).expect("the files go away");
    let last = archive.block_hash(LAST).expect("the listed hash");
    assert_eq!(last, Some(B256::from(hash(LAST).0)));
    assert!(archive.block_hash(LAST - 1).is_err());
}

/// The base a tail continuing the corpus in `directory` names: its last
/// file and block.
fn tail_base(directory: &Path) -> leani_retro_bal::ManifestBase {
    let last = leani_retro_bal::Manifest::read(directory)
        .expect("manifest")
        .expect("a corpus")
        .files
        .pop()
        .expect("a file");
    leani_retro_bal::ManifestBase {
        name: last.name,
        last_block: last.last_block,
        last_hash: last.last_hash,
        content_root: last.content_root.expect("a content root"),
    }
}

/// Every read `archive` answers at `blocks` is the one `whole`, a corpus
/// of all the blocks, answers.
fn reads_as(archive: &Archive, whole: &Archive, blocks: &[u64]) {
    assert_eq!(archive.head(), whole.head());
    for &number in blocks {
        assert_eq!(
            archive.block_hash(number).expect("hash"),
            whole.block_hash(number).expect("hash"),
            "block {number}'s hash"
        );
        assert_eq!(
            archive.block_timestamp(number).expect("timestamp"),
            whole.block_timestamp(number).expect("timestamp"),
            "block {number}'s timestamp"
        );
        for at in [
            At::block(number),
            At::index(number, 0),
            At::index(number, 1),
            At::index(number, 2),
        ] {
            assert_eq!(
                archive.balance(EOA, at).expect("balance"),
                whole.balance(EOA, at).expect("balance"),
                "balance at {at:?}"
            );
            assert_eq!(
                archive.nonce(EOA, at).expect("nonce"),
                whole.nonce(EOA, at).expect("nonce"),
                "nonce at {at:?}"
            );
            let slot = B256::from(U256::from(1));
            assert_eq!(
                archive.storage(CONTRACT, slot, at).expect("slot"),
                whole.storage(CONTRACT, slot, at).expect("slot"),
                "slot at {at:?}"
            );
            assert_eq!(
                archive.account_with_code(CONTRACT, at).expect("code"),
                whole.account_with_code(CONTRACT, at).expect("code"),
                "code at {at:?}"
            );
            assert_eq!(
                archive.account(EMPTY, at).expect("empty"),
                whole.account(EMPTY, at).expect("empty"),
                "empty account at {at:?}"
            );
        }
    }
}

/// A tail continuing a corpus answers the reads of its blocks as one
/// corpus of all the blocks does: before its blocks are written, once
/// written, and after a restart that resumes after the written ones. A
/// block that does not follow its last is refused.
#[test]
fn a_tail_reads_as_one_corpus_of_all_its_blocks() {
    // A release ends a whole era.
    const RELEASE: u64 = BLOCKS_PER_ERA - 1;
    const TAIL_LAST: u64 = RELEASE + 60;
    const WRITTEN: u64 = RELEASE + 25;
    let blocks: Vec<u64> = [0, 3, 7, 14, 16, 22, LAST]
        .into_iter()
        .chain(RELEASE - 20..=TAIL_LAST)
        .collect();
    let directory = tempfile::tempdir().expect("tempdir");
    let whole =
        Archive::open(corpus_to(&directory.path().join("whole"), TAIL_LAST)).expect("whole");
    let published = corpus_to(&directory.path().join("published"), RELEASE).to_owned();
    let base = tail_base(&published);
    let at = directory.path().join("tail");
    let tail = Arc::new(Tail::open(&at, "mainnet", 1, &base).expect("tail"));
    for number in RELEASE + 1..=WRITTEN {
        tail.push(&block(number)).expect("push");
    }
    tail.write().expect("write");
    for number in WRITTEN + 1..=TAIL_LAST {
        tail.push(&block(number)).expect("push");
    }
    let with_tail = |tail: &Arc<Tail>| {
        Archive::open(&published)
            .expect("published")
            .with_tail(tail.clone())
    };
    reads_as(&with_tail(&tail), &whole, &blocks);
    let mut stray = block(TAIL_LAST + 1);
    stray.parent_hash = hash(0);
    assert!(tail.push(&stray).is_err(), "a block off the tail");
    assert!(tail.push(&block(TAIL_LAST + 2)).is_err(), "a gap");

    drop(tail);
    let tail = Arc::new(Tail::open(&at, "mainnet", 1, &base).expect("reopen"));
    assert_eq!(
        tail.next_block(),
        WRITTEN + 1,
        "resumes after the written blocks"
    );
    for number in WRITTEN + 1..=TAIL_LAST {
        tail.push(&block(number)).expect("push again");
    }
    reads_as(&with_tail(&tail), &whole, &blocks);
}

/// A tail with no block past its release head checks a release of that
/// head without reading a file of it: a node restarts on the release it
/// kept while its server cannot be reached.
#[test]
fn an_empty_tail_checks_its_own_release_without_reading_it() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(&directory.path().join("corpus"), BLOCKS_PER_ERA - 1).to_owned();
    let base = tail_base(&corpus);
    let tail = Tail::open(&directory.path().join("tail"), "mainnet", 1, &base).expect("tail");
    let archive = Archive::open(&corpus).expect("archive");
    for entry in std::fs::read_dir(&corpus).expect("corpus") {
        let path = entry.expect("entry").path();
        if path
            .extension()
            .is_some_and(|extension| extension == "erarb")
        {
            std::fs::remove_file(path).expect("remove");
        }
    }
    assert!(
        !tail
            .check_rebase(&base, archive.corpus())
            .expect("the release the tail continues")
    );
}

/// A tail moves to a newer release head once each whole era the release
/// covers holds the changes the release's file of it holds: it drops those
/// files, and reads answer as before through the newer release, through the
/// older one while a read still holds it, and after a restart. A release
/// whose era holds other changes is refused and leaves the tail as it was.
#[test]
fn a_tail_moves_to_a_release_that_covers_its_eras() {
    const OLDER: u64 = BLOCKS_PER_ERA - 1;
    const NEWER: u64 = 2 * BLOCKS_PER_ERA - 1;
    const TAIL_LAST: u64 = NEWER + 40;
    let blocks: Vec<u64> = (OLDER - 3..=OLDER + 3)
        .chain(NEWER - 30..=TAIL_LAST)
        .collect();
    let directory = tempfile::tempdir().expect("tempdir");
    let path = |name: &str| directory.path().join(name);
    let whole = Archive::open(corpus_to(&path("whole"), TAIL_LAST)).expect("whole");
    let older = corpus_to(&path("older"), OLDER).to_owned();
    let newer = corpus_to(&path("newer"), NEWER).to_owned();
    let other = corpus_otherwise(&path("other"), NEWER, Some(NEWER - 100)).to_owned();
    let at = path("tail");
    let tail = Arc::new(Tail::open(&at, "mainnet", 1, &tail_base(&older)).expect("tail"));
    for number in OLDER + 1..=TAIL_LAST {
        tail.push(&block(number)).expect("push");
    }
    let open = |corpus: &Path| {
        Archive::open(corpus)
            .expect("archive")
            .with_tail(tail.clone())
    };
    let base = || {
        leani_retro_bal::Manifest::read(&at)
            .expect("manifest")
            .expect("a tail")
            .base
    };

    let refused = tail.rebase(&tail_base(&other), open(&other).corpus());
    assert!(refused.is_err(), "a release whose era holds other changes");
    assert_eq!(base(), Some(tail_base(&older)), "the tail stays as it was");
    reads_as(&open(&older), &whole, &blocks);

    let reading = open(&older);
    tail.rebase(&tail_base(&newer), open(&newer).corpus())
        .expect("rebase");
    assert_eq!(base(), Some(tail_base(&newer)));
    assert!(
        leani_retro_bal::Manifest::read(&at)
            .expect("manifest")
            .expect("a tail")
            .files
            .iter()
            .all(|file| file.first_block > NEWER),
        "the files the newer release covers are dropped"
    );
    reads_as(&open(&newer), &whole, &blocks);
    reads_as(&reading, &whole, &blocks);

    drop((reading, tail));
    let tail = Arc::new(Tail::open(&at, "mainnet", 1, &tail_base(&newer)).expect("reopen"));
    for number in tail.next_block()..=TAIL_LAST {
        tail.push(&block(number)).expect("push again");
    }
    reads_as(
        &Archive::open(&newer).expect("newer").with_tail(tail),
        &whole,
        &blocks,
    );
}

/// A release that overtakes a tail that has not caught up moves it to the
/// release's head, and an archive of the older release then refuses the
/// blocks the tail no longer holds without a gap instead of answering them
/// from its older corpus; the newer one reads on, and the tail takes the
/// blocks after the release's head.
#[test]
fn a_tail_a_release_overtakes_leaves_no_gap_to_read() {
    const OLDER: u64 = BLOCKS_PER_ERA - 1;
    const NEWER: u64 = 2 * BLOCKS_PER_ERA - 1;
    const BEHIND: u64 = OLDER + 100;
    let directory = tempfile::tempdir().expect("tempdir");
    let path = |name: &str| directory.path().join(name);
    let whole = Archive::open(corpus_to(&path("whole"), NEWER + 10)).expect("whole");
    let older = corpus_to(&path("older"), OLDER).to_owned();
    let newer = corpus_to(&path("newer"), NEWER).to_owned();
    let tail = Arc::new(Tail::open(&path("tail"), "mainnet", 1, &tail_base(&older)).expect("tail"));
    for number in OLDER + 1..=BEHIND {
        tail.push(&block(number)).expect("push");
    }
    let reading = Archive::open(&older)
        .expect("older")
        .with_tail(tail.clone());
    assert_eq!(reading.head(), BEHIND);
    assert!(
        tail.rebase(
            &tail_base(&newer),
            Archive::open(&newer).expect("newer").corpus()
        )
        .expect("rebase")
    );
    assert_eq!(tail.next_block(), NEWER + 1);
    assert_eq!(
        reading.head(),
        OLDER,
        "the older archive reads its corpus only"
    );
    for number in [OLDER + 1, BEHIND, BEHIND + 1, NEWER] {
        assert!(
            matches!(
                reading.balance(EOA, At::block(number)),
                Err(ArchiveError::PastHead { .. })
            ),
            "block {number}"
        );
        assert_eq!(reading.block_hash(number).expect("hash"), None);
    }
    let read_on = Archive::open(&newer)
        .expect("newer")
        .with_tail(tail.clone());
    for number in NEWER + 1..=NEWER + 10 {
        tail.push(&block(number)).expect("push past the release");
    }
    reads_as(
        &read_on,
        &whole,
        &[OLDER, BEHIND, BEHIND + 1, NEWER, NEWER + 1, NEWER + 10],
    );
}

/// A tail that continues a release ending inside an era follows the
/// releases after it, each ending inside a file the tail wrote: across a
/// restart and the era's end it reads on without a gap, as one corpus of
/// all the blocks does.
#[test]
fn a_tail_follows_releases_that_end_inside_an_era() {
    const START: u64 = BLOCKS_PER_ERA + 500;
    const LAST: u64 = 2 * BLOCKS_PER_ERA + 700;
    /// How far the tail is past each release that overtakes it.
    const AHEAD: u64 = 90;
    let directory = tempfile::tempdir().expect("tempdir");
    let path = |name: &str| directory.path().join(name);
    let whole = Archive::open(corpus_to(&path("whole"), LAST + AHEAD)).expect("whole");
    let at = path("tail");
    let first = corpus_to(&path("first"), START).to_owned();
    let mut tail = Arc::new(Tail::open(&at, "mainnet", 1, &tail_base(&first)).expect("tail"));
    assert_eq!(tail.next_block(), START + 1);
    // Blocks from one release to the next: fewer than the tail is ahead,
    // about a run, more than a run, and past the era's end.
    let steps = [40, 40, 1_000, 2_500, 40, 3_000, 1_800];
    let mut release = START;
    for (round, step) in steps.into_iter().enumerate() {
        release = (release + step).min(LAST);
        let ahead = release + AHEAD;
        for number in tail.next_block()..=ahead {
            tail.push(&block(number)).expect("push");
        }
        let corpus = corpus_to(&path(&format!("release-{round}")), release).to_owned();
        tail.rebase(
            &tail_base(&corpus),
            Archive::open(&corpus).expect("release").corpus(),
        )
        .expect("rebase");
        if round == 4 {
            drop(tail);
            tail = Arc::new(Tail::open(&at, "mainnet", 1, &tail_base(&corpus)).expect("reopen"));
            assert_eq!(tail.next_block(), ahead + 1, "round {round}: reopened");
        }
        let reading = Archive::open(&corpus)
            .expect("release")
            .with_tail(tail.clone());
        assert_eq!(reading.head(), ahead, "round {round}");
        for number in [release - 1, release, release + 1, ahead] {
            assert_eq!(
                reading.block_hash(number).expect("hash"),
                whole.block_hash(number).expect("hash"),
                "round {round}: block {number}'s hash"
            );
            assert_eq!(
                reading.balance(EOA, At::block(number)).expect("balance"),
                whole.balance(EOA, At::block(number)).expect("balance"),
                "round {round}: balance at block {number}"
            );
        }
    }
    assert_eq!(release, LAST, "the releases passed the era's end");
}

/// A tail takes no release that ends before the release head it continues
/// or names another block at it, nor one that does not hold that head
/// under the tail's hash; a release at its own head moves nothing. A block
/// whose diffs the corpus writer would refuse is refused before the tail
/// takes it.
#[test]
fn a_tail_refuses_releases_and_blocks_off_its_chain() {
    const OLDER: u64 = BLOCKS_PER_ERA - 1;
    const NEWER: u64 = 2 * BLOCKS_PER_ERA - 1;
    let directory = tempfile::tempdir().expect("tempdir");
    let path = |name: &str| directory.path().join(name);
    let older = corpus_to(&path("older"), OLDER).to_owned();
    let newer = corpus_to(&path("newer"), NEWER).to_owned();
    let newer = Archive::open(&newer).expect("newer");
    let at_newer = tail_base(&path("newer"));
    let tail = Tail::open(&path("tail"), "mainnet", 1, &at_newer).expect("tail");
    assert!(
        tail.rebase(
            &tail_base(&older),
            Archive::open(&older).expect("older").corpus()
        )
        .is_err(),
        "a release ending before the tail's release head"
    );
    assert!(
        !tail
            .rebase(&at_newer, newer.corpus())
            .expect("the same head"),
        "a release at the tail's own head"
    );
    let other = leani_retro_bal::ManifestBase {
        last_hash: B256::repeat_byte(9),
        ..at_newer.clone()
    };
    assert!(
        tail.rebase(&other, newer.corpus()).is_err(),
        "another block at the tail's release head"
    );

    let elsewhere = Tail::open(
        &path("elsewhere"),
        "mainnet",
        1,
        &leani_retro_bal::ManifestBase {
            last_hash: B256::repeat_byte(7),
            ..tail_base(&older)
        },
    )
    .expect("a tail on another chain");
    assert!(
        elsewhere.rebase(&at_newer, newer.corpus()).is_err(),
        "a release that does not hold the tail's release head"
    );

    let mut repeated = block(NEWER + 1);
    let mut eoa = AccountChanges::new(EOA);
    eoa.balance_changes = vec![balance(2, 1), balance(1, 2)];
    repeated.diffs = vec![StateDiff::retro_account(eoa, &[])];
    assert!(tail.push(&repeated).is_err(), "changes out of order");
    assert_eq!(tail.next_block(), NEWER + 1, "and the tail as it was");
    tail.push(&block(NEWER + 1)).expect("the block itself");
}

/// A tail stopped between an era's last run and its merge merges the runs
/// when it opens again: its era is the corpus's file, root for root.
#[test]
fn a_tail_merges_the_runs_of_an_ended_era_on_open() {
    let directory = tempfile::tempdir().expect("tempdir");
    let whole = corpus_to(&directory.path().join("whole"), 2 * BLOCKS_PER_ERA - 1).to_owned();
    let published = corpus_to(&directory.path().join("published"), BLOCKS_PER_ERA - 1).to_owned();
    let at = directory.path().join("tail");
    drop(Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("tail"));
    let mut manifest = leani_retro_bal::Manifest::read(&at)
        .expect("manifest")
        .expect("a tail");
    let mut run = leani_retro_bal::RunWriter::new("mainnet", 1);
    for number in BLOCKS_PER_ERA..2 * BLOCKS_PER_ERA {
        run.push(&block(number)).expect("push");
        if (number + 1) % 2_048 == 0 {
            manifest.files.extend(run.write(&at).expect("run"));
        }
    }
    manifest.write(&at).expect("manifest");
    assert_eq!(manifest.files.len(), 4, "the era as runs");
    let tail = Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("reopen");
    let files = leani_retro_bal::Manifest::read(&at)
        .expect("manifest")
        .expect("a tail")
        .files;
    let theirs = leani_retro_bal::Manifest::read(&whole)
        .expect("manifest")
        .expect("a corpus")
        .files
        .into_iter()
        .find(|file| file.first_block == BLOCKS_PER_ERA)
        .expect("era 1");
    assert_eq!(files, vec![theirs], "one file, the corpus's");
    assert_eq!(tail.next_block(), 2 * BLOCKS_PER_ERA);
}

/// A tail of blocks that bring their whole access lists merges an ended
/// era's runs with their reads: the era's file and reads file are the ones
/// one corpus write of the blocks makes, and no run's reads file is left.
#[test]
fn a_tail_merges_an_ended_eras_reads_with_its_runs() {
    let text = include_str!("../../primitives/tests/fixtures/sepolia_bal_12072511.hex").trim();
    let list: Vec<u8> = (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect();
    // The list's first accounts: system contracts written and read, and
    // accounts only read.
    let diffs = StateDiff::from_block_access_list(&list).expect("list")[..12].to_vec();
    let listed = |number| RetroBlock {
        diffs: diffs.clone(),
        ..block(number)
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let published = corpus_to(&directory.path().join("published"), BLOCKS_PER_ERA - 1).to_owned();
    let at = directory.path().join("tail");
    let tail = Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("tail");
    for number in BLOCKS_PER_ERA..2 * BLOCKS_PER_ERA {
        tail.push(&listed(number)).expect("push");
        if (number + 1) % 2_048 == 0 {
            tail.write().expect("write");
        }
    }
    drop(tail);
    drop(Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("reopen"));
    let whole = directory.path().join("whole");
    let mut writer = CorpusWriter::open(
        &whole,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        BLOCKS_PER_ERA,
    )
    .expect("writer");
    for number in BLOCKS_PER_ERA..2 * BLOCKS_PER_ERA {
        writer.push(&listed(number)).expect("push");
    }
    writer.flush().expect("flush");
    let files = leani_retro_bal::Manifest::read(&at)
        .expect("manifest")
        .expect("a tail")
        .files;
    assert_eq!(files, writer.manifest().files, "one file, the corpus's");
    let reads: Vec<String> = std::fs::read_dir(&at)
        .expect("tail directory")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".erarbr"))
        .collect();
    assert_eq!(
        reads,
        [files[0].reads.as_ref().expect("reads").name.clone()]
    );
}

/// A tail that cannot list a run drops the blocks since its last run but
/// keeps its head there, so it takes them again instead of starting over
/// at its release head and listing a run that does not follow its files.
#[test]
fn a_tail_that_cannot_list_a_run_keeps_its_last_written_head() {
    const RELEASE: u64 = BLOCKS_PER_ERA - 1;
    let directory = tempfile::tempdir().expect("tempdir");
    let published = corpus_to(&directory.path().join("published"), RELEASE).to_owned();
    let at = directory.path().join("tail");
    let tail = Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("tail");
    for number in RELEASE + 1..=RELEASE + 10 {
        tail.push(&block(number)).expect("push");
    }
    tail.write().expect("write");
    let manifest = at.join(leani_retro_bal::MANIFEST);
    let held = std::fs::read(&manifest).expect("manifest");
    std::fs::remove_file(&manifest).expect("lose the manifest");
    for number in RELEASE + 11..=RELEASE + 20 {
        tail.push(&block(number)).expect("push");
    }
    assert!(tail.write().is_err(), "no manifest to list the run in");
    assert_eq!(tail.next_block(), RELEASE + 11, "the head of its last run");
    std::fs::write(&manifest, held).expect("the manifest back");
    for number in RELEASE + 11..=RELEASE + 20 {
        tail.push(&block(number)).expect("push again");
    }
    tail.write().expect("write");
    let reopened = Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("reopen");
    assert_eq!(reopened.next_block(), RELEASE + 21);
}

/// A complete era a tail still holds as runs, as after a merge that failed
/// before the next era began, is merged when the tail opens: its file is
/// the corpus's.
#[test]
fn a_tail_merges_a_complete_era_behind_the_next_on_open() {
    let directory = tempfile::tempdir().expect("tempdir");
    let whole = corpus_to(&directory.path().join("whole"), 2 * BLOCKS_PER_ERA + 9).to_owned();
    let published = corpus_to(&directory.path().join("published"), BLOCKS_PER_ERA - 1).to_owned();
    let at = directory.path().join("tail");
    drop(Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("tail"));
    let mut manifest = leani_retro_bal::Manifest::read(&at)
        .expect("manifest")
        .expect("a tail");
    let mut run = leani_retro_bal::RunWriter::new("mainnet", 1);
    for number in BLOCKS_PER_ERA..2 * BLOCKS_PER_ERA + 10 {
        run.push(&block(number)).expect("push");
        if (number + 1) % 2_048 == 0 || number == 2 * BLOCKS_PER_ERA + 9 {
            manifest.files.extend(run.write(&at).expect("run"));
        }
    }
    manifest.write(&at).expect("manifest");
    drop(Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("reopen"));
    let files = leani_retro_bal::Manifest::read(&at)
        .expect("manifest")
        .expect("a tail")
        .files;
    let theirs = leani_retro_bal::Manifest::read(&whole)
        .expect("manifest")
        .expect("a corpus")
        .files
        .into_iter()
        .find(|file| file.first_block == BLOCKS_PER_ERA)
        .expect("era 1");
    assert_eq!(files.len(), 2, "era 1 whole, era 2 as its run");
    assert_eq!(files[0], theirs);
}

/// A tail continuing a release head at an era's end writes the next era's
/// file as the corpus of all the blocks holds it, so the two compare by
/// root once a release covers the era.
#[test]
fn a_tails_whole_era_is_the_corpuss() {
    let directory = tempfile::tempdir().expect("tempdir");
    let whole = corpus_to(&directory.path().join("whole"), 2 * BLOCKS_PER_ERA - 1).to_owned();
    let published = corpus_to(&directory.path().join("published"), BLOCKS_PER_ERA - 1).to_owned();
    let at = directory.path().join("tail");
    let tail = Tail::open(&at, "mainnet", 1, &tail_base(&published)).expect("tail");
    for number in BLOCKS_PER_ERA..2 * BLOCKS_PER_ERA {
        tail.push(&block(number)).expect("push");
    }
    let era = |directory: &Path| {
        leani_retro_bal::Manifest::read(directory)
            .expect("manifest")
            .expect("a corpus")
            .files
            .into_iter()
            .find(|file| file.first_block == BLOCKS_PER_ERA)
            .expect("era 1")
    };
    let (ours, theirs) = (era(&at), era(&whole));
    assert_eq!(ours.last_block, 2 * BLOCKS_PER_ERA - 1, "a whole era");
    assert_eq!(ours.content_root, theirs.content_root);
    assert_eq!(ours.root, theirs.root);
}

/// A read on a thread that entered a stop stops at its walk's next step
/// once the stop says so; one without a stop reads as before.
#[test]
fn a_read_stops_at_the_stop_its_thread_entered() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let stop = Stop::at(None);
    stop.stop();
    assert!(matches!(
        stop.enter(|| archive.balance(EOA, At::block(LAST))),
        Err(ArchiveError::Deadline)
    ));
    assert!(archive.balance(EOA, At::block(LAST)).is_ok());
}

#[test]
fn an_empty_account_exists_between_where_its_changes_say() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let exists = |at| archive.exists_empty(EMPTY, at).expect("existence");
    assert!(!exists(At::block(6)));
    assert!(!exists(At::index(7, 0)), "before its transaction");
    assert!(exists(At::index(7, 1)));
    assert!(exists(At::block(15)));
    assert!(!exists(At::block(16)));
    assert!(
        !archive
            .exists_empty(EOA, At::block(LAST))
            .expect("existence")
    );
}

#[test]
fn reads_take_the_last_change_up_to_the_position() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    assert_eq!(archive.head(), LAST);
    let balance = |at| archive.balance(EOA, at).expect("balance");
    assert_eq!(
        balance(At::block(4)),
        Read {
            value: U256::from(100),
            source: Source::Change { block: 0, index: 0 }
        },
        "back to genesis"
    );
    assert_eq!(
        balance(At::block(10)),
        Read {
            value: U256::from(90),
            source: Source::Change { block: 5, index: 1 }
        }
    );
    assert_eq!(
        balance(At::index(12, 1)).value,
        U256::from(90),
        "before tx 2"
    );
    assert_eq!(
        balance(At::index(12, 2)),
        Read {
            value: U256::from(50),
            source: Source::Change {
                block: 12,
                index: 2
            }
        }
    );
    assert_eq!(balance(At::index(20, 2)).value, U256::from(50));
    assert_eq!(balance(At::block(LAST)).value, U256::from(60));
    assert_eq!(archive.nonce(EOA, At::block(11)).expect("nonce").value, 1);
    assert_eq!(archive.nonce(EOA, At::block(12)).expect("nonce").value, 2);

    let storage = |at| {
        archive
            .storage(CONTRACT, B256::from(U256::from(1)), at)
            .expect("slot")
            .value
    };
    assert_eq!(storage(At::block(2)), U256::ZERO, "before the deployment");
    assert_eq!(storage(At::index(3, 0)), U256::ZERO);
    assert_eq!(storage(At::index(3, 1)), U256::from(7));
    assert_eq!(storage(At::block(13)), U256::from(7));
    assert_eq!(storage(At::block(14)), U256::from(9));
    assert_eq!(storage(At::index(22, 1)), U256::from(9));
    assert_eq!(storage(At::block(22)), U256::ZERO, "destroyed");
    assert_eq!(
        archive
            .storage(CONTRACT, B256::from(U256::from(2)), At::block(15))
            .expect("unwritten slot"),
        Read {
            value: U256::ZERO,
            source: Source::Unwritten
        }
    );

    let code = |at| archive.code(CONTRACT, at).expect("code").value;
    assert_eq!(code(At::block(2)), Bytes::new());
    assert_eq!(code(At::block(3)), Bytes::from_static(&CODE));
    assert_eq!(
        code(At::block(15)),
        Bytes::from_static(&CODE),
        "from its deployment"
    );
    assert_eq!(code(At::block(LAST)), Bytes::new(), "destroyed");
    assert_eq!(
        archive
            .account(CONTRACT, At::block(15))
            .expect("account")
            .value,
        Account {
            balance: U256::ZERO,
            nonce: 1,
            code_hash: keccak256(CODE),
        }
    );
    let destroyed = archive.account(CONTRACT, At::block(LAST)).expect("account");
    assert!(destroyed.value.is_empty());
    assert_eq!(
        destroyed.source,
        Source::Change {
            block: 22,
            index: 2
        }
    );
    assert!(matches!(
        archive.balance(EOA, At::block(LAST + 1)),
        Err(ArchiveError::PastHead { block, head: LAST }) if block == LAST + 1
    ));
}

/// An account read with its code holds the code a code read reads, under
/// the hash the account names: before deployment, deployed and destroyed,
/// and for an account without code.
#[test]
fn an_account_read_with_its_code_holds_the_code_its_hash_names() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    for address in [EOA, CONTRACT, Address::repeat_byte(0x01)] {
        for block in [2, 3, 15, LAST] {
            let at = At::block(block);
            let (account, code) = archive
                .account_with_code(address, at)
                .expect("with code")
                .value;
            assert_eq!(
                code,
                archive.code(address, at).expect("code").value,
                "{address} at {block}"
            );
            assert_eq!(account.code_hash, keccak256(&code), "{address} at {block}");
        }
    }
}

/// A corpus that continues a base, as a replay that took over publishing
/// writes, answers from the base's last block on with the base its periods
/// list, and refuses earlier blocks rather than read them as unwritten.
#[test]
#[allow(clippy::too_many_lines)]
fn a_corpus_continuing_a_base_answers_from_the_base_on() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let block = |number: u64| RetroBlock {
        number,
        hash: hash(number),
        parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
        timestamp: number,
        state_root: BlockHash::ZERO,
        diffs: [(100, 90), (2 * era + 5, 30)]
            .iter()
            .filter(|(at, _)| *at == number)
            .map(|(_, value)| {
                let mut eoa = AccountChanges::new(EOA);
                eoa.balance_changes = vec![balance(1, *value)];
                StateDiff::retro_account(eoa, &[])
            })
            .collect(),
    };
    let genesis = directory.path().join("genesis");
    let mut writer = CorpusWriter::open(
        &genesis,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    for number in 0..2 * era {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let eras: Vec<_> = writer
        .manifest()
        .files
        .iter()
        .map(|file| {
            EraFile::open_local(&genesis, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let compacted = leani_retro_bal::compact_eras(
        &eras,
        leani_retro_bal::Compaction::Base,
        &periods,
        "mainnet-base-00001",
    )
    .expect("base");
    let name = compacted.name.clone();
    let listed = leani_retro_bal::ManifestFile {
        name: name.clone(),
        first_block: 0,
        last_block: 2 * era - 1,
        last_hash: B256::from(hash(2 * era - 1).0),
        bytes: compacted.bytes,
        root: compacted.root,
        content_root: Some(compacted.content_root),
        sidecar: compacted.sidecar,
        reads: None,
    };
    let periods_json = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        files: vec![listed.clone()],
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: vec![name.clone()],
    };
    std::fs::write(
        periods.join(PERIODS_MANIFEST),
        serde_json::to_vec(&periods_json).expect("json"),
    )
    .expect("manifest");
    let continued = directory.path().join("continued");
    let mut writer = CorpusWriter::open_at_base(
        &continued,
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        &leani_retro_bal::ManifestBase {
            name,
            last_block: listed.last_block,
            last_hash: listed.last_hash,
            content_root: compacted.content_root,
        },
    )
    .expect("writer");
    for number in 2 * era..3 * era {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let archive = Archive::open_with_periods(&continued, &periods).expect("archive");
    let read = |block| {
        archive
            .balance(EOA, At::block(block))
            .map(|read| read.value)
    };
    assert_eq!(read(2 * era + 5).expect("changed"), U256::from(30));
    assert_eq!(read(2 * era + 4).expect("from the base"), U256::from(90));
    assert_eq!(read(2 * era - 1).expect("the base's block"), U256::from(90));
    assert!(matches!(
        read(2 * era - 2),
        Err(ArchiveError::BeforeStart { first, .. }) if first == 2 * era - 1
    ));
    assert!(
        Archive::open(&continued)
            .and_then(|archive| archive.balance(EOA, At::block(2 * era + 4)))
            .is_err(),
        "without its base a read cannot tell an unwritten key from one the base holds"
    );
    // The base the listing names must be the corpus's by its last block's
    // hash too: a base of another branch holds another state at that height.
    let mut other = periods_json;
    other.files[0].last_hash = alloy_primitives::B256::repeat_byte(7);
    std::fs::write(
        periods.join(PERIODS_MANIFEST),
        serde_json::to_vec(&other).expect("json"),
    )
    .expect("manifest");
    let error = Archive::open_with_periods(&continued, &periods)
        .expect_err("a base of another branch")
        .to_string();
    assert!(
        error.contains("is not the base the corpus continues"),
        "{error}"
    );
}

/// A period compacted from other eras than the corpus's, as one kept from
/// before the eras were written again, is refused when a read crosses it
/// rather than answering with the eras it was compacted from.
#[test]
fn a_period_of_other_eras_is_refused() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let write = |name: &str, early: u64| {
        let corpus = directory.path().join(name);
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        for number in 0..2 * era + 10 {
            let diffs = [(100, early), (era + 5, 50)]
                .iter()
                .filter(|(block, _)| *block == number)
                .map(|(_, value)| {
                    let mut eoa = AccountChanges::new(EOA);
                    eoa.balance_changes = vec![balance(1, *value)];
                    StateDiff::retro_account(eoa, &[])
                })
                .collect();
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        (corpus, writer.manifest().clone())
    };
    let (before, manifest) = write("before", 90);
    let (again, _) = write("again", 91);
    let eras: Vec<_> = manifest.files[..2]
        .iter()
        .map(|file| {
            EraFile::open_local(&before, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let compacted = leani_retro_bal::compact_eras(
        &eras,
        leani_retro_bal::Compaction::Period,
        &periods,
        "mainnet-period-00000-00001",
    )
    .expect("compact");
    let name = compacted.name.clone();
    let listed = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        files: vec![leani_retro_bal::ManifestFile {
            name,
            first_block: 0,
            last_block: 2 * era - 1,
            last_hash: B256::from(hash(2 * era - 1).0),
            bytes: compacted.bytes,
            root: compacted.root,
            content_root: Some(compacted.content_root),
            sidecar: compacted.sidecar,
            reads: None,
        }],
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: Vec::new(),
    };
    std::fs::write(
        periods.join(PERIODS_MANIFEST),
        serde_json::to_vec(&listed).expect("json"),
    )
    .expect("manifest");
    let read = |corpus: &Path| {
        Archive::open_with_periods(corpus, &periods)
            .and_then(|archive| archive.balance(EOA, At::block(2 * era + 5)))
    };
    assert_eq!(read(&before).expect("its own eras").value, U256::from(50));
    assert!(read(&again).is_err(), "a period of other eras");
}

/// A listing's names are joined to a directory or a URL, so each must be
/// the name of its root and nothing else: an index comes alone, and a
/// period's sidecar and reads file are named as the corpus's are.
#[test]
fn a_periods_listing_names_only_files_of_its_own() {
    let root = alloy_primitives::B256::repeat_byte(7);
    let named = |stem: &str, extension: &str| {
        format!("{stem}-{}.{extension}", alloy_primitives::hex::encode(root))
    };
    let entry = |name: String| leani_retro_bal::ManifestFile {
        name,
        first_block: 0,
        last_block: leani_retro_bal::BLOCKS_PER_ERA - 1,
        last_hash: alloy_primitives::B256::ZERO,
        bytes: 0,
        root,
        content_root: None,
        sidecar: None,
        reads: None,
    };
    let elsewhere = |extension: &str| leani_retro_bal::ManifestSidecar {
        name: format!("../../elsewhere.{extension}"),
        bytes: 0,
        root,
    };
    let listing = |files: Vec<_>, address_indexes: Vec<_>, keys: Vec<_>| {
        serde_json::to_vec(&Periods {
            format: PERIODS_FORMAT.to_owned(),
            chain_id: 1,
            sequence: 0,
            piece_bytes: None,
            files,
            address_indexes,
            keys,
            checked: Vec::new(),
        })
        .expect("json")
    };
    let period = || entry(named("mainnet-period-00000-00031", "erarb"));
    let index = || entry(named("mainnet-addresses-00000-00031", "index"));
    Periods::parse(&listing(vec![period()], vec![index()], vec![index()])).expect("its own names");
    let with = |mut file: leani_retro_bal::ManifestFile, sidecar: bool, extension: &str| {
        let other = Some(elsewhere(extension));
        if sidecar {
            file.sidecar = other;
        } else {
            file.reads = other;
        }
        file
    };
    for (case, bytes) in [
        (
            "a period's reads file",
            listing(vec![with(period(), false, "erarbr")], vec![], vec![]),
        ),
        (
            "an address index's sidecar",
            listing(vec![], vec![with(index(), true, "erarbs")], vec![]),
        ),
        (
            "an address index's reads file",
            listing(vec![], vec![with(index(), false, "erarbr")], vec![]),
        ),
        (
            "a key index's sidecar",
            listing(vec![], vec![], vec![with(index(), true, "erarbs")]),
        ),
    ] {
        assert!(Periods::parse(&bytes).is_err(), "{case}");
    }
}

/// Periods listed for another chain are refused before any of their files
/// is read.
#[test]
fn periods_of_another_chain_are_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    archive(directory.path());
    let corpus = directory.path().join("corpus");
    let periods = |chain_id| Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id,
        sequence: 0,
        piece_bytes: None,
        files: Vec::new(),
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: Vec::new(),
    };
    let open = || crate::Corpus::open(&corpus).expect("corpus");
    assert!(open().with_periods(directory.path(), periods(5)).is_err());
    assert!(open().with_periods(directory.path(), periods(1)).is_ok());
}

/// A read crosses a period file in one lookup where the period lies wholly
/// before the read's position, and reads era files inside it otherwise.
#[test]
fn reads_cross_whole_periods_and_stop_inside_them() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let balances = [(0, 100), (100, 90), (era + 5, 50), (2 * era + 7, 30)];
    for number in 0..3 * era {
        let diffs = balances
            .iter()
            .filter(|(block, _)| *block == number)
            .map(|(_, value)| {
                let mut eoa = AccountChanges::new(EOA);
                eoa.balance_changes = vec![balance(1, *value)];
                StateDiff::retro_account(eoa, &[])
            })
            .collect();
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = writer.manifest().clone();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let eras: Vec<_> = manifest.files[..2]
        .iter()
        .map(|file| {
            leani_retro_bal::EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1)
                .expect("era")
        })
        .collect();
    let compacted = leani_retro_bal::compact_eras(
        &eras,
        leani_retro_bal::Compaction::Period,
        &periods,
        "mainnet-period-00000-00001",
    )
    .expect("compact");
    let name = compacted.name.clone();
    let listed = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        files: vec![leani_retro_bal::ManifestFile {
            name,
            first_block: 0,
            last_block: 2 * era - 1,
            last_hash: B256::from(hash(2 * era - 1).0),
            bytes: compacted.bytes,
            root: compacted.root,
            content_root: Some(compacted.content_root),
            sidecar: compacted.sidecar,
            reads: None,
        }],
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: Vec::new(),
    };
    std::fs::write(
        periods.join(PERIODS_MANIFEST),
        serde_json::to_vec(&listed).expect("json"),
    )
    .expect("manifest");
    let archive = Archive::open_with_periods(&corpus, &periods).expect("archive");
    let read = |block| archive.balance(EOA, At::block(block)).expect("balance");
    assert_eq!(
        read(2 * era + 1),
        Read {
            value: U256::from(50),
            source: Source::Change {
                block: 2 * era - 1,
                index: u64::MAX
            }
        },
        "across the period, as of its last block"
    );
    assert_eq!(
        read(2 * era - 1).value,
        U256::from(50),
        "at the period's end"
    );
    assert_eq!(read(era + 4).value, U256::from(90), "inside the period");
    assert_eq!(read(99).value, U256::from(100));
    assert_eq!(read(3 * era - 1).value, U256::from(30));
}

/// Of two periods that end at the same block a read takes the longer, and
/// a read that starts inside the longer one still crosses the shorter ones
/// it holds.
#[test]
#[allow(clippy::too_many_lines)]
fn a_read_takes_the_longer_of_two_periods_that_end_together() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let balances = [(100, 90), (2 * era + 7, 70), (4 * era + 3, 60)];
    for number in 0..7 * era {
        let diffs = balances
            .iter()
            .filter(|(block, _)| *block == number)
            .map(|(_, value)| {
                let mut eoa = AccountChanges::new(EOA);
                eoa.balance_changes = vec![balance(1, *value)];
                StateDiff::retro_account(eoa, &[])
            })
            .collect();
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = writer.manifest().clone();
    let eras: Vec<_> = manifest
        .files
        .iter()
        .map(|file| {
            EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let listed = |first: usize, last: usize| {
        let stem = format!("mainnet-period-{first:05}-{last:05}");
        let kind = leani_retro_bal::Compaction::Period;
        let compacted = leani_retro_bal::compact_eras(&eras[first..=last], kind, &periods, &stem)
            .expect("compact");
        let last_block = manifest.files[last].last_block;
        leani_retro_bal::ManifestFile {
            name: compacted.name,
            first_block: manifest.files[first].first_block,
            last_block,
            last_hash: B256::from(hash(last_block).0),
            bytes: compacted.bytes,
            root: compacted.root,
            content_root: Some(compacted.content_root),
            sidecar: compacted.sidecar,
            reads: None,
        }
    };
    let files = vec![listed(2, 3), listed(4, 5), listed(2, 5)];
    // The shorter period that ends with the longer one cannot be read.
    let unreadable = files[1].name.clone();
    let location = periods.clone();
    let opener: Box<Opener> = Box::new(move |name| {
        if name == unreadable {
            return Err(std::io::Error::other("unreadable"));
        }
        let file: Arc<dyn RangeRead> = Arc::new(std::fs::File::open(location.join(name))?);
        Ok(file)
    });
    let listed = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        files,
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: Vec::new(),
    };
    let archive = Archive::new(
        Corpus::open(&corpus)
            .expect("corpus")
            .with_period_files(listed, periods, opener)
            .expect("periods"),
    );
    let read = |block| archive.balance(EOA, At::block(block)).expect("balance");
    let as_of = |value: u64, block| Read {
        value: U256::from(value),
        source: Source::Change {
            block,
            index: u64::MAX,
        },
    };
    assert_eq!(read(6 * era + 10), as_of(60, 6 * era - 1), "the longer");
    assert_eq!(read(5 * era + 10).value, U256::from(60), "inside both");
    assert_eq!(
        read(4 * era + 1),
        as_of(70, 4 * era - 1),
        "the shorter one before, inside the longer"
    );
    assert_eq!(read(2 * era + 3).value, U256::from(90));
}

/// A base ends where a year does, inside a period: a read crosses the
/// period, then takes the base instead of the files before the period.
#[test]
#[allow(clippy::too_many_lines)]
fn a_read_ends_at_a_base_that_ends_inside_a_period() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    for number in 0..4 * era {
        let mut eoa = AccountChanges::new(EOA);
        eoa.balance_changes = vec![balance(1, 90)];
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: number,
                state_root: BlockHash::ZERO,
                diffs: (number == 100)
                    .then(|| StateDiff::retro_account(eoa, &[]))
                    .into_iter()
                    .collect(),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = writer.manifest().clone();
    let eras: Vec<_> = manifest
        .files
        .iter()
        .map(|file| {
            leani_retro_bal::EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1)
                .expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let listed = |stem: &str, kind, first: usize, last: usize| {
        let compacted = leani_retro_bal::compact_eras(&eras[first..=last], kind, &periods, stem)
            .expect("compact");
        let last_block = manifest.files[last].last_block;
        leani_retro_bal::ManifestFile {
            name: compacted.name,
            first_block: manifest.files[first].first_block,
            last_block,
            last_hash: B256::from(hash(last_block).0),
            bytes: compacted.bytes,
            root: compacted.root,
            content_root: Some(compacted.content_root),
            sidecar: compacted.sidecar,
            reads: None,
        }
    };
    let listed = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        files: vec![
            listed(
                "mainnet-base-00002",
                leani_retro_bal::Compaction::Base,
                0,
                2,
            ),
            listed(
                "mainnet-period-00002-00003",
                leani_retro_bal::Compaction::Period,
                2,
                3,
            ),
        ],
        address_indexes: Vec::new(),
        keys: Vec::new(),
        checked: Vec::new(),
    };
    let write = |listed: &Periods| {
        std::fs::write(
            periods.join(PERIODS_MANIFEST),
            serde_json::to_vec(listed).expect("json"),
        )
        .expect("manifest");
    };
    write(&listed);
    let unchecked = Archive::open_with_periods(&corpus, &periods).expect("archive");
    assert!(
        unchecked.balance(EOA, At::block(4 * era - 1)).is_err(),
        "a base whose state root no one checked ends no read"
    );
    let base = listed.files[0].name.clone();
    write(&Periods {
        checked: vec![base],
        ..listed
    });
    let archive = Archive::open_with_periods(&corpus, &periods).expect("archive");
    assert_eq!(
        archive
            .balance(EOA, At::block(4 * era - 1))
            .expect("balance"),
        Read {
            value: U256::from(90),
            source: Source::Change {
                block: 3 * era - 1,
                index: u64::MAX
            }
        },
        "from the base, as of its last block"
    );
}

/// Four eras under a base of the first two and a period of the last two:
/// a contract of some sixty slots, written to zero and written again, one
/// of them changed in thousands of blocks, between two contracts next to
/// it, and a contract of 40,000 slots.
struct Storages {
    directory: tempfile::TempDir,
    archive: Archive,
    list: Address,
    large: Address,
}

#[allow(clippy::too_many_lines)]
fn storages() -> Storages {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let list = Address::repeat_byte(0x55);
    let mut before = list;
    before.0[19] -= 1;
    let mut after = list;
    after.0[19] += 1;
    let large = Address::repeat_byte(0x77);
    let written = |slots: &[(u64, u64, u64)]| {
        let slots = slots.iter().map(|(slot, index, value)| {
            let change = StorageChange::new(BlockAccessIndex(*index), U256::from(*value));
            SlotChanges::new(U256::from(*slot), vec![change])
        });
        slots.collect::<Vec<_>>()
    };
    let changes = |number: u64| {
        let mut diffs = Vec::new();
        let mut account = |address, slots: Vec<SlotChanges>| {
            let mut changes = AccountChanges::new(address);
            changes.storage_changes = slots;
            diffs.push(StateDiff::retro_account(changes, &[]));
        };
        let mut listed = Vec::new();
        if number == 10 {
            account(before, written(&[(1, 1, 111), (u64::MAX, 1, 112)]));
            account(after, written(&[(0, 1, 113)]));
            // Values that do not compress, as a real contract's.
            let slots = (0..40_000_u64).map(|slot| {
                let value = U256::from_be_bytes(keccak256(slot.to_be_bytes()).0);
                let change = StorageChange::new(BlockAccessIndex(1), value);
                SlotChanges::new(U256::from(slot), vec![change])
            });
            account(large, slots.collect());
            listed.extend((0..=60).map(|slot| (slot, 1, slot + 1)));
        }
        if number == era + 5 {
            listed.extend([(3, 1, 0), (4, 1, 400)]);
        }
        if number == 2 * era + 7 {
            listed.extend([(3, 2, 300), (5, 2, 500), (61, 2, 61)]);
        }
        if number == 3 * era + 9 {
            listed.extend([(6, 1, 0), (7, 1, 700)]);
        }
        if (3 * era..3 * era + 8_000).contains(&number) {
            listed.push((9, 3, number));
        }
        if !listed.is_empty() {
            listed.sort_unstable();
            account(list, written(&listed));
        }
        diffs.sort_by_key(|diff| diff.address);
        diffs
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    for number in 0..4 * era {
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: number,
                state_root: BlockHash::ZERO,
                diffs: changes(number),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = writer.manifest().clone();
    let eras: Vec<_> = manifest
        .files
        .iter()
        .map(|file| {
            leani_retro_bal::EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1)
                .expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let listed = |stem: &str, kind, first: usize, last: usize| {
        let compacted = leani_retro_bal::compact_eras(&eras[first..=last], kind, &periods, stem)
            .expect("compact");
        let last_block = manifest.files[last].last_block;
        leani_retro_bal::ManifestFile {
            name: compacted.name,
            first_block: manifest.files[first].first_block,
            last_block,
            last_hash: B256::from(hash(last_block).0),
            bytes: compacted.bytes,
            root: compacted.root,
            content_root: Some(compacted.content_root),
            sidecar: compacted.sidecar,
            reads: None,
        }
    };
    let base = listed(
        "mainnet-base-00001",
        leani_retro_bal::Compaction::Base,
        0,
        1,
    );
    let period = listed(
        "mainnet-period-00002-00003",
        leani_retro_bal::Compaction::Period,
        2,
        3,
    );
    let listed = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        checked: vec![base.name.clone()],
        files: vec![base, period],
        address_indexes: Vec::new(),
        keys: Vec::new(),
    };
    std::fs::write(
        periods.join(PERIODS_MANIFEST),
        serde_json::to_vec(&listed).expect("json"),
    )
    .expect("manifest");
    let archive = Archive::open_with_periods(&corpus, &periods).expect("archive");
    Storages {
        directory,
        archive,
        list,
        large,
    }
}

#[test]
fn whole_storage_skips_a_period_only_if_the_index_rules_out_every_era() {
    use leani_retro_bal::{Listing, ManifestFile, write_address_index};

    let fixture = storages();
    let path = fixture.directory.path();
    let corpus = path.join("corpus");
    let periods = path.join("periods");
    let mut listing = Periods::read(&periods).expect("periods");
    listing.files[1].root = B256::ZERO;
    let head = At::block(fixture.archive.head());
    let mut before = fixture.list;
    before.0[19] -= 1;
    for last in [2, 3] {
        let files = fixture.archive.corpus().files();
        let eras: Vec<_> = files[..=last]
            .iter()
            .map(|file| EraFile::open_local(&corpus, file, Listing::Corpus, 1).expect("era"))
            .collect();
        let name = format!("mainnet-addresses-00000-{last:05}.index");
        let root = write_address_index(&eras, 2, &periods.join(&name)).expect("index");
        listing.address_indexes = vec![ManifestFile {
            name,
            root: root.into(),
            first_block: 0,
            last_block: files[last].last_block,
            last_hash: files[last].last_hash,
            bytes: 0,
            content_root: None,
            sidecar: None,
            reads: None,
        }];
        let archive = Archive::new(
            Corpus::open(&corpus)
                .expect("corpus")
                .with_periods(&periods, listing.clone())
                .expect("listed"),
        );
        assert!(
            archive.whole_storage(fixture.list, head).is_err(),
            "the contract changed"
        );
        let other = archive.whole_storage(before, head);
        if last == 2 {
            assert!(other.is_err(), "the final era has no coverage");
        } else {
            let slots = other
                .expect("no changes since the base")
                .expect("small contract");
            assert_eq!(slots[&U256::from(1)], U256::from(111));
        }
    }
}

/// A contract's whole storage is each of its slots as a read of that slot
/// answers it, at a block inside an era, at the end of a period and at a
/// base's, and none of the contracts next to it. A contract of tens of
/// thousands of slots is not read whole, nor is a position within a block.
#[test]
fn a_whole_storage_is_what_reads_of_its_slots_answer() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let storages = storages();
    let (archive, list, large) = (&storages.archive, storages.list, storages.large);
    for block in [
        9,
        10,
        era + 4,
        era + 5,
        2 * era - 1,
        2 * era + 6,
        2 * era + 7,
        3 * era + 8,
        3 * era + 9,
        3 * era + 7_999,
        4 * era - 1,
    ] {
        let at = At::block(block);
        let whole = archive.whole_storage(list, at).expect("read");
        let whole = whole.unwrap_or_else(|| panic!("a small storage at block {block}"));
        assert!(whole.keys().all(|slot| *slot <= U256::from(61)), "{block}");
        for slot in 0..=62_u64 {
            let slot = U256::from(slot);
            assert_eq!(
                whole.get(&slot).copied().unwrap_or_default(),
                archive.storage(list, slot.into(), at).expect("slot").value,
                "slot {slot} at block {block}"
            );
        }
        // Too large in a file that holds the block, whatever it held at it.
        let large = archive.whole_storage(large, at).expect("read");
        assert_eq!(large, None, "block {block}");
    }
    let within = At::index(2 * era + 7, 1);
    assert_eq!(archive.whole_storage(list, within).expect("read"), None);
}

/// A reader that wants many slots of a contract reads it whole where a
/// list's reader does not: within bytes that grow with the slots wanted,
/// as each slot read alone is a walk of its own.
#[test]
fn a_storage_many_slots_are_wanted_of_is_whole_within_their_bytes() {
    let era = leani_retro_bal::BLOCKS_PER_ERA;
    let storages = storages();
    let (archive, list, large) = (&storages.archive, storages.list, storages.large);
    let at = At::block(3 * era + 9);
    let wanted = |address, slots| archive.whole_storage_for(address, at, slots).expect("read");
    assert_eq!(wanted(large, 32), None, "megabytes for 32 slots");
    assert_eq!(wanted(list, 0), None);
    assert!(
        crate::without_waiting(|| archive.corpus().file(3)).is_err(),
        "the base alone exceeds the budget without opening the latest era"
    );
    let whole = wanted(large, 4_096).expect("within the bytes of 4,096 slots");
    assert_eq!(whole.len(), 40_000);
    for slot in [0, 1, 777, 39_999, 40_000_u64] {
        let slot = U256::from(slot);
        assert_eq!(
            whole.get(&slot).copied().unwrap_or_default(),
            archive.storage(large, slot.into(), at).expect("slot").value,
            "slot {slot}"
        );
    }
    assert_eq!(
        wanted(list, 32),
        archive.whole_storage(list, at).expect("read")
    );
    let within = At::index(3 * era + 9, 1);
    let read = archive.whole_storage_for(large, within, 4_096);
    assert_eq!(read.expect("read"), None);
}

#[test]
fn activity_lists_an_addresss_changes_in_block_order() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let activity = archive
        .activity(EOA, 0, LAST, 100, &Stop::default())
        .expect("activity");
    assert_eq!(
        activity
            .iter()
            .map(|activity| (activity.block, activity.index))
            .collect::<Vec<_>>(),
        [(0, 0), (5, 1), (5, 1), (12, 2), (12, 2), (20, 3)]
    );
    assert_eq!(activity[1].changed, Changed::Balance(U256::from(90)));
    assert_eq!(activity[2].changed, Changed::Nonce(1));
    assert_eq!(
        archive
            .activity(EOA, 6, 19, 100, &Stop::default())
            .expect("range")
            .len(),
        2
    );
    for limit in 1..activity.len() {
        assert_eq!(
            archive
                .activity(EOA, 0, LAST, limit, &Stop::default())
                .expect("limit"),
            activity[..limit],
            "the first {limit}"
        );
    }
}

/// A key's changes over a range, in block order with their block access
/// indexes.
#[test]
fn changes_list_a_keys_changes_in_a_range() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let slot = Field::Storage(U256::from(1).to_be_bytes());
    let listed = |field, from, to, limit| -> Vec<(u64, u64, ChangeValue)> {
        archive
            .changes(CONTRACT, field, from, to, limit, &Stop::default())
            .expect("changes")
            .into_iter()
            .map(|change| (change.block, change.index, change.value))
            .collect()
    };
    let word = |value: u64| ChangeValue::Word(U256::from(value).to_be_bytes());
    assert_eq!(
        listed(slot, 0, LAST, usize::MAX),
        [(3, 1, word(7)), (14, 1, word(9)), (22, 2, word(0))]
    );
    assert_eq!(listed(slot, 4, 21, usize::MAX), [(14, 1, word(9))]);
    assert_eq!(listed(slot, 0, LAST, 2).len(), 2);
    assert_eq!(
        listed(Field::Code, 0, LAST, usize::MAX),
        [
            (3, 1, ChangeValue::Code(Bytes::from_static(&CODE))),
            (22, 2, ChangeValue::Code(Bytes::new()))
        ]
    );
    assert!(listed(Field::Balance, 0, LAST, usize::MAX).is_empty());
    assert!(matches!(
        archive.changes(CONTRACT, slot, 0, LAST + 1, usize::MAX, &Stop::default()),
        Err(ArchiveError::PastHead { .. })
    ));
    let stopped = Stop::default();
    stopped.stop();
    for stop in [Stop::at(Some(std::time::Instant::now())), stopped] {
        assert!(
            archive
                .changes(CONTRACT, slot, 0, LAST, 0, &stop)
                .expect("no file is needed for zero changes")
                .is_empty()
        );
        assert!(
            matches!(
                archive.changes(CONTRACT, slot, 0, LAST, usize::MAX, &stop),
                Err(ArchiveError::Deadline)
            ),
            "a read past its deadline, or stopped, stops before its next files"
        );
        assert!(matches!(
            archive.activity(EOA, 0, LAST, usize::MAX, &stop),
            Err(ArchiveError::Deadline)
        ));
    }
}

/// A key's changes and an address's activity read across many files stop
/// at the limit without reading the files after it.
#[test]
fn reads_stop_at_the_limit_before_later_files() {
    use leani_retro_bal::BLOCKS_PER_ERA;

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let era = BLOCKS_PER_ERA;
    let changed = [5, 7, era + 1, 2 * era + 1];
    for number in 0..=2 * era + 10 {
        let diffs = if changed.contains(&number) {
            let mut account = AccountChanges::new(EOA);
            account.balance_changes = vec![balance(1, number)];
            vec![StateDiff::retro_account(account, &[])]
        } else {
            Vec::new()
        };
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = leani_retro_bal::Manifest::read(&corpus)
        .expect("manifest")
        .expect("corpus");
    // The last era's file cannot be read: a read that opens it fails.
    let unreadable = manifest.files[2].name.clone();
    let files = corpus.clone();
    let opener: Box<Opener> = Box::new(move |name| {
        if name == unreadable {
            return Err(std::io::Error::other("unreadable"));
        }
        let file: std::sync::Arc<dyn RangeRead> =
            std::sync::Arc::new(std::fs::File::open(files.join(name))?);
        Ok(file)
    });
    let opener = std::sync::Arc::new(opener);
    // One file at a time, as from disk, and many at once, as over the
    // network: a file read alongside is needed only past the limit.
    for prefetch in [1, 32] {
        let opener = opener.clone();
        let archive = Archive::new(
            Corpus::with_manifest(
                manifest.clone(),
                corpus.clone(),
                Box::new(move |name| opener(name)),
            )
            .expect("corpus")
            .with_prefetch(prefetch),
        );
        let to = 2 * era + 10;
        let key_changes = |limit| {
            archive
                .changes(EOA, Field::Balance, 0, to, limit, &Stop::default())
                .map(|found| found.iter().map(|change| change.block).collect::<Vec<_>>())
        };
        let activity = |limit| {
            archive
                .activity(EOA, 0, to, limit, &Stop::default())
                .map(|found| {
                    found
                        .iter()
                        .map(|activity| activity.block)
                        .collect::<Vec<_>>()
                })
        };
        for (what, read) in [
            (
                "changes",
                &key_changes as &dyn Fn(usize) -> Result<Vec<u64>, ArchiveError>,
            ),
            ("activity", &activity),
        ] {
            let blocks = read(3).expect("three changes from the first two files");
            assert_eq!(blocks, changed[..3], "{what}, prefetch {prefetch}");
            let error = read(4).expect_err("the fourth change is in the unreadable file");
            assert!(error.to_string().contains("unreadable"), "{what}: {error}");
        }
    }
}

/// A walk asks ahead for the filter chunks of the files it has open, which
/// takes no thread, and reads each itself when it comes to its file.
#[test]
#[allow(clippy::too_many_lines)]
fn a_walk_asks_ahead_for_its_filters_and_reads_them_itself() {
    use std::{
        sync::{Arc, Mutex},
        thread::ThreadId,
    };

    use leani_retro_bal::BLOCKS_PER_ERA;

    /// The ranges asked for ahead, and the ranges read with the thread that
    /// read each.
    #[derive(Debug, Default)]
    struct Log {
        ahead: Mutex<Vec<(u64, usize)>>,
        reads: Mutex<Vec<(u64, usize, ThreadId)>>,
    }
    /// A file read as over the network: a read that may not wait fails.
    #[derive(Debug)]
    struct Logged(std::fs::File, Arc<Log>);
    impl RangeRead for Logged {
        fn size(&self) -> std::io::Result<u64> {
            RangeRead::size(&self.0)
        }
        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            if !crate::waits() {
                return Err(crate::would_wait());
            }
            let read = (offset, buffer.len(), std::thread::current().id());
            self.1.reads.lock().expect("reads").push(read);
            RangeRead::read_exact_at(&self.0, buffer, offset)
        }
        fn read_ahead(&self, offset: u64, length: usize) -> bool {
            self.1.ahead.lock().expect("ahead").push((offset, length));
            true
        }
    }
    // Each era changes accounts enough for a key filter of several chunks,
    // so a key's chunk is mostly one no read before it took.
    const ACCOUNTS: u64 = 16_000;
    let account = |n: u64| Address::left_padding_from(&(n + 1).to_be_bytes());
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let last = 2 * BLOCKS_PER_ERA + 10;
    for number in 0..=last {
        let diffs = if number % BLOCKS_PER_ERA == 1 {
            (0..ACCOUNTS)
                .map(|n| {
                    let mut changed = AccountChanges::new(account(n));
                    changed.balance_changes = vec![balance(1, number)];
                    StateDiff::retro_account(changed, &[])
                })
                .collect()
        } else {
            Vec::new()
        };
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = leani_retro_bal::Manifest::read(&corpus)
        .expect("manifest")
        .expect("corpus");
    let (log, files) = (Arc::new(Log::default()), corpus.clone());
    let logged = log.clone();
    let archive = Archive::new(
        Corpus::with_manifest(
            manifest,
            corpus,
            Box::new(move |name| {
                let file = std::fs::File::open(files.join(name))?;
                Ok(Arc::new(Logged(file, logged.clone())) as Arc<dyn RangeRead>)
            }),
        )
        .expect("corpus")
        .with_prefetch(32),
    );
    // The accounts read never change: a walk crosses every file's filter.
    // The first opens the files and keeps their filters' chunk hashes.
    let read = |n: u64| {
        archive
            .balance(account(ACCOUNTS + n), At::block(last))
            .expect("read");
    };
    read(0);
    // A read that may not wait asks for nothing ahead, nor does one whose
    // job stopped.
    let stopped = Stop::at(None);
    stopped.stop();
    for n in 64..128 {
        let key = account(ACCOUNTS + n);
        let _ = archive.from_memory(|| archive.balance(key, At::block(last)));
        let _ = stopped.enter(|| archive.balance(key, At::block(last)));
    }
    assert_eq!(*log.ahead.lock().expect("ahead"), []);

    let (ahead, reads) = (1..64)
        .find_map(|n| {
            log.reads.lock().expect("reads").clear();
            read(n);
            let ahead = std::mem::take(&mut *log.ahead.lock().expect("ahead"));
            (!ahead.is_empty()).then(|| (ahead, log.reads.lock().expect("reads").clone()))
        })
        .expect("a key whose filter chunks no read took before");

    let here = std::thread::current().id();
    for (offset, length) in ahead {
        assert!(reads.contains(&(offset, length, here)), "read by the walk");
    }
    assert!(reads.iter().all(|(_, _, thread)| *thread == here));
}

fn networked_archive(
    corpus: std::path::PathBuf,
) -> (Archive, impl Fn() -> Vec<(bool, std::thread::ThreadId)>) {
    use std::{
        sync::{Arc, Mutex},
        thread::ThreadId,
    };

    /// A file read as over the network: a read that may not wait fails.
    /// Each read is noted with whether it may wait and its thread.
    #[derive(Debug)]
    struct Networked(std::fs::File, Arc<Mutex<Vec<(bool, ThreadId)>>>);
    impl RangeRead for Networked {
        fn size(&self) -> std::io::Result<u64> {
            RangeRead::size(&self.0)
        }
        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            let waits = crate::waits();
            self.1
                .lock()
                .expect("reads")
                .push((waits, std::thread::current().id()));
            if !waits {
                return Err(crate::would_wait());
            }
            RangeRead::read_exact_at(&self.0, buffer, offset)
        }
    }
    let manifest = leani_retro_bal::Manifest::read(&corpus)
        .expect("manifest")
        .expect("corpus");
    let (reads, files) = (Arc::new(Mutex::new(Vec::new())), corpus.clone());
    let noted = reads.clone();
    let networked = Archive::new(
        Corpus::with_manifest(
            manifest,
            corpus,
            Box::new(move |name| {
                let file = std::fs::File::open(files.join(name))?;
                Ok(Arc::new(Networked(file, noted.clone())) as Arc<dyn RangeRead>)
            }),
        )
        .expect("corpus")
        .with_prefetch(32),
    );
    (networked, move || {
        std::mem::take(&mut *reads.lock().expect("reads"))
    })
}

#[test]
fn a_storage_window_keeps_the_cached_prefix_before_a_cold_unit() {
    let directory = tempfile::tempdir().expect("directory");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let word = |n: u64, i: u64| U256::MAX - U256::from(n * 3 + i);
    for number in 0..=255 {
        let mut frame = block(number);
        let mut account = AccountChanges::new(CONTRACT);
        account.storage_changes = vec![SlotChanges::new(
            U256::ZERO,
            (1..=3)
                .map(|i| StorageChange::new(BlockAccessIndex(i), word(number, i)))
                .collect(),
        )];
        frame.diffs = vec![StateDiff::retro_account(account, &[])];
        writer.push(&frame).expect("push");
    }
    writer.flush().expect("flush");
    let (remote, reads) = networked_archive(corpus);
    remote
        .storage(CONTRACT, B256::ZERO, At::block(1))
        .expect("warm first unit");
    reads();
    let window = remote
        .storage_window(CONTRACT, B256::ZERO, 1, 255)
        .expect("window");
    let attempts = reads();
    assert!(!attempts.is_empty(), "the second unit must be cold");
    assert!(
        attempts.iter().all(|(waits, _)| !waits),
        "no extra network reads"
    );
    assert!(
        (2..255).contains(&window.last()),
        "last block {}",
        window.last()
    );
    for block in 1..=window.last() {
        assert_eq!(window.get(block), Some(word(block, 3)));
    }
    assert_eq!(window.get(window.last() + 1), None);
}

/// An account's fields are first read without waiting, by the caller: what
/// memory holds of an archive read over the network answers so, and takes
/// no thread. An archive of local files is not read so.
#[test]
fn an_account_memory_holds_is_read_without_waiting() {
    let directory = tempfile::tempdir().expect("tempdir");
    let local = archive(directory.path());
    let (networked, noted) = networked_archive(directory.path().join("corpus"));
    let at = At::block(LAST);
    let account = local.account_with_code(EOA, at).expect("local");
    let here = std::thread::current().id();

    assert_eq!(
        networked.from_memory(|| networked.account_with_code(EOA, at)),
        None
    );
    assert_eq!(noted(), [], "a file no read opened is not read");
    for file in 0..networked.corpus().files().len() {
        networked.corpus().file(file).expect("opens");
    }
    noted();
    assert_eq!(
        networked.account_with_code(EOA, at).expect("networked"),
        account
    );
    assert_eq!(
        noted().first(),
        Some(&(false, here)),
        "first without waiting"
    );
    assert_eq!(
        networked.from_memory(|| networked.account_with_code(EOA, at)),
        Some(account.clone())
    );
    assert_eq!(noted(), [], "memory answers");
    let window = networked.account_window(EOA, 4, u64::MAX).expect("window");
    assert_eq!(window.last(), LAST);
    for block in 4..=LAST {
        assert_eq!(
            window.get(block),
            Some(local.account(EOA, At::block(block)).expect("local").value)
        );
    }
    assert_eq!(noted(), [], "no speculative network reads");
    assert_eq!(local.from_memory(|| local.account_with_code(EOA, at)), None);
}

/// An index bundle answers what opening a file reads, so a file whose
/// network fails opens from the bundle alone; reads past it still go to the
/// file.
#[test]
fn an_index_bundle_answers_what_opening_a_file_reads() {
    #[derive(Debug)]
    struct Unreachable;
    impl RangeRead for Unreachable {
        fn size(&self) -> std::io::Result<u64> {
            Err(std::io::Error::other("unreachable"))
        }
        fn read_exact_at(&self, _: &mut [u8], _: u64) -> std::io::Result<()> {
            Err(std::io::Error::other("unreachable"))
        }
    }
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let corpus = directory.path().join("corpus");
    let listed = archive.corpus().files()[0].clone();
    let path = corpus.join(&listed.name);
    let file: std::sync::Arc<dyn RangeRead> =
        std::sync::Arc::new(std::fs::File::open(&path).expect("open"));
    let era = EraFile::open_range(file.clone(), &path, &listed.root).expect("era");
    let bundle_path = directory.path().join("index.bundle");
    write_bundle(
        &[(listed.name.clone(), file, era.index_ranges())],
        &bundle_path,
    )
    .expect("bundle");
    let bundle = Bundle::read(&bundle_path).expect("read");

    let offline = bundle.overlay(&listed.name, std::sync::Arc::new(Unreachable));
    let opened = EraFile::open_range(offline, &path, &listed.root).expect("opens from the bundle");
    let cache = RecordCache::new(1 << 20);
    let account = leani_primitives::Address::new(EOA.into_array());
    assert!(
        opened.changes(&account, Field::Balance, &cache).is_err(),
        "a key's units come from the file"
    );
    let mut cut = std::fs::read(&bundle_path).expect("bytes");
    cut.pop();
    std::fs::write(&bundle_path, cut).expect("write");
    assert!(Bundle::read(&bundle_path).is_err());
}

/// A range an index bundle holds is not asked of its file ahead; one the
/// bundle holds less than is.
#[test]
fn an_index_bundle_asks_its_file_ahead_only_for_what_it_lacks() {
    #[derive(Debug, Default)]
    struct Asked(std::sync::Mutex<Vec<(u64, usize)>>);
    impl RangeRead for Asked {
        fn size(&self) -> std::io::Result<u64> {
            Err(std::io::Error::other("unreachable"))
        }
        fn read_exact_at(&self, _: &mut [u8], _: u64) -> std::io::Result<()> {
            Err(std::io::Error::other("unreachable"))
        }
        fn read_ahead(&self, offset: u64, length: usize) -> bool {
            self.0.lock().expect("asked").push((offset, length));
            true
        }
    }
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let listed = archive.corpus().files()[0].clone();
    let path = directory.path().join("corpus").join(&listed.name);
    let file: std::sync::Arc<dyn RangeRead> =
        std::sync::Arc::new(std::fs::File::open(&path).expect("open"));
    let ranges = EraFile::open_range(file.clone(), &path, &listed.root)
        .expect("era")
        .index_ranges();
    let (start, bytes) = ranges[0];
    let held = usize::try_from(bytes).expect("bytes");
    let bundle_path = directory.path().join("index.bundle");
    write_bundle(&[(listed.name.clone(), file, ranges)], &bundle_path).expect("bundle");
    let asked = std::sync::Arc::new(Asked::default());
    let overlay = Bundle::read(&bundle_path)
        .expect("read")
        .overlay(&listed.name, asked.clone());

    assert!(overlay.read_ahead(start, held));
    assert_eq!(*asked.0.lock().expect("asked"), []);
    let mut bytes = vec![0; held];
    let unwaited = crate::without_waiting(|| overlay.read_exact_at(&mut bytes, start));
    assert_eq!(
        unwaited.expect_err("a read of the disk").kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert!(overlay.read_ahead(start, held + 1));
    assert_eq!(*asked.0.lock().expect("asked"), [(start, held + 1)]);
}

/// A key's reads check the file's key filter first: a file whose filter
/// rules the key out is not read past it, which over the network saves an
/// index page and a unit per file a read crosses.
#[test]
fn a_file_whose_key_filter_rules_the_key_out_is_not_read() {
    #[derive(Debug)]
    struct Unreachable;
    impl RangeRead for Unreachable {
        fn size(&self) -> std::io::Result<u64> {
            Err(std::io::Error::other("unreachable"))
        }
        fn read_exact_at(&self, _: &mut [u8], _: u64) -> std::io::Result<()> {
            Err(std::io::Error::other("unreachable"))
        }
    }
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let corpus = directory.path().join("corpus");
    let listed = archive.corpus().files()[0].clone();
    let path = corpus.join(&listed.name);
    let file: std::sync::Arc<dyn RangeRead> =
        std::sync::Arc::new(std::fs::File::open(&path).expect("open"));
    let ranges = EraFile::open_range(file.clone(), &path, &listed.root)
        .expect("era")
        .index_ranges();
    let bundle_path = directory.path().join("index.bundle");
    write_bundle(&[(listed.name.clone(), file, ranges)], &bundle_path).expect("bundle");
    let bundle = Bundle::read(&bundle_path).expect("read");
    let sidecar = listed.sidecar.as_ref().expect("sidecar");
    let sidecar_path = corpus.join(&sidecar.name);
    // Only the bundle's ranges of the file can be read, and the sidecar.
    let era = EraFile::open_range(
        bundle.overlay(&listed.name, std::sync::Arc::new(Unreachable)),
        &path,
        &listed.root,
    )
    .expect("opens from the bundle")
    .with_sidecar(
        std::sync::Arc::new(std::fs::File::open(&sidecar_path).expect("sidecar")),
        &sidecar_path,
        &sidecar.root,
    )
    .expect("with its sidecar");
    let cache = RecordCache::new(1 << 20);
    let absent = leani_primitives::Address::new(Address::repeat_byte(0xbb).into_array());
    assert_eq!(
        era.last_change(&absent, Field::Balance, LAST, None, &cache)
            .expect("ruled out by the filter"),
        None
    );
    assert_eq!(
        era.changes_between(&absent, Field::Balance, 0, LAST, &cache)
            .expect("ruled out by the filter"),
        Vec::new()
    );
    let held = leani_primitives::Address::new(EOA.into_array());
    assert!(
        era.last_change(&held, Field::Balance, LAST, None, &cache)
            .is_err(),
        "a key the filter may hold is read from the file"
    );
}

/// A bundle range that does not hash as its file says is forgotten with
/// the file's copy, so the next read takes it from the file: a damaged or
/// stale bundle costs a read, not the file.
#[test]
fn a_bundle_range_that_fails_its_check_is_read_from_the_file() {
    let directory = tempfile::tempdir().expect("tempdir");
    let archive = archive(directory.path());
    let corpus = directory.path().join("corpus");
    let listed = archive.corpus().files()[0].clone();
    let path = corpus.join(&listed.name);
    let file: std::sync::Arc<dyn RangeRead> =
        std::sync::Arc::new(std::fs::File::open(&path).expect("open"));
    let era = EraFile::open_range(file.clone(), &path, &listed.root).expect("era");
    let bundle_path = directory.path().join("index.bundle");
    write_bundle(
        &[(listed.name.clone(), file.clone(), era.index_ranges())],
        &bundle_path,
    )
    .expect("bundle");
    let mut bytes = std::fs::read(&bundle_path).expect("bytes");
    // The bundle's last byte is the file's: the footer's own length.
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&bundle_path, bytes).expect("write");
    let bundle = Bundle::read(&bundle_path).expect("read");
    let opened = EraFile::open_range(bundle.overlay(&listed.name, file), &path, &listed.root)
        .expect("opens from the file");
    assert_eq!(opened.content_root(), era.content_root());
}

/// Activity read file by file and read many files at once, as a corpus
/// read over the network is, comes out the same and in block order.
#[test]
fn activity_read_many_files_at_once_comes_out_in_order() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let changed = [5, 100, 8_195, 8_199, 16_390];
    for number in 0..=16_400 {
        let diffs = if changed.contains(&number) {
            let mut account = AccountChanges::new(EOA);
            account.balance_changes = vec![balance(1, number)];
            vec![StateDiff::retro_account(account, &[])]
        } else {
            Vec::new()
        };
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let open = |prefetch| {
        Archive::new(
            Corpus::open(&corpus)
                .expect("corpus")
                .with_prefetch(prefetch),
        )
    };
    let blocks = |archive: &Archive, limit| -> Vec<u64> {
        archive
            .activity(EOA, 0, 16_400, limit, &Stop::default())
            .expect("activity")
            .iter()
            .map(|activity| activity.block)
            .collect()
    };
    assert_eq!(blocks(&open(1), usize::MAX), changed);
    assert_eq!(blocks(&open(2), usize::MAX), changed);
    assert_eq!(blocks(&open(2), 3), changed[..3]);
}

/// An address's activity and its keys' changes read the eras an address
/// index lists for it and none other it covers, and the eras after the
/// index by their filters.
#[test]
#[allow(clippy::too_many_lines)]
fn activity_and_changes_read_only_the_eras_an_address_index_lists() {
    use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestFile, write_address_index};

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let era = BLOCKS_PER_ERA;
    // Eras 0 and 2 change the EOA, era 1 the contract only, and era 3, past
    // the index, the EOA again.
    let changed = [5, 2 * era + 7, 3 * era + 1];
    for number in 0..=3 * era + 10 {
        let mut diffs = Vec::new();
        if number == era + 3 {
            let mut contract = AccountChanges::new(CONTRACT);
            contract.balance_changes = vec![balance(1, 1)];
            diffs.push(StateDiff::retro_account(contract, &[]));
        }
        if changed.contains(&number) {
            let mut account = AccountChanges::new(EOA);
            account.balance_changes = vec![balance(1, number)];
            diffs.push(StateDiff::retro_account(account, &[]));
        }
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = Manifest::read(&corpus).expect("manifest").expect("corpus");
    let eras: Vec<EraFile> = manifest.files[..3]
        .iter()
        .map(|file| {
            EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    // The index in two segments: eras 0 and 1, then era 2.
    let segment = |first: usize, last: usize| {
        let name = format!("mainnet-addresses-{first:05}-{last:05}.index");
        let root =
            write_address_index(&eras[first..=last], 2, &periods.join(&name)).expect("index");
        let last_block = (last as u64 + 1) * era - 1;
        ManifestFile {
            name,
            first_block: first as u64 * era,
            last_block,
            last_hash: B256::from(hash(last_block).0),
            bytes: 0,
            root: root.into(),
            content_root: None,
            sidecar: None,
            reads: None,
        }
    };
    let index = vec![segment(0, 1), segment(2, 2)];
    // Era 1's file cannot be read, so a read that opens it fails.
    let open = |address_indexes: Vec<ManifestFile>| {
        let unreadable = manifest.files[1].name.clone();
        let files = corpus.clone();
        let opener: Box<Opener> = Box::new(move |name| {
            if name == unreadable {
                return Err(std::io::Error::other("unreadable"));
            }
            let file: std::sync::Arc<dyn RangeRead> =
                std::sync::Arc::new(std::fs::File::open(files.join(name))?);
            Ok(file)
        });
        let listed = Periods {
            format: PERIODS_FORMAT.to_owned(),
            chain_id: 1,
            sequence: 0,
            piece_bytes: None,
            files: Vec::new(),
            address_indexes,
            keys: Vec::new(),
            checked: Vec::new(),
        };
        Corpus::with_manifest(manifest.clone(), corpus.clone(), opener)
            .expect("corpus")
            .with_periods(&periods, listed)
            .map(Archive::new)
    };
    let indexed = open(index.clone())
        .expect("periods")
        .activity(EOA, 0, 3 * era + 10, usize::MAX, &Stop::default())
        .expect("activity");
    assert_eq!(
        indexed
            .iter()
            .map(|activity| activity.block)
            .collect::<Vec<_>>(),
        changed
    );
    for (broken, from, to, expected) in [
        (0, 2 * era, 3 * era + 10, &changed[1..]),
        (1, 0, era, &changed[..1]),
    ] {
        let mut partial = index.clone();
        partial[broken].root = B256::ZERO;
        let archive = open(partial).expect("periods");
        let blocks = archive
            .changes(EOA, Field::Balance, from, to, usize::MAX, &Stop::default())
            .expect("a range outside the broken segment");
        assert_eq!(
            blocks.iter().map(|item| item.block).collect::<Vec<_>>(),
            expected
        );
        assert!(
            archive
                .activity(EOA, 0, 3 * era + 10, usize::MAX, &Stop::default())
                .is_err()
        );
    }
    let error = open(Vec::new())
        .expect("periods")
        .activity(EOA, 0, 3 * era + 10, usize::MAX, &Stop::default())
        .expect_err("era 1 is read by its filter");
    assert!(error.to_string().contains("unreadable"), "{error}");
    let balances = open(index.clone())
        .expect("periods")
        .changes(
            EOA,
            Field::Balance,
            0,
            3 * era + 10,
            usize::MAX,
            &Stop::default(),
        )
        .expect("changes");
    assert_eq!(
        balances
            .iter()
            .map(|change| change.block)
            .collect::<Vec<_>>(),
        changed
    );
    assert!(
        open(Vec::new())
            .expect("periods")
            .changes(
                EOA,
                Field::Balance,
                0,
                3 * era + 10,
                usize::MAX,
                &Stop::default()
            )
            .is_err(),
        "without the index, era 1 is read by its filter"
    );

    // An index whose file is gone, as one a newer release replaced, costs
    // the reads it saved: every era is read by its filter again.
    let error = open(vec![index[1].clone()])
        .expect_err("a segment that does not follow the corpus's first file")
        .to_string();
    assert!(error.contains("do not follow each other"), "{error}");
    std::fs::remove_file(periods.join(&index[1].name)).expect("remove");
    let error = open(index)
        .expect("periods")
        .activity(EOA, 0, 3 * era + 10, usize::MAX, &Stop::default())
        .expect_err("era 1 is read by its filter");
    assert!(error.to_string().contains("unreadable"), "{error}");
}

/// A key's read inside the eras a key index covers opens the eras the index
/// lists for the key and none other it covers, also when it asks the files
/// of its walk ahead, and reads the eras after the index by their filters.
/// An index of other eras than the corpus files it is listed for is refused.
#[test]
#[allow(clippy::too_many_lines)]
fn a_keys_read_opens_only_the_eras_a_key_index_lists() {
    use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestFile, write_key_index};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let era = BLOCKS_PER_ERA;
    // Eras 0 and 2 change the EOA's balance, era 1 the contract's only, and
    // era 3, past the index, the EOA's again.
    let changed = [5, 2 * era + 7, 3 * era + 1];
    for number in 0..=3 * era + 10 {
        let mut diffs = Vec::new();
        if number == era + 3 {
            let mut contract = AccountChanges::new(CONTRACT);
            contract.balance_changes = vec![balance(1, 1)];
            diffs.push(StateDiff::retro_account(contract, &[]));
        }
        if changed.contains(&number) {
            let mut account = AccountChanges::new(EOA);
            account.balance_changes = vec![balance(1, number)];
            diffs.push(StateDiff::retro_account(account, &[]));
        }
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = Manifest::read(&corpus).expect("manifest").expect("corpus");
    let eras: Vec<EraFile> = manifest.files[..3]
        .iter()
        .map(|file| {
            EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let name = "mainnet-keys-00000-00002.index";
    let root = write_key_index(&eras, 2, &periods.join(name)).expect("index");
    let index = |last_block| ManifestFile {
        name: name.to_owned(),
        first_block: 0,
        last_block,
        last_hash: B256::from(hash(last_block).0),
        bytes: 0,
        root: root.into(),
        content_root: None,
        sidecar: None,
        reads: None,
    };
    // Era 1's file cannot be read, so a read that opens it fails.
    let attempts = Arc::new(AtomicUsize::new(0));
    let open = |keys: Vec<ManifestFile>| {
        let unreadable = manifest.files[1].name.clone();
        let (files, attempts) = (corpus.clone(), attempts.clone());
        let opener: Box<Opener> = Box::new(move |name| {
            if name == unreadable {
                attempts.fetch_add(1, Ordering::Relaxed);
                return Err(std::io::Error::other("unreadable"));
            }
            let file: Arc<dyn RangeRead> = Arc::new(std::fs::File::open(files.join(name))?);
            Ok(file)
        });
        let listed = Periods {
            format: PERIODS_FORMAT.to_owned(),
            chain_id: 1,
            sequence: 0,
            piece_bytes: None,
            files: Vec::new(),
            address_indexes: Vec::new(),
            keys,
            checked: Vec::new(),
        };
        Corpus::with_manifest(manifest.clone(), corpus.clone(), opener)
            .expect("corpus")
            .with_periods(&periods, listed)
            .map(|corpus| Archive::new(corpus.with_prefetch(8)))
    };
    let indexed = open(vec![index(3 * era - 1)]).expect("periods");
    let balance_at = |block| indexed.balance(EOA, At::block(block)).expect("balance");
    assert_eq!(
        balance_at(2 * era + 3),
        Read {
            value: U256::from(5),
            source: Source::Change { block: 5, index: 1 }
        },
        "era 2 changes it after the block, era 0 before"
    );
    assert_eq!(balance_at(2 * era + 7).value, U256::from(2 * era + 7));
    assert_eq!(balance_at(3 * era + 5).value, U256::from(3 * era + 1));
    let nonce = indexed.nonce(EOA, At::block(3 * era + 5)).expect("nonce");
    assert_eq!(nonce.value, 0, "a key no era changes");
    assert_eq!(
        attempts.load(Ordering::Relaxed),
        0,
        "era 1 holds none of them"
    );
    let error = indexed
        .balance(CONTRACT, At::block(2 * era + 3))
        .expect_err("era 1 changes the contract's balance");
    assert!(error.to_string().contains("unreadable"), "{error}");
    let error = open(Vec::new())
        .expect("periods")
        .balance(EOA, At::block(2 * era + 3))
        .expect_err("without the index, era 1 is read by its filter");
    assert!(error.to_string().contains("unreadable"), "{error}");

    let error = open(vec![index(2 * era - 1)])
        .expect("periods")
        .balance(EOA, At::block(era + 3))
        .expect_err("an index of three eras listed for two")
        .to_string();
    assert!(error.contains("other era files than"), "{error}");
    let error = open(vec![index(2 * era + 5)])
        .expect_err("an index that ends inside a file")
        .to_string();
    assert!(
        error.contains("does not span whole corpus files"),
        "{error}"
    );

    // An index whose file is gone, as one a newer release replaced, costs
    // the lookups it saved: its eras are read by their filters again.
    std::fs::remove_file(periods.join(name)).expect("remove");
    let gone = open(vec![index(3 * era - 1)]).expect("periods");
    let error = gone
        .balance(EOA, At::block(2 * era + 3))
        .expect_err("era 1 is read by its filter");
    assert!(error.to_string().contains("unreadable"), "{error}");
}

#[derive(Debug)]
pub(crate) struct SwitchableFile {
    pub(crate) file: std::fs::File,
    pub(crate) offline: Arc<std::sync::atomic::AtomicBool>,
}

impl RangeRead for SwitchableFile {
    fn size(&self) -> std::io::Result<u64> {
        self.file.size()
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        if self.offline.load(std::sync::atomic::Ordering::Acquire) {
            return Err(std::io::Error::other("remote offline"));
        }
        self.file.read_exact_at(buffer, offset)
    }
}

/// The archive in `corpus_dir` with the packs it keeps there, read as a remote
/// one through `cache`; its reads fail while `offline` says so.
pub(crate) fn open_switchable_archive(
    corpus_dir: &Path,
    offline: Arc<std::sync::atomic::AtomicBool>,
    cache: Arc<DiskCache>,
) -> Archive {
    let manifest = leani_retro_bal::Manifest::read(corpus_dir)
        .expect("read manifest")
        .expect("manifest");
    let mut roots: HashMap<String, B256> = HashMap::new();
    for file in &manifest.files {
        roots.insert(file.name.clone(), file.root);
        if let Some(sidecar) = &file.sidecar {
            roots.insert(sidecar.name.clone(), sidecar.root);
        }
        if let Some(reads) = &file.reads {
            roots.insert(reads.name.clone(), reads.root);
        }
    }
    let packs_dir = corpus_dir.join(PACKS_DIRECTORY);
    let packs = (packs_dir.join(PACKS_MANIFEST).is_file())
        .then(|| Packs::read(&packs_dir).expect("read packs"));
    let listed = packs.iter().flat_map(|packs| &packs.files);
    roots.extend(listed.map(|pack| (pack.name.clone(), pack.root)));
    let opener = move |dir: &Path| -> Box<Opener> {
        let (dir, roots) = (dir.to_owned(), roots.clone());
        let (offline, cache) = (offline.clone(), cache.clone());
        Box::new(move |name| {
            let file = std::fs::File::open(dir.join(name))?;
            let root = roots
                .get(name)
                .copied()
                .ok_or_else(|| std::io::Error::other("unknown file"))?;
            let remote: Arc<dyn RangeRead> = Arc::new(SwitchableFile {
                file,
                offline: offline.clone(),
            });
            Ok(if Path::new(name).extension() == Some("pack".as_ref()) {
                cache.wrap_pack(root, remote)
            } else {
                cache.wrap(root, remote)
            })
        })
    };
    let corpus =
        Corpus::with_manifest(manifest, corpus_dir.to_owned(), opener(corpus_dir)).expect("corpus");
    match packs {
        Some(packs) => {
            let opener = opener(&packs_dir);
            let packs = PackSet::new(packs, &corpus, packs_dir, opener, |_| false, Arc::default());
            Archive::new(corpus).with_packs(Some(packs.expect("packs")))
        }
        None => Archive::new(corpus),
    }
}

#[test]
fn read_ahead_does_not_fetch_cold_units_with_a_serial_mirror() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let corpus = tempfile::tempdir().expect("corpus");
    let cache_dir = tempfile::tempdir().expect("cache");
    let mut writer = CorpusWriter::open(
        corpus.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    for number in 0..3 {
        let mut account = AccountChanges::new(CONTRACT);
        // Each block's writes fill a separate unit of the same storage key.
        let changes = (1..=1_000)
            .map(|i| {
                StorageChange::new(
                    BlockAccessIndex(i),
                    U256::MAX - U256::from(number * 1_000 + i),
                )
            })
            .collect();
        account.storage_changes = vec![SlotChanges::new(U256::ZERO, changes)];
        let mut frame = block(number);
        frame.diffs = vec![StateDiff::retro_account(account, &[])];
        writer.push(&frame).expect("push");
    }
    writer.flush().expect("flush");
    let offline = Arc::new(AtomicBool::new(false));
    let cache = DiskCache::open(cache_dir.path(), 4 << 20).expect("cache");
    let archive = open_switchable_archive(corpus.path(), offline.clone(), cache);
    let window = archive
        .storage_window(CONTRACT, B256::ZERO, 0, 2)
        .expect("point");
    assert_eq!(window.get(0), Some(U256::MAX - U256::from(1_000)));
    assert_eq!(window.last(), 0, "future units should still be cold");
    offline.store(true, Ordering::Release);
    assert!(archive.storage(CONTRACT, B256::ZERO, At::block(2)).is_err());
    offline.store(false, Ordering::Release);
    assert_eq!(
        archive
            .storage(CONTRACT, B256::ZERO, At::block(2))
            .expect("later point")
            .value,
        U256::MAX - U256::from(3_000)
    );
}

/// Each release replaces the run of the era its publisher is writing with
/// a file of another root. A node that stops pinning what a release
/// replaced pins what a node that starts on that release pins, and still
/// reads an old value of its contract offline.
#[test]
fn pins_of_a_replaced_run_go_with_it() {
    use leani_retro_bal::BLOCKS_PER_ERA;
    use std::sync::atomic::{AtomicBool, Ordering};

    let offline = Arc::new(AtomicBool::new(false));
    let pin = |archive: &Archive, pinned: &HashSet<B256>| {
        archive
            .pin_contract(CONTRACT, None, pinned, &Stop::default())
            .expect("pin");
    };
    let cache_dir = tempfile::tempdir().expect("cache");
    let cache = DiskCache::open(cache_dir.path(), 64 << 20).expect("cache");
    let tracker = crate::PinTracker::new(
        crate::PinWindow::Full,
        false,
        Vec::new(),
        vec![CONTRACT],
        cache.clone(),
    );
    let mut before = None;
    for release in 0..6_u64 {
        let head = BLOCKS_PER_ERA + 200 + release * 25;
        let corpus = tempfile::tempdir().expect("corpus");
        corpus_to(corpus.path(), head);
        let archive = open_switchable_archive(corpus.path(), offline.clone(), cache.clone());
        tracker.set_syncing(archive.roots());
        let pinned = before.map_or_else(HashSet::new, |(roots, _)| roots);
        pin(&archive, &pinned);

        let alone = tempfile::tempdir().expect("alone");
        let fresh = DiskCache::open(alone.path(), 64 << 20).expect("fresh");
        pin(
            &open_switchable_archive(corpus.path(), offline.clone(), fresh.clone()),
            &HashSet::new(),
        );
        assert_eq!(
            cache.pinned_bytes(),
            fresh.pinned_bytes(),
            "after release {release}"
        );
        before = Some((archive.roots(), corpus));
    }
    let (_, corpus) = before.expect("a release");
    let old = |archive: Archive| {
        archive
            .storage(CONTRACT, B256::from(U256::from(1)), At::block(14))
            .expect("an old value")
            .value
    };
    let held = old(Archive::open(corpus.path()).expect("archive"));
    offline.store(true, Ordering::Release);
    let cached = open_switchable_archive(corpus.path(), offline.clone(), cache.clone());
    assert_eq!(old(cached), held, "offline");
}

/// Pinning a contract pre-fetches its archive ranges into the local disk
/// cache, protects them from unpinned eviction, and lets a cold Archive
/// instance answer historical and head queries even with the remote offline:
/// of an archive of era files alone, and of one with packs up to its last
/// era.
#[test]
fn pin_contract_warms_disk_cache_and_answers_offline_after_eviction() {
    for windows in [&[][..], &[(1, true)]] {
        pin_and_answer_offline(windows);
    }
}

fn pin_and_answer_offline(windows: &[(usize, bool)]) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let corpus_dir = tempfile::tempdir().expect("corpus");
    let cache_dir = tempfile::tempdir().expect("cache");
    let last = BLOCKS_PER_ERA + 15;
    corpus_to(corpus_dir.path(), last);
    if !windows.is_empty() {
        packs_of(corpus_dir.path(), None, windows);
    }

    let offline = Arc::new(AtomicBool::new(false));
    let cache = DiskCache::open(cache_dir.path(), 4 << 20).expect("cache");
    let archive = open_switchable_archive(corpus_dir.path(), offline.clone(), cache.clone());
    let stop = Stop::default();
    let report = archive
        .pin_contract(CONTRACT, None, &HashSet::new(), &stop)
        .expect("pin contract");
    assert_eq!(report.head_block, last);
    assert!(
        report.files_matched >= 2,
        "expected both eras matched: {report:?}"
    );
    assert!(
        report.units_warmed >= 2,
        "expected key units warmed: {report:?}"
    );
    assert!(cache.pinned_bytes() > 0);

    // Push unpinned bulk data into the cache to trigger eviction pressure.
    let junk = vec![0x5a_u8; 512 << 10];
    for idx in 0_u8..12 {
        cache.keep_whole(B256::repeat_byte(idx.wrapping_add(10)), &junk);
    }
    assert!(cache.bytes() <= cache.max_bytes());
    assert!(
        cache.pinned_bytes() > 0,
        "pinned ranges must survive eviction"
    );

    // Incremental pin after a pass without the second era only scans that.
    let mut pinned = archive.roots();
    pinned.remove(&archive.corpus().files()[1].root);
    let incremental = archive
        .pin_contract(CONTRACT, None, &pinned, &stop)
        .expect("incremental pin");
    assert_eq!(incremental.files_scanned, 1);

    // Index-only sampled size estimate returns non-zero bytes for both full
    // and latest windows without downloading data units.
    let est_full = archive
        .estimate_pin_bytes(CONTRACT, PinWindow::Full, 12, &stop)
        .expect("estimate full");
    let est_latest = archive
        .estimate_pin_bytes(CONTRACT, PinWindow::Latest, 12, &stop)
        .expect("estimate latest");
    assert_eq!(est_full.active_eras, 2);
    assert_eq!(est_full.sampled_eras, 2);
    assert!(est_full.estimated_total_bytes > 0);
    assert_eq!(est_latest.active_eras, 1);
    assert!(est_latest.estimated_total_bytes <= est_full.estimated_total_bytes);

    // Drop the warm Archive (clearing its in-memory RecordCache) and take the
    // remote offline. Reads for the pinned contract still succeed from DiskCache.
    drop(archive);
    offline.store(true, Ordering::Release);
    let cold_offline = open_switchable_archive(corpus_dir.path(), offline, cache);
    assert_eq!(
        cold_offline
            .storage(CONTRACT, B256::from(U256::from(1)), At::block(14))
            .expect("historical pinned storage offline")
            .value,
        U256::from(9)
    );
    assert_eq!(
        cold_offline
            .code(CONTRACT, At::block(3))
            .expect("pinned code offline")
            .value,
        Bytes::from_static(&CODE)
    );
}

/// Pinning a proxy contract discovers and caches its EIP-1967 and EIP-1167
/// implementations (ignoring EOA admins), while pinning an EOA warms its
/// owner-attributed token balance storage slots so both answer offline, with
/// packs and without.
#[test]
fn pin_contract_discovers_proxies_and_warms_eoa_owned_slots() {
    for packed in [false, true] {
        pin_proxies_and_owned_slots(packed);
    }
}

#[allow(clippy::too_many_lines)]
fn pin_proxies_and_owned_slots(packed: bool) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let proxy = Address::repeat_byte(0x11);
    let implementation = Address::repeat_byte(0x22);
    let clone = Address::repeat_byte(0x33);
    let clone_target = Address::repeat_byte(0x44);
    let token = Address::repeat_byte(0x55);
    let user = Address::repeat_byte(0x66);
    let eoa_admin = Address::repeat_byte(0x77);

    let impl_slot =
        U256::from_be_bytes(keccak256(b"eip1967.proxy.implementation").0) - U256::from(1);
    let admin_slot = U256::from_be_bytes(keccak256(b"eip1967.proxy.admin").0) - U256::from(1);

    let mut clone_code = Vec::with_capacity(45);
    clone_code.extend_from_slice(&[0x36, 0x3d, 0x3d, 0x37, 0x3d, 0x3d, 0x3d, 0x36, 0x3d, 0x73]);
    clone_code.extend_from_slice(clone_target.as_slice());
    clone_code.extend_from_slice(&[
        0x5a, 0xf4, 0x3d, 0x82, 0x80, 0x3e, 0x90, 0x3d, 0x91, 0x60, 0x2b, 0x57, 0xfd, 0x5b, 0xf3,
    ]);

    // Solidity mapping(address => uint256) at slot 0: keccak256(abi.encode(user, 0)).
    let mut preimage = [0_u8; 64];
    preimage[12..32].copy_from_slice(user.as_slice());
    let balance_slot = keccak256(preimage);

    let corpus_dir = tempfile::tempdir().expect("corpus");
    let cache_dir = tempfile::tempdir().expect("cache");
    let mut writer = CorpusWriter::open(
        corpus_dir.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");

    let mut b0_proxy = AccountChanges::new(proxy);
    b0_proxy.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::from_static(&[0x60, 0x80]),
    )];
    b0_proxy.storage_changes = vec![
        SlotChanges::new(
            impl_slot,
            vec![StorageChange::new(
                BlockAccessIndex(1),
                U256::from_be_slice(implementation.as_slice()),
            )],
        ),
        SlotChanges::new(
            admin_slot,
            vec![StorageChange::new(
                BlockAccessIndex(1),
                U256::from_be_slice(eoa_admin.as_slice()),
            )],
        ),
    ];

    let mut b0_impl = AccountChanges::new(implementation);
    b0_impl.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::from_static(&[0x60, 0xaa, 0x60, 0xbb]),
    )];

    let mut b0_clone = AccountChanges::new(clone);
    b0_clone.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::from(clone_code),
    )];

    let mut b0_clone_target = AccountChanges::new(clone_target);
    b0_clone_target.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::from_static(&[0x60, 0xdd]),
    )];

    let mut b0_token = AccountChanges::new(token);
    b0_token.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::from_static(&[0x60, 0xee]),
    )];
    b0_token.storage_changes = vec![SlotChanges::new(
        U256::from_be_bytes(balance_slot.0),
        vec![StorageChange::new(BlockAccessIndex(2), U256::from(42_000))],
    )];

    let mut b0_user = AccountChanges::new(user);
    b0_user.balance_changes = vec![balance(1, 5_000)];

    writer
        .push(&RetroBlock {
            number: 0,
            hash: hash(0),
            parent_hash: BlockHash::ZERO,
            timestamp: 1_000,
            state_root: BlockHash::ZERO,
            diffs: vec![
                StateDiff::retro_account(b0_proxy, &[]),
                StateDiff::retro_account(b0_impl, &[]),
                StateDiff::retro_account(b0_clone, &[]),
                StateDiff::retro_account(b0_clone_target, &[]),
                StateDiff::retro_account(b0_token, &[Bytes::copy_from_slice(&preimage)]),
                StateDiff::retro_account(b0_user, &[]),
            ],
        })
        .expect("push block 0");
    if packed {
        // A pack spans whole eras.
        for number in 1..BLOCKS_PER_ERA {
            let block = RetroBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs: Vec::new(),
            };
            writer.push(&block).expect("push an empty block");
        }
    }
    writer.flush().expect("flush");
    if packed {
        packs_of(corpus_dir.path(), None, &[(1, true)]);
    }

    let offline = Arc::new(AtomicBool::new(false));
    let cache = DiskCache::open(cache_dir.path(), 4 << 20).expect("cache");
    let archive = open_switchable_archive(corpus_dir.path(), offline.clone(), cache.clone());
    let stop = Stop::default();
    let proxy_report = archive
        .pin_contract(proxy, None, &HashSet::new(), &stop)
        .expect("pin proxy");
    assert_eq!(proxy_report.discovered, vec![implementation]);
    assert!(
        !proxy_report.discovered.contains(&eoa_admin),
        "EOA admin must not be treated as a contract dependency"
    );

    let clone_report = archive
        .pin_contract(clone, None, &HashSet::new(), &stop)
        .expect("pin clone");
    assert_eq!(clone_report.discovered, vec![clone_target]);

    let user_report = archive
        .pin_contract(user, None, &HashSet::new(), &stop)
        .expect("pin user");
    assert_eq!(user_report.owned_slots_warmed, 1);

    drop(archive);
    offline.store(true, Ordering::Release);
    let cold_offline = open_switchable_archive(corpus_dir.path(), offline, cache);
    assert_eq!(
        cold_offline
            .code(implementation, At::block(0))
            .expect("impl offline")
            .value,
        Bytes::from_static(&[0x60, 0xaa, 0x60, 0xbb])
    );
    assert_eq!(
        cold_offline
            .code(clone_target, At::block(0))
            .expect("clone target offline")
            .value,
        Bytes::from_static(&[0x60, 0xdd])
    );
    assert_eq!(
        cold_offline
            .storage(token, balance_slot, At::block(0))
            .expect("user token slot offline")
            .value,
        U256::from(42_000)
    );
}

#[test]
fn contract_diffs_and_touched_blocks_filter_by_contract_and_slot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pool = Address::repeat_byte(0x77);
    let slot_a = B256::from(U256::from(1));
    let slot_b = B256::from(U256::from(2));
    let mut writer = CorpusWriter::open(
        dir.path(),
        "mainnet",
        1,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
    .expect("writer");
    for number in 0..=10 {
        let mut diffs = Vec::new();
        if matches!(number, 2 | 5 | 8) {
            let mut acc = AccountChanges::new(pool);
            acc.storage_changes = vec![SlotChanges::new(
                U256::from_be_bytes(slot_a.0),
                vec![StorageChange::new(
                    BlockAccessIndex(0),
                    U256::from(number * 10),
                )],
            )];
            if number == 5 {
                acc.storage_changes.push(SlotChanges::new(
                    U256::from_be_bytes(slot_b.0),
                    vec![StorageChange::new(BlockAccessIndex(1), U256::from(999))],
                ));
            }
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_700_000_000 + number * 12,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");

    let archive = Archive::open(dir.path()).expect("archive");
    let stop = Stop::default();
    assert_eq!(archive.block_timestamp(5).expect("ts"), Some(1_700_000_060));
    assert_eq!(
        archive
            .touched_blocks(pool, None, 0, 10, 100, &stop)
            .expect("touched all"),
        vec![2, 5, 8]
    );
    assert_eq!(
        archive
            .touched_blocks(pool, Some(slot_b), 0, 10, 100, &stop)
            .expect("touched slot_b"),
        vec![5]
    );
    let all_diffs = archive
        .contract_diffs(pool, None, 0, 10, 100, &stop)
        .expect("diffs all");
    assert_eq!(all_diffs.len(), 4);
    assert_eq!(all_diffs[0].block, 2);
    assert_eq!(all_diffs[1].block, 5);
    assert_eq!(all_diffs[2].block, 5);
    assert_eq!(all_diffs[3].block, 8);
    // The later slot in key order changes before the first slot's last
    // change. An era must keep the earliest entries across all keys.
    let account = leani_primitives::Address::new(pool.into_array());
    let file = archive.corpus().file(0).expect("era");
    let page = file
        .address_changes_between(&account, None, 0, 10, 3, archive.corpus().cache())
        .expect("bounded era read");
    assert_eq!(
        page.iter()
            .map(|(_, change)| (change.block, change.index))
            .collect::<Vec<_>>(),
        [(2, 0), (5, 0), (5, 1)]
    );
    for limit in 0..=2 {
        let short = file
            .address_changes_between(&account, None, 0, 10, limit, archive.corpus().cache())
            .expect("short page");
        assert_eq!(short, page[..limit]);
    }
    let single = file
        .address_changes_between(&account, Some(slot_a.0), 0, 10, 1, archive.corpus().cache())
        .expect("first slot change");
    assert_eq!(single, page[..1]);
    let slot_b_diffs = archive
        .contract_diffs(pool, Some(slot_b), 0, 10, 100, &stop)
        .expect("diffs slot_b");
    assert_eq!(slot_b_diffs.len(), 1);
    assert_eq!(
        slot_b_diffs[0].changed,
        Changed::Slot {
            contract: pool,
            slot: slot_b,
            value: U256::from(999),
        }
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn activity_window_skips_unindexed_eras_and_advances_cleanly() {
    use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestFile, write_address_index};

    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path().join("corpus");
    let mut writer =
        CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
            .expect("writer");
    let era = BLOCKS_PER_ERA;
    let changed = [5, 2 * era + 7, 3 * era + 1];
    let head = 3 * era + 10;
    for number in 0..=head {
        let mut diffs = Vec::new();
        if number == era + 3 {
            let mut contract = AccountChanges::new(CONTRACT);
            contract.balance_changes = vec![balance(1, 1)];
            diffs.push(StateDiff::retro_account(contract, &[]));
        }
        if changed.contains(&number) {
            let mut account = AccountChanges::new(EOA);
            account.balance_changes = vec![balance(1, number)];
            diffs.push(StateDiff::retro_account(account, &[]));
        }
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = Manifest::read(&corpus).expect("manifest").expect("corpus");
    let eras: Vec<EraFile> = manifest.files[..3]
        .iter()
        .map(|file| {
            EraFile::open_local(&corpus, file, leani_retro_bal::Listing::Corpus, 1).expect("era")
        })
        .collect();
    let periods = directory.path().join("periods");
    std::fs::create_dir_all(&periods).expect("periods");
    let index_name = "mainnet-addresses-00000-00002.index".to_owned();
    let root = write_address_index(&eras, 2, &periods.join(&index_name)).expect("index");
    let last_indexed = 3 * era - 1;
    let address_indexes = vec![ManifestFile {
        name: index_name,
        first_block: 0,
        last_block: last_indexed,
        last_hash: B256::from(hash(last_indexed).0),
        bytes: 0,
        root: root.into(),
        content_root: None,
        sidecar: None,
        reads: None,
    }];
    // Era 1 has no EOA changes and fails if opened, proving empty indexed eras are skipped.
    let unreadable = manifest.files[1].name.clone();
    let files = corpus.clone();
    let opener: Box<Opener> = Box::new(move |name| {
        if name == unreadable {
            return Err(std::io::Error::other("unreadable"));
        }
        let file: std::sync::Arc<dyn RangeRead> =
            std::sync::Arc::new(std::fs::File::open(files.join(name))?);
        Ok(file)
    });
    let listed = Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 0,
        piece_bytes: None,
        files: Vec::new(),
        address_indexes,
        keys: Vec::new(),
        checked: Vec::new(),
    };
    let archive = Corpus::with_manifest(manifest, corpus, opener)
        .expect("corpus")
        .with_periods(&periods, listed)
        .map(Archive::new)
        .expect("archive");
    let stop = Stop::default();

    // Newest-first single-era stepping skips era 1 via the address index.
    let (batch1, win1) = archive
        .activity_window(EOA, 0, head, 1, true, &stop)
        .expect("newest 1");
    assert_eq!(
        batch1.iter().map(|a| a.block).collect::<Vec<_>>(),
        [changed[2]]
    );
    assert_eq!(win1, (3 * era, head));

    let (batch2, win2) = archive
        .activity_window(EOA, 0, win1.0 - 1, 1, true, &stop)
        .expect("newest 2");
    assert_eq!(
        batch2.iter().map(|a| a.block).collect::<Vec<_>>(),
        [changed[1]]
    );
    assert_eq!(win2, (era, 3 * era - 1));

    let (batch3, win3) = archive
        .activity_window(EOA, 0, win2.0 - 1, 1, true, &stop)
        .expect("newest 3");
    assert_eq!(
        batch3.iter().map(|a| a.block).collect::<Vec<_>>(),
        [changed[0]]
    );
    assert_eq!(win3, (0, era - 1));

    // Oldest-first stepping also skips era 1 cleanly.
    let (asc1, awin1) = archive
        .activity_window(EOA, 0, head, 1, false, &stop)
        .expect("oldest 1");
    assert_eq!(
        asc1.iter().map(|a| a.block).collect::<Vec<_>>(),
        [changed[0]]
    );
    assert_eq!(awin1, (0, 2 * era - 1));

    let (asc2, awin2) = archive
        .activity_window(EOA, awin1.1 + 1, head, 1, false, &stop)
        .expect("oldest 2");
    assert_eq!(
        asc2.iter().map(|a| a.block).collect::<Vec<_>>(),
        [changed[1]]
    );
    assert_eq!(awin2, (2 * era, 3 * era - 1));

    // Progressive batching gathers all changes across eras in one call when min_changes is larger.
    let (all, full_win) = archive
        .activity_window(EOA, 0, head, 10, true, &stop)
        .expect("all newest");
    assert_eq!(
        all.iter().map(|a| a.block).collect::<Vec<_>>(),
        [changed[2], changed[1], changed[0]]
    );
    assert_eq!(full_win, (0, head));
}

#[test]
#[allow(clippy::too_many_lines)]
fn first_code_block_and_first_nonce_above_locate_exact_blocks_across_eras() {
    use leani_retro_bal::BLOCKS_PER_ERA;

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
    let nonce_change = |idx: u64, val: u64| NonceChange::new(BlockAccessIndex(idx), val);
    let code_change = |idx: u64, bytes: &'static [u8]| {
        CodeChange::new(BlockAccessIndex(idx), Bytes::from_static(bytes))
    };
    let era = BLOCKS_PER_ERA;
    let head = 6 * era + 5;

    let genesis_sender = Address::repeat_byte(0x31);
    let once_contract = Address::repeat_byte(0x32);
    let recreated_contract = Address::repeat_byte(0x33);
    let destroyed_contract = Address::repeat_byte(0x34);
    let genesis_contract = Address::repeat_byte(0x35);

    let eoa_nonce_blocks = [
        5,
        era + 2,
        2 * era + 2,
        3 * era + 2,
        4 * era + 2,
        5 * era + 2,
        6 * era + 2,
    ];

    for number in 0..=head {
        let mut diffs = Vec::new();
        if let Some(pos) = eoa_nonce_blocks.iter().position(|&b| b == number) {
            let mut acc = AccountChanges::new(EOA);
            acc.nonce_changes = vec![nonce_change(1, (pos + 1) as u64)];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == 0 {
            let mut acc = AccountChanges::new(genesis_sender);
            acc.nonce_changes = vec![nonce_change(0, 2)];
            diffs.push(StateDiff::retro_account(acc, &[]));

            let mut gen_code = AccountChanges::new(genesis_contract);
            gen_code.code_changes = vec![code_change(0, &CODE)];
            diffs.push(StateDiff::retro_account(gen_code, &[]));
        }
        if number == 10 {
            let mut acc = AccountChanges::new(genesis_sender);
            acc.nonce_changes = vec![nonce_change(1, 3)];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == 2 * era + 4 {
            let mut acc = AccountChanges::new(once_contract);
            acc.code_changes = vec![code_change(1, &CODE)];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == era + 3 {
            let mut acc = AccountChanges::new(recreated_contract);
            acc.code_changes = vec![code_change(1, &CODE)];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == 3 * era + 1 {
            let mut acc = AccountChanges::new(recreated_contract);
            acc.code_changes = vec![code_change(1, &[])];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == 5 * era + 2 {
            let mut acc = AccountChanges::new(recreated_contract);
            acc.code_changes = vec![code_change(1, &CODE)];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == era + 4 {
            let mut acc = AccountChanges::new(destroyed_contract);
            acc.code_changes = vec![code_change(1, &CODE)];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        if number == 2 * era + 4 {
            let mut acc = AccountChanges::new(destroyed_contract);
            acc.code_changes = vec![code_change(1, &[])];
            diffs.push(StateDiff::retro_account(acc, &[]));
        }
        diffs.sort_by_key(|diff| diff.address);
        writer
            .push(&RetroBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_000 + number,
                state_root: BlockHash::ZERO,
                diffs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");

    let archive = Archive::open(directory.path()).expect("archive");
    let stop = Stop::default();

    // Nonce lookup across >4 eras (binary search + fast path + bounds).
    for (idx, &expected) in eoa_nonce_blocks.iter().enumerate() {
        assert_eq!(
            archive
                .first_nonce_above(EOA, idx as u64, &stop)
                .expect("nonce"),
            Some(expected),
            "nonce {idx}"
        );
    }
    assert_eq!(
        archive.first_nonce_above(EOA, 7, &stop).expect("past"),
        None
    );
    assert_eq!(
        archive
            .first_nonce_above(genesis_sender, 1, &stop)
            .expect("genesis"),
        None
    );
    assert_eq!(
        archive
            .first_nonce_above(genesis_sender, 2, &stop)
            .expect("post genesis"),
        Some(10)
    );

    // Code creation lookup: single deploy fast path, recreated fallback, destroyed/genesis/EOA None.
    // A base and a whole pack from era 4 on hold nothing of the recreated
    // contract, which has no code then.
    let (periods, _) = base_over(directory.path(), 4);
    let based = Archive::open_with_periods(directory.path(), &periods).expect("archive");
    crate::packs::tests::packs_of(directory.path(), None, &[(4, true), (2, true)]);
    let packed = Archive::open(directory.path()).expect("archive");
    for archive in [archive, based, packed] {
        let first = |address| archive.first_code_block(address, &stop).expect("read");
        assert_eq!(first(once_contract), Some(2 * era + 4));
        assert_eq!(first(recreated_contract), Some(era + 3));
        assert_eq!(first(destroyed_contract), None);
        assert_eq!(first(genesis_contract), None);
        assert_eq!(first(EOA), None);
    }
}
