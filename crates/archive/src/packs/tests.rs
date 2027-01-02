use std::{
    collections::{BTreeSet, HashMap},
    sync::atomic::{AtomicBool, Ordering},
};

use alloy_eip7928::AccountChanges;
use leani_primitives::{BlockHash, StateDiff};

use super::*;
use crate::{
    Archive, DiskCache,
    tests::{
        CONTRACT, EMPTY, EOA, SwitchableFile, balance, base_over, corpus_to, hash,
        open_switchable_archive,
    },
};
use leani_retro_bal::{
    CorpusWriter, EraFile, Listing, Manifest, ManifestBase, PackSource, RecordCache, RetroBlock,
    build_pack,
};

fn fields(era: &EraFile) -> Result<Vec<BlockFields>, CorpusError> {
    let cache = RecordCache::new(1 << 20);
    (era.first_block()..=era.last_block())
        .map(|number| {
            let (hash, timestamp, _) = era.header(number, &cache)?.expect("a header");
            Ok(BlockFields {
                hash: hash.0.into(),
                beneficiary: Address::with_last_byte(9),
                timestamp,
                gas_limit: number,
                ..BlockFields::default()
            })
        })
        .collect()
}

/// Write packs of the first eras of the corpus in `corpus`, which continues
/// `base` if one is given, to its packs directory: one for each of
/// `windows`, which say how many eras it spans and whether it is whole.
pub(crate) fn packs_of(corpus: &Path, base: Option<&EraFile>, windows: &[(usize, bool)]) -> Packs {
    let directory = corpus.join(PACKS_DIRECTORY);
    std::fs::create_dir_all(&directory).expect("directory");
    let manifest = Manifest::read(corpus).expect("manifest").expect("listed");
    let eras: Vec<EraFile> = manifest
        .files
        .iter()
        .map(|file| EraFile::open_local(corpus, file, Listing::Corpus, 1).expect("era"))
        .collect();
    let mut from = 0;
    let mut built: Vec<PackFile> = Vec::new();
    let mut files = Vec::new();
    let mut whole = Vec::new();
    for (spans, is_whole) in windows {
        let state = match built.last() {
            Some(before) => is_whole.then_some(PackSource::End(before)),
            None => base.map(PackSource::Base),
        };
        let spanned = eras[from..from + spans].iter().map(PackSource::Era);
        let sources: Vec<_> = state.into_iter().chain(spanned).collect();
        from += spans;
        let file = build_pack(&sources, &mut fields, &directory, "test", 3, 4).expect("pack");
        built.push(PackFile::open_local(&directory, &file, 1).expect("open"));
        whole.extend(is_whole.then(|| file.name.clone()));
        files.push(file);
    }
    let packs = Packs {
        format: PACKS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 1,
        piece_bytes: None,
        files,
        whole,
    };
    std::fs::write(
        directory.join(PACKS_MANIFEST),
        serde_json::to_vec(&packs).expect("json"),
    )
    .expect("manifest");
    packs
}

/// Opens the files in `directory`, whose reads fail while `offline` says so.
fn switchable(directory: &Path, offline: &Arc<AtomicBool>) -> Box<Opener> {
    let (directory, offline) = (directory.to_owned(), offline.clone());
    Box::new(move |name| {
        Ok(Arc::new(SwitchableFile {
            file: std::fs::File::open(directory.join(name))?,
            offline: offline.clone(),
        }))
    })
}

/// The packs `packs` lists of the corpus in `corpus`, read as a remote
/// archive's are, whose reads fail while `offline` says so.
fn remote(
    corpus: &Path,
    packs: &Packs,
    offline: &Arc<AtomicBool>,
    cache: &Arc<PackCache>,
) -> Result<PackSet, ArchiveError> {
    PackSet::new(
        packs.clone(),
        &Corpus::open(corpus)?,
        PathBuf::new(),
        switchable(&corpus.join(PACKS_DIRECTORY), offline),
        |_| false,
        cache.clone(),
    )
}

/// What `archive` answers of `address` at `at`, or why it does not.
fn read(archive: &Archive, address: Address, at: At) -> (Account, Bytes, U256, bool) {
    let (account, code) = archive
        .account_with_code(address, at)
        .expect("account")
        .value;
    let alone = archive.account(address, at).expect("account").value;
    assert_eq!(alone, account, "{address} at {at:?}");
    let slot = archive.storage(address, U256::from(1).into(), at);
    let empty = archive.exists_empty(address, at);
    let slot = slot.expect("slot").value;
    (account, code, slot, empty.expect("existence"))
}

/// Reads that packs answer are those the era files do: after a block, where
/// no era file is read, within one, past the packs' end, and at the edges of
/// each pack; of accounts, codes, slots and accounts with nothing in them.
#[test]
fn packs_answer_as_the_era_files_do() {
    let directory = tempfile::tempdir().expect("tempdir");
    let packed_to = BLOCKS_PER_ERA * 3 - 1;
    let head = packed_to + 401;
    let corpus = corpus_to(directory.path(), head);
    packs_of(corpus, None, &[(1, true), (1, true), (1, false)]);
    let plain = Archive::new(Corpus::open(corpus).expect("corpus"));
    let offline = Arc::new(AtomicBool::new(true));
    let manifest = Manifest::read(corpus).expect("manifest").expect("listed");
    let eras = switchable(corpus, &offline);
    let eras = Corpus::with_manifest(manifest, corpus.to_owned(), eras).expect("corpus");
    let packs = PackSet::of_corpus(corpus, &eras).expect("packs");
    let packed = Archive::new(eras).with_packs(packs);
    let edges = (1..=3).map(|era| era * BLOCKS_PER_ERA);
    let blocks: Vec<u64> = (0..40)
        .chain(edges.flat_map(|edge| edge - 30..edge + 30))
        .chain((40..head).step_by(619))
        .chain(head - 420..=head)
        .collect();
    let addresses = [EOA, CONTRACT, EMPTY, Address::ZERO];
    let same = |at: At| {
        for address in addresses {
            assert_eq!(
                read(&packed, address, at),
                read(&plain, address, at),
                "{address} at {at:?}"
            );
        }
    };
    for &block in blocks.iter().filter(|block| **block <= packed_to) {
        same(At::block(block));
        assert_eq!(
            packed.block_timestamp(block).expect("from the pack"),
            plain.block_timestamp(block).expect("from the era"),
            "block {block}"
        );
    }
    offline.store(false, Ordering::Relaxed);
    for block in blocks {
        same(At::block(block));
        for index in [0, 1, 2, 5] {
            same(At::index(block, index));
        }
    }
    let era = Manifest::read(corpus).expect("manifest").expect("listed");
    let era = EraFile::open_local(corpus, &era.files[1], Listing::Corpus, 1).expect("era");
    for block in [BLOCKS_PER_ERA, 2 * BLOCKS_PER_ERA - 1] {
        let read = packed.block_fields(block).expect("fields");
        let expected = fields(&era).expect("fields");
        let expected = expected[usize::try_from(block - BLOCKS_PER_ERA).expect("in range")];
        assert_eq!(read, Some(expected));
    }
    let past = packed.block_fields(packed_to + 1).expect("fields");
    assert_eq!(past, None);
}

/// What a read found of a key answers for the blocks it holds for as a read
/// that finds nothing kept does, the block of the change with it: on both
/// sides of each change and of where a pack ends, in either order.
#[test]
fn a_kept_value_answers_as_a_first_read_does() {
    let directory = tempfile::tempdir().expect("tempdir");
    let end = BLOCKS_PER_ERA * 3;
    let corpus = corpus_to(directory.path(), end - 1);
    let packs = packs_of(corpus, None, &[(1, true), (1, true), (1, false)]);
    let open = || {
        let offline = Arc::default();
        let packs = remote(corpus, &packs, &offline, &Arc::default()).expect("packs");
        Archive::new(Corpus::open(corpus).expect("corpus")).with_packs(Some(packs))
    };
    let edges = [BLOCKS_PER_ERA, 2 * BLOCKS_PER_ERA].map(|edge| edge - 3..edge + 3);
    let mut blocks: Vec<u64> = (edges.into_iter().flatten())
        .chain((0..end).step_by(1_291))
        .collect();
    let slot = Field::Storage(U256::from(1).to_be_bytes());
    let mut asked = Vec::new();
    for address in [EOA, CONTRACT, EMPTY, Address::ZERO] {
        asked.extend(
            [Field::Balance, Field::Nonce, Field::Code, slot].map(|field| (address, field)),
        );
    }
    let changes = |archive: &Archive, block: u64| {
        let ats = [At::index(block, 0), At::block(block)];
        let order = crate::FilterOrder::Together;
        let change = |at, (address, field)| archive.last_change(address, field, at, order);
        ats.map(|at| {
            let asked = asked
                .iter()
                .map(|asked| change(at, *asked).expect("change"));
            asked.collect::<Vec<_>>()
        })
    };
    let first: HashMap<u64, _> = (blocks.iter())
        .map(|block| (*block, changes(&open(), *block)))
        .collect();
    let kept = open();
    for _ in 0..2 {
        for block in &blocks {
            assert_eq!(changes(&kept, *block), first[block], "{block}");
            let values = &kept.packs.as_ref().expect("packs").values;
            for (address, field) in &asked {
                let key = state_key(*address, *field);
                assert!(values.at(&key, *block).is_some(), "{address} {block}");
            }
        }
        blocks.reverse();
    }
}

/// A window of blocks says of each what a read after it alone does, and
/// takes no page but those that answer for its first block. It ends at the
/// pack's last block, and where a key's versions go on in another page.
#[test]
fn a_window_of_blocks_comes_from_the_pages_of_its_first() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 2 - 1);
    let packs = packs_of(corpus, None, &[(1, true), (1, false)]);
    let plain = Archive::new(Corpus::open(corpus).expect("corpus"));
    let slot = B256::from(U256::from(1));
    let (mut asked, mut told) = (0, 0);
    for first in (0..BLOCKS_PER_ERA * 2 - 40)
        .step_by(701)
        .chain([BLOCKS_PER_ERA - 3])
    {
        RECENT.with_borrow_mut(|recent| recent.pages.clear());
        let offline = Arc::new(AtomicBool::new(false));
        let packs = remote(corpus, &packs, &offline, &Arc::default()).expect("packs");
        let archive = Archive::new(Corpus::open(corpus).expect("corpus")).with_packs(Some(packs));
        let last = first + 40;
        for address in [EOA, CONTRACT, EMPTY, Address::ZERO] {
            offline.store(false, Ordering::Relaxed);
            archive.account(address, At::block(first)).expect("account");
            (archive.storage(address, slot, At::block(first))).expect("slot");
            offline.store(true, Ordering::Relaxed);
            let account = archive.account_window(address, first, last);
            let account = account.expect("account");
            let storage = archive.storage_window(address, slot, first, last);
            let storage = storage.expect("storage");
            for block in first..=last {
                let at = At::block(block);
                let alone = plain.account(address, at).expect("account").value;
                let within = block <= account.last();
                assert_eq!(
                    account.get(block),
                    within.then_some(alone),
                    "{address} {block}"
                );
                let alone = plain.storage(address, slot, at).expect("slot").value;
                let within = block <= storage.last();
                assert_eq!(
                    storage.get(block),
                    within.then_some(alone),
                    "{address} {block}"
                );
            }
            let edge = (first / BLOCKS_PER_ERA + 1) * BLOCKS_PER_ERA - 1;
            assert!(account.last().max(storage.last()) <= edge);
            asked += 2 * (last.min(edge) - first);
            told += account.last() + storage.last() - 2 * first;
        }
    }
    assert!(told > asked * 9 / 10, "{told} of {asked} blocks");
}

/// What a fetch brought into memory is read without the archive's server,
/// one key and its one page too, and an account's code with it.
#[test]
fn a_fetched_key_is_read_from_memory() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 2 - 1);
    let packs = packs_of(corpus, None, &[(1, true), (1, false)]);
    let slot = U256::from(1).to_be_bytes();
    let block = BLOCKS_PER_ERA + 700;
    let fetched: [&[(Address, Field)]; 4] = [
        &[(CONTRACT, Field::Storage(slot))],
        &[(CONTRACT, Field::Code)],
        &[(EMPTY, Field::Existence)],
        &[(EOA, Field::Balance), (EOA, Field::Nonce)],
    ];
    for keys in fetched {
        RECENT.with_borrow_mut(|recent| recent.pages.clear());
        let offline = Arc::new(AtomicBool::new(false));
        let packs = remote(corpus, &packs, &offline, &Arc::default()).expect("packs");
        let archive = Archive::new(Corpus::open(corpus).expect("corpus")).with_packs(Some(packs));
        archive.fetch(keys, At::block(block)).expect("fetch");
        offline.store(true, Ordering::Relaxed);
        let fields = archive.block_fields(block).expect("from memory");
        assert_eq!(fields.expect("fields").gas_limit, block);
        for (address, field) in keys {
            let change = archive.last_change(
                *address,
                *field,
                At::block(block),
                crate::FilterOrder::Together,
            );
            change.expect("from memory");
        }
    }
}

/// Write the corpus in `directory` of the blocks before `end`, from genesis
/// or after `base`; `balances` says what the EOA has from a block's second
/// transaction on.
fn write_corpus(directory: &Path, base: Option<&ManifestBase>, end: u64, balances: &[(u64, u64)]) {
    write_hashed(directory, base, end, balances, hash);
}

/// As [`write_corpus`], of blocks whose hashes `hash` gives.
fn write_hashed(
    directory: &Path,
    base: Option<&ManifestBase>,
    end: u64,
    balances: &[(u64, u64)],
    hash: impl Fn(u64) -> BlockHash,
) {
    let all = BTreeSet::new();
    let mut writer = match base {
        Some(base) => CorpusWriter::open_at_base(directory, "mainnet", 1, &all, &all, base),
        None => CorpusWriter::open(directory, "mainnet", 1, &all, &all, 0),
    }
    .expect("writer");
    for number in base.map_or(0, |base| base.last_block + 1)..end {
        let changed = balances.iter().filter(|(block, _)| *block == number);
        let diffs = changed.map(|(_, value)| {
            let mut account = AccountChanges::new(EOA);
            account.balance_changes = vec![balance(1, *value)];
            StateDiff::retro_account(account, &[])
        });
        let block = RetroBlock {
            number,
            hash: hash(number),
            parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, &hash),
            timestamp: number,
            state_root: BlockHash::ZERO,
            diffs: diffs.collect(),
        };
        writer.push(&block).expect("push");
    }
    writer.flush().expect("flush");
}

/// A base that ends after the packs do ends a read before they are asked:
/// it leaves out what was cleared since, which they still hold.
#[test]
fn a_base_newer_than_the_packs_ends_a_read() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path();
    write_corpus(corpus, None, 3 * ERA, &[(100, 7), (ERA + 50, 0)]);
    let (periods, _) = base_over(corpus, 2);
    packs_of(corpus, None, &[(1, true)]);
    let archive = Archive::open_with_periods(corpus, &periods).expect("archive");
    let balances = [
        (99, 0),
        (ERA - 1, 7),
        (ERA + 49, 7),
        (ERA + 50, 0),
        (2 * ERA - 1, 0),
        (3 * ERA - 1, 0),
    ];
    for (block, balance) in balances {
        let read = archive.balance(EOA, At::block(block)).expect("balance");
        assert_eq!(read.value, U256::from(balance), "block {block}");
    }
}

/// The packs of a corpus that continues a base hold the state at its last
/// block, and nothing of what that block did.
#[test]
fn packs_of_a_continued_corpus_start_with_its_base() {
    const ERA: u64 = BLOCKS_PER_ERA;
    let directory = tempfile::tempdir().expect("tempdir");
    let genesis = directory.path().join("genesis");
    write_corpus(&genesis, None, 2 * ERA, &[(100, 90), (2 * ERA - 1, 40)]);
    let (periods, listed) = base_over(&genesis, 2);
    let listed = &listed.files[0];
    let base = ManifestBase {
        name: listed.name.clone(),
        last_block: listed.last_block,
        last_hash: listed.last_hash,
        content_root: listed.content_root.expect("content root"),
    };
    let corpus = directory.path().join("continued");
    write_corpus(&corpus, Some(&base), 4 * ERA, &[(2 * ERA + 5, 30)]);
    let base = EraFile::open_local(&periods, listed, Listing::Periods, 1).expect("base");
    packs_of(&corpus, Some(&base), &[(1, true), (1, false)]);
    let archive = Archive::open(&corpus).expect("archive");
    let balances = [
        (At::block(2 * ERA - 1), 40),
        (At::index(2 * ERA, 0), 40),
        (At::index(2 * ERA + 5, 0), 40),
        (At::index(2 * ERA + 5, 1), 30),
        (At::block(4 * ERA - 1), 30),
    ];
    for (at, balance) in balances {
        let read = archive.balance(EOA, at).expect("balance");
        assert_eq!(read.value, U256::from(balance), "{at:?}");
    }
    for at in [At::index(2 * ERA - 1, 0), At::block(2 * ERA - 2)] {
        assert!(
            matches!(
                archive.balance(EOA, at),
                Err(ArchiveError::BeforeStart { .. })
            ),
            "{at:?}"
        );
    }
}

/// An opened pack stays open for the next release, unless that lists it
/// otherwise: it is checked again then.
#[test]
fn a_pack_listed_otherwise_is_checked_again() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 2 - 1);
    let mut packs = packs_of(corpus, None, &[(1, true), (1, false)]);
    let (offline, cache) = (Arc::new(AtomicBool::new(false)), Arc::default());
    let last = 2 * BLOCKS_PER_ERA - 1;
    let set = remote(corpus, &packs, &offline, &cache).expect("packs");
    set.account(Address::ZERO, last, false).expect("read");
    offline.store(true, Ordering::Relaxed);
    let set = remote(corpus, &packs, &offline, &cache).expect("packs");
    set.account(Address::ZERO, last, false).expect("still open");
    offline.store(false, Ordering::Relaxed);
    packs.whole.push(packs.files[1].name.clone());
    let set = remote(corpus, &packs, &offline, &cache).expect("packs");
    let read = set.account(Address::ZERO, last, false);
    let error = read
        .expect_err("a pack of changes is not whole")
        .to_string();
    assert!(error.contains("as its listing says"), "{error}");
}

#[test]
fn packs_of_another_corpus_are_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 3 - 1);
    let packs = packs_of(corpus, None, &[(1, true), (1, true)]);
    let refused = |why: &str, change: &dyn Fn(&mut Packs)| {
        let mut packs = packs.clone();
        change(&mut packs);
        let error = remote(corpus, &packs, &Arc::default(), &Arc::default());
        let error = error.expect_err(why).to_string();
        assert!(error.contains(why), "{error}");
    };
    refused("of chain 2", &|packs| packs.chain_id = 2);
    refused("do not start where the corpus does", &|packs| {
        packs.files.remove(0);
    });
    refused("does not list", &|packs| {
        packs.files[1].last_hash = B256::ZERO;
    });
    refused("does not list", &|packs| {
        packs.files[1].last_block += 3 * BLOCKS_PER_ERA;
    });
}

#[test]
fn a_manifest_no_reader_could_use_is_refused() {
    let file = |era: u64| {
        let root = B256::from(U256::from(era + 1));
        ManifestFile {
            name: format!("test-pack-{root:x}.pack"),
            first_block: era * BLOCKS_PER_ERA,
            last_block: (era + 1) * BLOCKS_PER_ERA - 1,
            last_hash: root,
            bytes: 1,
            root,
            content_root: None,
            sidecar: None,
            reads: None,
        }
    };
    let packs = |eras: std::ops::Range<u64>, whole: &[u64]| Packs {
        format: PACKS_FORMAT.to_owned(),
        chain_id: 1,
        sequence: 1,
        piece_bytes: None,
        files: eras.map(file).collect(),
        whole: whole.iter().map(|era| file(*era).name).collect(),
    };
    let parse = |packs: &Packs| Packs::parse(&serde_json::to_vec(packs).expect("json"));
    let most = MAX_CHANGES as u64 + 1;
    for packs in [packs(0..most, &[0]), packs(0..most + 1, &[0, most])] {
        assert_eq!(parse(&packs), Ok(packs));
    }
    for (packs, why) in [
        (packs(0..most + 1, &[0]), "without a whole one"),
        (packs(0..most + 2, &[0, 1]), "without a whole one"),
        (packs(0..2, &[1]), "its first pack is not whole"),
        (packs(0..0, &[]), "its first pack is not whole"),
        (packs(0..2, &[0, 2]), "it does not list"),
        (packs(0..2, &[0, 0]), "it does not list"),
    ] {
        let error = parse(&packs).expect_err(why);
        assert!(error.contains(why), "{error}");
    }
}

/// A pack that ends at a block of the corpus but starts after another one
/// than its listing says is refused when a read opens it.
#[test]
fn a_pack_that_follows_another_block_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (corpus, other) = (directory.path().join("a"), directory.path().join("b"));
    let end = 2 * BLOCKS_PER_ERA;
    write_corpus(&corpus, None, end, &[(100, 7)]);
    write_hashed(&other, None, end, &[(100, 7)], |number| {
        hash(if number == BLOCKS_PER_ERA - 1 {
            u64::MAX - 1
        } else {
            number
        })
    });
    let packs = packs_of(&corpus, None, &[(1, true), (1, false)]);
    let strayed = packs_of(&other, None, &[(1, true), (1, false)]);
    let mixed = Packs {
        files: vec![packs.files[0].clone(), strayed.files[1].clone()],
        whole: packs.whole.clone(),
        ..packs
    };
    std::fs::copy(
        other.join(PACKS_DIRECTORY).join(&strayed.files[1].name),
        corpus.join(PACKS_DIRECTORY).join(&strayed.files[1].name),
    )
    .expect("copy");
    let set = remote(&corpus, &mixed, &Arc::default(), &Arc::default()).expect("packs");
    let error = set
        .account(EOA, end - 1, false)
        .expect_err("another parent");
    assert!(error.to_string().contains("as its listing says"), "{error}");
}

/// What a key was before a whole pack's first block is in that pack: the
/// one before it is not read for it.
#[test]
fn a_whole_pack_answers_within_its_first_block() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = directory.path();
    let changes = [(100, 7), (BLOCKS_PER_ERA, 8)];
    write_corpus(corpus, None, 2 * BLOCKS_PER_ERA, &changes);
    let packs = packs_of(corpus, None, &[(1, true), (1, true)]);
    std::fs::remove_file(corpus.join(PACKS_DIRECTORY).join(&packs.files[0].name)).expect("remove");
    let offline = Arc::new(AtomicBool::new(false));
    let packs = remote(corpus, &packs, &offline, &Arc::default()).expect("packs");
    let archive = Archive::new(Corpus::open(corpus).expect("corpus")).with_packs(Some(packs));
    for (index, balance) in [(0, 7), (1, 8)] {
        let read = archive.balance(EOA, At::index(BLOCKS_PER_ERA, index));
        assert_eq!(read.expect("balance").value, U256::from(balance));
    }
}

/// A build removes the files its packs take the place of, which an archive
/// opened before still reads.
#[test]
fn an_open_archive_reads_packs_that_were_removed() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 2 - 1);
    packs_of(corpus, None, &[(1, true), (1, false)]);
    let plain = Archive::new(Corpus::open(corpus).expect("corpus"));
    let archive = Archive::open(corpus).expect("archive");
    std::fs::remove_dir_all(corpus.join(PACKS_DIRECTORY)).expect("remove");
    for block in [100, BLOCKS_PER_ERA + 100] {
        let at = At::block(block);
        assert_eq!(read(&archive, CONTRACT, at), read(&plain, CONTRACT, at));
    }
}

/// Of a contract pinned from a block on, every read from there on is one of
/// the disk of packs a node starts on without its server, and a pass on a
/// release with another pack reads the pages of that one alone.
#[test]
fn a_pinned_contract_is_read_from_the_pages_kept() {
    let directory = tempfile::tempdir().expect("tempdir");
    let cache = tempfile::tempdir().expect("cache");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 3 - 1);
    let packs = packs_of(corpus, None, &[(1, true), (1, true), (1, false)]);
    let plain = Archive::new(Corpus::open(corpus).expect("corpus"));
    let offline = Arc::new(AtomicBool::new(false));
    let disk = DiskCache::open(cache.path(), 64 << 20).expect("cache");
    let open = |files: usize| {
        RECENT.with_borrow_mut(|recent| recent.pages.clear());
        let mut listed = packs.clone();
        listed.files.truncate(files);
        let manifest = serde_json::to_vec(&listed).expect("json");
        let path = corpus.join(PACKS_DIRECTORY).join(PACKS_MANIFEST);
        std::fs::write(path, manifest).expect("manifest");
        open_switchable_archive(corpus, offline.clone(), disk.clone())
    };
    let since = BLOCKS_PER_ERA + 100;
    let mut pinned = HashSet::new();
    for files in [2, 3] {
        offline.store(false, Ordering::Relaxed);
        let archive = open(files);
        let packed = archive.packs.as_ref().expect("packs");
        let warmed = packed.warm(CONTRACT, &[], since, &pinned).expect("warm");
        assert_eq!((warmed.files_scanned, warmed.files_matched), (1, 1));
        let bytes = packed.warm_bytes(CONTRACT, since).expect("sized");
        assert!(bytes < disk.bytes(), "{bytes} of {}", disk.bytes());
        pinned = archive.roots();
        let end = packed.last_block();

        offline.store(true, Ordering::Relaxed);
        let archive = open(files);
        for block in (since..end).step_by(97).chain([end]) {
            let at = At::block(block);
            assert_eq!(read(&archive, CONTRACT, at), read(&plain, CONTRACT, at));
        }
        for (address, block) in [(CONTRACT, 100), (EOA, end)] {
            let error = archive.account(address, At::block(block));
            let error = error.expect_err("not pinned").to_string();
            assert!(error.contains("offline"), "{error}");
        }
    }
}

/// The first level of the packs' index is on the node's disk once it was
/// read ahead, and read again for no later release that lists the same packs.
#[test]
fn the_first_level_of_the_index_is_read_ahead_once() {
    let directory = tempfile::tempdir().expect("tempdir");
    let cache = tempfile::tempdir().expect("cache");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA * 2 - 1);
    let listed = packs_of(corpus, None, &[(1, true), (1, false)]);
    let offline = Arc::new(AtomicBool::new(false));
    let disk = DiskCache::open(cache.path(), 64 << 20).expect("cache");
    let archive = open_switchable_archive(corpus, offline.clone(), disk);
    archive.warm_pack_roots(&Stop::default()).expect("read");
    let kept = Arc::default();
    let open = || remote(corpus, &listed, &offline, &kept).expect("packs");
    open().warm_roots().expect("read");

    offline.store(true, Ordering::Relaxed);
    let packs = archive.packs.as_ref().expect("packs");
    for window in &packs.windows {
        let pack = packs.pack(window).expect("open");
        for at in pack.top().places() {
            let page = pack.read_root_page(at).expect("kept");
            let next = pack.read_index_page(&page.places()[0]);
            next.expect_err("not kept");
        }
    }
    open().warm_roots().expect("nothing left to read");
}

/// A pin keeps what its contract was after the block it starts at, wherever
/// in a page that is.
#[test]
fn a_pin_keeps_what_the_block_it_starts_at_left() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corpus = corpus_to(directory.path(), BLOCKS_PER_ERA - 1);
    packs_of(corpus, None, &[(1, true)]);
    let plain = Archive::new(Corpus::open(corpus).expect("corpus"));
    for since in (0..BLOCKS_PER_ERA).step_by(400) {
        let cache = tempfile::tempdir().expect("cache");
        let disk = DiskCache::open(cache.path(), 64 << 20).expect("cache");
        let offline = Arc::new(AtomicBool::new(false));
        let open = || {
            RECENT.with_borrow_mut(|recent| recent.pages.clear());
            open_switchable_archive(corpus, offline.clone(), disk.clone())
        };
        let packs = open().packs.expect("packs");
        packs
            .warm(CONTRACT, &[], since, &HashSet::new())
            .expect("warm");
        offline.store(true, Ordering::Relaxed);
        let at = At::block(since);
        assert_eq!(read(&open(), CONTRACT, at), read(&plain, CONTRACT, at));
    }
}
