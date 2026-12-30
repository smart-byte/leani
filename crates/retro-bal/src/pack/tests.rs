use std::{collections::BTreeMap, fs, path::Path};

use alloy_primitives::keccak256;

use super::{
    build::{Keys as _, build_ranges},
    index::{Child, encode},
    page::{Edges, PageWriter},
    write::PackWriter,
    *,
};
use crate::{
    Compaction, CorpusError, EraFile, ManifestFile, compact_eras,
    v1::{FileKind, Group, GroupChange, Key, Span, key, write_era},
};

/// Each key's changes by block, a value as an era file holds it.
pub(super) type History = BTreeMap<Key, BTreeMap<u64, Vec<u8>>>;

/// Numbers that look random and are the same each time.
pub(super) struct Numbers(pub(super) u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
        self.0 >> 33
    }

    pub(super) fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }
}

pub(super) fn code(n: u64) -> Vec<u8> {
    let mut code = vec![0x60, 0x80];
    code.resize(
        2 + usize::try_from(n * n * 97 % 9_000).expect("small"),
        0x5b,
    );
    code.extend_from_slice(&n.to_be_bytes());
    code
}

/// A history of `keys` keys over `blocks` blocks: most change once, some in
/// many blocks and a few in up to 300, some go back to zero, and some
/// changes leave a value as it was.
pub(super) fn history(keys: u64, blocks: u64) -> History {
    let mut numbers = Numbers(keys);
    let mut history = History::new();
    for n in 0..keys {
        let mut address = [0; 20];
        address[..8].copy_from_slice(&(n / 5).wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        let (kind, slot) = match n % 5 {
            0 => (BALANCE, [0; 32]),
            1 => (NONCE, [0; 32]),
            2 => (CODE, [0; 32]),
            rest => {
                let mut slot = [0; 32];
                slot[31] = u8::try_from(rest).expect("small");
                slot[..8].copy_from_slice(&numbers.next().to_be_bytes());
                (STORAGE, slot)
            }
        };
        let changes = history.entry(key(&address, kind, &slot)).or_default();
        let often = blocks.min(300);
        let count = match n % 997 {
            0 | 5 | 11 | 17 | 23 => often,
            30..=39 => 80,
            40..=99 => 7,
            _ => 1,
        };
        for _ in 0..count {
            let block = if count == often {
                changes.len() as u64
            } else {
                numbers.below(blocks)
            };
            let value = match (kind, numbers.below(9)) {
                (_, 0) => Vec::new(),
                (CODE, n) => code(n),
                (_, 1..=3) => vec![7],
                (_, 4..=6) => vec![1, 2, 3],
                (NONCE, _) => (1..=8).collect(),
                _ => (1..=32).collect(),
            };
            changes.insert(block, value);
        }
    }
    history
}

/// Give `history` keys at which a page starts, `each` of them with every
/// one of these: values throughout, a value that comes late, and changes that
/// leave it zero or as it was.
fn add_starts(history: &mut History, each: usize, blocks: u64) {
    let mut starts = (0_u64..)
        .map(|n| {
            key(
                &keccak256(n.to_be_bytes())[..20]
                    .try_into()
                    .expect("address"),
                BALANCE,
                &[0; 32],
            )
        })
        .filter(|key| starts_page(&PackKey::state_bytes(key).expect("key")));
    for _ in 0..each {
        let mut add = |changes: &[(u64, &[u8])]| {
            let changes = changes
                .iter()
                .map(|(block, value)| (*block, value.to_vec()));
            history.insert(starts.next().expect("a start"), changes.collect());
        };
        add(&[(1, &[1]), (blocks / 2, &[2]), (blocks - 1, &[3])]);
        add(&[(blocks - 2, &[4])]);
        add(&[(2, &[]), (blocks / 2 + 1, &[])]);
        add(&[(3, &[5]), (blocks / 2 + 2, &[5]), (blocks - 3, &[5])]);
    }
}

pub(super) fn hash(block: u64) -> [u8; 32] {
    keccak256(block.to_be_bytes()).0
}

fn fields(block: u64) -> BlockFields {
    BlockFields {
        hash: hash(block).into(),
        beneficiary: Address::with_last_byte(u8::try_from(block % 7).expect("small")),
        mix_hash: B256::from(hash(block + 1_000)),
        timestamp: 1_000 + 12 * block,
        gas_limit: 30_000_000 + block,
        difficulty: U256::from(block % 3) << 70,
        base_fee_per_gas: (block > 10).then_some(block),
        excess_blob_gas: (block > 20).then_some(0),
        slot_number: (block > 30).then_some(u64::MAX - block),
    }
}

fn era_fields(era: &EraFile) -> Vec<BlockFields> {
    (era.first_block()..=era.last_block()).map(fields).collect()
}

/// The era files of `history`, `blocks` blocks each from `first` on. A block
/// that changes a word or code does so twice, the first time to a value no
/// read of the block's end sees.
pub(super) fn eras(
    directory: &Path,
    history: &History,
    first: u64,
    blocks: u64,
    count: u64,
) -> Vec<EraFile> {
    (0..count)
        .map(|era| {
            let start = first + era * blocks;
            let groups = history.iter().filter_map(|(key, changes)| {
                let changes: Vec<GroupChange> = changes
                    .range(start..start + blocks)
                    .flat_map(|(block, value)| {
                        let offset = u32::try_from(block - start).expect("offset");
                        // An existence flag never changes to what it is.
                        let within = (key[20] != EXISTENCE).then(|| (3, vec![9, 9]));
                        (within.into_iter().chain([(8, value.clone())])).map(
                            move |(index, value)| GroupChange {
                                offset,
                                index,
                                value,
                            },
                        )
                    })
                    .collect();
                (!changes.is_empty()).then(|| Group {
                    key: *key,
                    preimages: vec![],
                    changes,
                })
            });
            let span = Span {
                chain_id: 1,
                first_block: start,
                blocks,
                first_parent: start.checked_sub(1).map_or([0; 32], hash),
                last_hash: hash(start + blocks - 1),
            };
            let headers: Vec<_> = (start..start + blocks)
                .map(|block| (hash(block), fields(block).timestamp, [0; 32]))
                .collect();
            let path = directory.join(format!("{start}-{blocks}.erarb"));
            let (written, _) = write_era(
                &path,
                &path.with_extension("erarbs"),
                FileKind::Era,
                span,
                &headers,
                groups.map(Ok),
                3,
            )
            .expect("era");
            EraFile::open(&path, &written.root.into()).expect("era")
        })
        .collect()
}

/// How a pack is built: with which zstd level, on how many threads, and its
/// state cut into ranges where.
pub(super) type How<'a> = (i32, usize, &'a [Vec<u8>]);

pub(super) const PLAIN: How<'_> = (3, 1, &[]);

/// The pack of `sources` in `directory`.
pub(super) fn pack(
    directory: &Path,
    sources: &[PackSource<'_>],
    (level, threads, cuts): How<'_>,
) -> PackFile {
    let built = build_ranges(
        sources,
        cuts,
        &mut |era| Ok(era_fields(era)),
        directory,
        "pack",
        level,
        threads,
    )
    .expect("pack");
    open(directory, &built)
}

fn open(directory: &Path, listed: &ManifestFile) -> PackFile {
    let pack = PackFile::open_local(directory, listed, 1).expect("listed pack");
    pack.verify().expect("a pack as written");
    pack
}

fn refusal<T: std::fmt::Debug>(end: Result<T, CorpusError>) -> String {
    end.expect_err("refused").to_string()
}

/// The page the index leads to for `key` at `place`.
fn page_of(pack: &PackFile, key: &PackKey, place: u32) -> Result<Option<PackPage>, CorpusError> {
    let Some(root) = pack.top().child(key, place) else {
        return Ok(None);
    };
    let Some(index) = pack.read_root_page(&root)?.child(key, place) else {
        return Ok(None);
    };
    let Some(page) = pack.read_index_page(&index)?.child(key, place) else {
        return Ok(None);
    };
    pack.read_page(&page).map(Some)
}

/// A key's versions: each a place and the value from there on.
type Versions = Vec<(u32, Vec<u8>)>;

/// The keys of `pack` from the first at `low` or after it on.
fn walk(pack: &PackFile, low: &[u8]) -> Result<Vec<(PackKey, Versions)>, CorpusError> {
    let mut keys = pack.keys_from(low)?;
    let mut held = Vec::new();
    while let Some(key) = keys.key().copied() {
        let mut versions = Versions::new();
        keys.take(&mut |place, value| {
            versions.push((place, value.to_vec()));
            Ok(())
        })?;
        held.push((key, versions));
    }
    Ok(held)
}

/// What `pack` must answer for `key` after `block`: the last change at or
/// before it that a source of the pack has, code by its hash.
fn expected(changes: &BTreeMap<u64, Vec<u8>>, key: &Key, block: Option<u64>) -> Vec<u8> {
    let value = block
        .and_then(|block| changes.range(..=block).next_back())
        .map_or_else(Vec::new, |(_, value)| value.clone());
    if key[20] == CODE && !value.is_empty() {
        return keccak256(&value).to_vec();
    }
    value
}

/// A read of any key after any block of the window finds what the changes
/// up to it leave, in a whole pack and in one of changes alone, which says
/// nothing of a key before it first changes; and a read of a key none holds
/// finds nothing.
#[test]
fn a_read_finds_the_value_after_any_block() {
    let directory = tempfile::tempdir().expect("tempdir");
    let all = history(120, 200);
    let files = eras(directory.path(), &all, 0, 50, 4);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let whole = pack(directory.path(), &sources, PLAIN);
    let later = pack(directory.path(), &sources[2..], PLAIN);
    assert!(whole.whole() && !later.whole());
    assert_eq!((later.first_block(), later.last_block()), (100, 199));
    assert_eq!(later.place(98), None);
    assert_eq!((later.place(99), later.place(199)), (Some(0), Some(100)));
    let mut long = 0;
    for (key, changes) in &all {
        let at = PackKey::state_bytes(key).expect("key");
        let first = changes.range(100..).next().map(|(block, _)| *block);
        long += usize::from(changes.len() > 190);
        for place in (0..=200_u32).filter(|place| place % 7 == 0 || (95..105).contains(place)) {
            let block = u64::from(place).checked_sub(1);
            let found = whole.value_at(&at, place).expect("read");
            assert_eq!(
                found.map_or_else(Vec::new, |(_, value)| value),
                expected(changes, key, block),
                "{at:?} at {place}"
            );
            let Some(block) = block.filter(|block| *block >= 99) else {
                continue;
            };
            let found = later
                .value_at(&at, later.place(block).expect("place"))
                .expect("read");
            assert_eq!(
                found.map(|(_, value)| value),
                first
                    .filter(|first| *first <= block)
                    .map(|_| expected(changes, key, Some(block))),
                "{at:?} after {block}"
            );
        }
    }
    assert!(long > 2, "keys that go on over pages");
    let unknown = PackKey::state(&leani_primitives::Address([0xfe; 20]), Field::Nonce);
    assert!(whole.value_at(&unknown, 7).expect("read").is_none());
}

/// The values of a range of keys are those a read of each finds, also of a
/// key whose versions go on over index pages; a whole pack leaves out the
/// keys without one.
#[test]
fn the_values_of_a_range_are_those_a_read_finds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("values.pack.partial");
    let slot = |slot: u8| {
        let mut bytes = vec![STATE];
        bytes.extend_from_slice(&key(&[7; 20], STORAGE, &[slot; 32]));
        PackKey::from_bytes(&bytes).expect("a key")
    };
    let span = Span {
        blocks: 1_000,
        ..small_span()
    };
    // A page for each version: the busy slots have several index pages.
    let value = |place: u32| vec![7; usize::from(!place.is_multiple_of(3))];
    let versions = |key: u8| match key {
        1 | 4 => (0..=400).map(|place| (place, value(place))).collect(),
        2 => vec![(3, vec![1]), (9, Vec::new())],
        _ => vec![(u32::from(key), vec![key])],
    };
    for whole in [true, false] {
        let mut writer = PackWriter::create(&path, FileKind::Pack, span, whole, 3).expect("writer");
        for key in 1..=6 {
            let versions: Versions = versions(key);
            for (place, value) in versions {
                let mut page = PageWriter::default();
                page.key(slot(key));
                page.version(place, &value);
                for page in page.finish() {
                    let page = page.store(&span.last_hash, 3).expect("page");
                    writer.page(&page).expect("page");
                }
            }
        }
        let root = writer.finish().expect("pack").root;
        let pack = PackFile::open(&path, &root.into()).expect("a pack");
        for (first, last) in [(1, 6), (1, 1), (2, 4), (4, 4), (5, 9), (8, 9)] {
            for place in (0..12).chain([126, 127, 128, 129, 255, 256, 257, 399, 400, 1_000]) {
                let read = (first..=last).filter_map(|key| {
                    let found = pack.value_at(&slot(key), place).expect("read");
                    let (_, value) = found.filter(|(_, value)| !whole || !value.is_empty())?;
                    Some((slot(key), value.into()))
                });
                let range = slot(first)..=slot(last);
                let values = pack.values_at(&range, place).expect("values");
                assert_eq!(values, read.collect::<Vec<_>>(), "{range:?} at {place}");
            }
        }
    }
}

/// A read says up to which place no other version of its key follows, and
/// says so of every later place but where the page it reads ends with the
/// key: the next one may go on with it.
#[test]
fn a_read_tells_how_long_its_answer_holds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let all = history(120, 200);
    let files = eras(directory.path(), &all, 0, 50, 4);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let later = pack(directory.path(), &sources[2..], PLAIN);
    let (mut to_a_change, mut to_the_end, mut unsure) = (0, 0, 0);
    for (key, changes) in &all {
        let at = PackKey::state_bytes(key).expect("key");
        for place in 0..=100_u32 {
            let next = (changes.range(100..))
                .map(|(block, _)| u32::try_from(block - 99).expect("place"))
                .find(|next| *next > place);
            let Some(page) = page_of(&later, &at, place).expect("page") else {
                continue;
            };
            match (page.find_until(&at, place).1, next) {
                (u32::MAX, None) => to_the_end += 1,
                (until, Some(next)) if until == next - 1 && until > place => to_a_change += 1,
                (until, _) => {
                    assert_eq!(until, place, "{at:?} at {place}, next {next:?}");
                    unsure += usize::from(next != Some(place + 1));
                }
            }
        }
    }
    let sure = to_a_change + to_the_end;
    assert!(to_a_change > 0 && to_the_end > 0 && unsure > 0 && unsure < sure / 4);
}

/// A walk over a pack gives each key once, in order, with a version for each
/// block that changes it, even one that leaves its value as it was.
#[test]
fn a_walk_gives_every_key_with_the_places_it_changes_at() {
    let directory = tempfile::tempdir().expect("tempdir");
    let all = history(500, 120);
    let files = eras(directory.path(), &all, 0, 40, 3);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let pack = pack(directory.path(), &sources, PLAIN);
    let walk = |low: &[u8]| walk(&pack, low).expect("walk");
    let mut wanted = Vec::new();
    for (key, changes) in &all {
        let versions = changes.keys().map(|block| {
            let place = u32::try_from(block + 1).expect("place");
            (place, expected(changes, key, Some(*block)))
        });
        wanted.push((
            PackKey::state_bytes(key).expect("key"),
            versions.collect::<Vec<_>>(),
        ));
    }
    let found = walk(&[]);
    assert_eq!(found[..wanted.len()], wanted);
    let codes = found[wanted.len()..]
        .iter()
        .take_while(|(key, _)| key.table() == CODES)
        .count();
    assert_eq!(codes, 8, "each code once");
    assert_eq!(found.len(), wanted.len() + codes + 120);
    for from in [1, 77, wanted.len() - 1] {
        let key = wanted[from].0;
        assert_eq!(walk(key.as_bytes()), found[from..]);
        assert_eq!(
            walk(&key.as_bytes()[..9])[0].0.as_bytes()[..9],
            key.as_bytes()[..9]
        );
    }
}

/// A key whose changes fill more than one of an era's units has every one of
/// them in the pack.
#[test]
fn a_key_an_era_splits_is_packed_whole() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut all = history(50, 2_000);
    let busy = key(&[9; 20], STORAGE, &[9; 32]);
    let changes = all.entry(busy).or_default();
    for block in 0..2_000_u64 {
        let mut value = vec![1; 32];
        value[24..].copy_from_slice(&block.to_be_bytes());
        changes.insert(block, value);
    }
    let files = eras(directory.path(), &all, 0, 1_000, 2);
    let units = files[1].file().key_units().expect("units").len();
    assert!(units > 2, "{units} units of an era hold the key");
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let pack = pack(directory.path(), &sources, PLAIN);
    let at = PackKey::state_bytes(&busy).expect("key");
    for block in 0..2_000 {
        let place = pack.place(block).expect("place");
        let (from, value) = pack.value_at(&at, place).expect("read").expect("a value");
        assert_eq!((from, value), (place, all[&busy][&block].clone()));
    }
}

/// What a pack holds depends on its window alone: not on the threads and
/// ranges it is merged in, nor on whether its eras come one by one, from
/// packs of some of them, from a base or from the pack before it.
#[test]
fn a_pack_is_the_same_however_it_is_built() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut all = history(2_500, 600);
    add_starts(&mut all, 5, 600);
    let at = directory.path();
    let files = eras(at, &all, 0, 100, 6);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let whole = pack(at, &sources, PLAIN);
    // Ranges that start at a key, between two, and in the middle of an
    // account, and ones without a key a page starts at.
    let cuts: Vec<Vec<u8>> = all
        .keys()
        .step_by(97)
        .enumerate()
        .map(|(n, key)| {
            let key = PackKey::state_bytes(key).expect("key");
            key.as_bytes()[..key.as_bytes().len() - n % 3 * 7].to_vec()
        })
        .collect();
    let ranges: How<'_> = (3, 5, &cuts);
    assert_eq!(pack(at, &sources, ranges).root(), whole.root());
    // Thousands of eras alone make a range of what comes before every key.
    let own = super::build::cuts(&sources, 1).expect("cuts");
    assert_eq!(own[0], [STATE]);
    assert_eq!(pack(at, &sources, (3, 5, &own)).root(), whole.root());
    let packed = pack(at, &sources, (9, 3, &cuts[..9]));
    assert_eq!(packed.content_root(), whole.content_root());
    assert_ne!(
        packed.root(),
        whole.root(),
        "zstd's level shows in the root"
    );
    let aside = at.join("aside");
    fs::create_dir(&aside).expect("directory");
    let content = pack_content_root(&sources, &mut |era| Ok(era_fields(era)), &aside, 3);
    assert_eq!(content.expect("content root"), whole.content_root());
    assert_eq!(fs::read_dir(&aside).expect("directory").count(), 0);

    let first = pack(at, &sources[..3], ranges);
    let second = pack(at, &sources[3..5], ranges);
    let merged = pack(
        at,
        &[
            PackSource::Pack(&first),
            PackSource::Pack(&second),
            sources[5],
        ],
        ranges,
    );
    assert_eq!(merged.root(), whole.root());

    let next = pack(
        at,
        &[PackSource::End(&first), sources[3], sources[4]],
        PLAIN,
    );
    assert!(next.whole());
    assert_eq!(next.first_block(), 300);
    let other = pack(
        at,
        &[PackSource::End(&first), PackSource::Pack(&second)],
        ranges,
    );
    assert_eq!(other.root(), next.root());
    let base = compact_eras(&files[..3], Compaction::Base, at, "base").expect("base");
    let base = EraFile::open(&at.join(&base.name), &base.root).expect("base");
    let based = pack(
        at,
        &[PackSource::Base(&base), sources[3], sources[4]],
        ranges,
    );
    assert_eq!(based.root(), next.root());
    for (key, changes) in all.iter().step_by(17) {
        let at = PackKey::state_bytes(key).expect("key");
        for block in [299, 400, 499] {
            assert_eq!(
                next.value_at(&at, next.place(block).expect("place"))
                    .expect("read")
                    .map_or_else(Vec::new, |(_, value)| value),
                expected(changes, key, Some(block)),
            );
        }
    }
}

/// A pack holds the codes its values name, by hash, and the fields of each
/// block's header.
#[test]
fn a_pack_holds_the_codes_it_names_and_its_blocks_fields() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut all = History::new();
    let account = |n| key(&[n; 20], CODE, &[0; 32]);
    all.entry(account(1)).or_default().insert(2, code(1));
    all.entry(account(1)).or_default().insert(12, code(2));
    all.entry(account(2)).or_default().insert(15, code(3));
    let files = eras(directory.path(), &all, 0, 10, 4);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let first = pack(directory.path(), &sources[..1], PLAIN);
    let next = pack(
        directory.path(),
        &[PackSource::End(&first), sources[1], sources[2], sources[3]],
        PLAIN,
    );
    let codes = |pack: &PackFile| {
        [1, 2, 3].map(|n| {
            let key = PackKey::code(&keccak256(code(n)));
            pack.value_at(&key, 0).expect("read").map(|(_, code)| code)
        })
    };
    assert_eq!(codes(&first), [Some(code(1)), None, None]);
    assert_eq!(codes(&next), [1, 2, 3].map(|n| Some(code(n))));
    let last = pack(directory.path(), &[sources[2], sources[3]], PLAIN);
    assert_eq!(codes(&last), [None, None, None]);
    for block in 10..40 {
        let (_, held) = next
            .value_at(&PackKey::block(block), 0)
            .expect("read")
            .expect("fields");
        assert_eq!(BlockFields::decode(&held), Some(fields(block)));
        assert_eq!(BlockFields::decode(&held[..held.len() - 1]), None);
        assert_eq!(BlockFields::decode(&[&held[..], &[0]].concat()), None);
    }
    assert!(
        next.value_at(&PackKey::block(9), 0)
            .expect("read")
            .is_none()
    );
    let mut later = fields(3).encode();
    later[0] |= 1 << 3;
    assert_eq!(BlockFields::decode(&later), None, "a field of a later fork");
    let held = next.block_fields(12, 14).expect("fields");
    assert_eq!(held, [12, 13, 14].map(fields));
    for (first, last) in [(9, 12), (38, 40), (40, 40)] {
        assert!(refusal(next.block_fields(first, last)).contains("lacks the fields"));
    }
}

/// Sources that leave a block out, overlap, come from another chain of
/// blocks or start with a state in their middle are refused, and so are
/// headers of other blocks.
#[test]
fn sources_that_do_not_follow_one_another_are_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let at = directory.path();
    let all = history(50, 60);
    let files = eras(at, &all, 0, 20, 3);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let build = |sources: &[PackSource<'_>]| {
        build_pack(sources, &mut |era| Ok(era_fields(era)), at, "refused", 3, 2)
    };
    for wrong in [[0, 2], [1, 0], [1, 1]] {
        let wrong = wrong.map(|n| sources[n]);
        assert!(refusal(build(&wrong)).contains("do not follow one another"));
    }
    let first = pack(at, &sources[..1], PLAIN);
    let second = pack(at, &sources[1..2], PLAIN);
    assert!(refusal(build(&[sources[0], PackSource::Pack(&first)])).contains("after its first"));
    assert!(refusal(build(&[PackSource::End(&second), sources[2]])).contains("no file it can"));
    assert!(refusal(build(&[PackSource::End(&first)])).contains("no blocks"));
    assert!(refusal(build(&[])).contains("no blocks"));
    let mut late = |era: &EraFile| {
        let mut fields = era_fields(era);
        fields[3].timestamp += 1;
        Ok(fields)
    };
    let end = build_pack(&sources, &mut late, at, "refused", 3, 2);
    assert!(refusal(end).contains("are of other blocks"));
    let mut other = |era: &EraFile| {
        let mut fields = era_fields(era);
        fields[3].hash = B256::ZERO;
        Ok(fields)
    };
    let end = build_pack(&sources, &mut other, at, "refused", 3, 2);
    assert!(refusal(end).contains("are of other blocks"));
    let left: Vec<_> = fs::read_dir(at)
        .expect("directory")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .into_string()
                .expect("name")
        })
        .filter(|name| name.contains("refused"))
        .collect();
    assert_eq!(left, [""; 0], "files left of a pack that was not built");
}

/// A pack with any one byte changed is refused at open, by the read that
/// comes across it, or by a check of the whole file.
#[test]
fn a_changed_byte_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let all = history(20, 12);
    let files = eras(directory.path(), &all, 0, 12, 1);
    let sources = [PackSource::Era(&files[0])];
    let built = pack(directory.path(), &sources, PLAIN);
    let name = fs::read_dir(directory.path())
        .expect("directory")
        .map(|entry| entry.expect("entry").path())
        .find(|path| {
            path.extension()
                .is_some_and(|extension| extension == "pack")
        })
        .expect("pack");
    let bytes = fs::read(&name).expect("pack");
    let changed = directory.path().join("changed");
    for n in 0..bytes.len() {
        let mut copy = bytes.clone();
        copy[n] ^= 1;
        fs::write(&changed, &copy).expect("copy");
        let Ok(pack) = PackFile::open(&changed, &built.root()) else {
            continue;
        };
        for (key, changes) in &all {
            let at = PackKey::state_bytes(key).expect("key");
            if let Ok(found) = pack.value_at(&at, 12) {
                assert_eq!(
                    found.map_or_else(Vec::new, |(_, value)| value),
                    expected(changes, key, Some(11))
                );
            }
        }
        assert!(pack.verify().is_err(), "byte {n} is not checked");
    }
}

/// What a pack of blocks 100 to 109 holds, by key.
type Content = BTreeMap<PackKey, Versions>;

fn small_span() -> Span {
    Span {
        chain_id: 1,
        first_block: 100,
        blocks: 10,
        first_parent: hash(99),
        last_hash: hash(109),
    }
}

/// The key of an account's `kind`, with a slot for storage and for a kind
/// of a later version.
fn small_key(kind: u8) -> PackKey {
    let mut bytes = vec![STATE];
    bytes.extend_from_slice(&key(&[7; 20], kind, &[3; 32]));
    if kind <= EXISTENCE {
        bytes.truncate(ACCOUNT_KEY_BYTES);
    }
    PackKey::from_bytes(&bytes).expect("a key")
}

/// One key of each kind, the code one of them names and the blocks' fields,
/// with a state at the start for a `whole` pack.
fn small_content(whole: bool) -> Content {
    let named = keccak256(code(1));
    let mut content = Content::from([
        (small_key(BALANCE), vec![(1, vec![5]), (3, vec![])]),
        (small_key(NONCE), vec![(1, vec![1, 0]), (10, vec![1, 1])]),
        (small_key(CODE), vec![(2, named.to_vec())]),
        (small_key(EXISTENCE), vec![(4, vec![1]), (5, vec![])]),
        (small_key(STORAGE), vec![(3, vec![9; 32]), (4, vec![9; 32])]),
        (PackKey::code(&named), vec![(0, code(1))]),
    ]);
    if whole {
        let balance = content.get_mut(&small_key(BALANCE)).expect("a balance");
        balance.insert(0, (0, vec![2]));
    }
    content.extend((100..110).map(|n| (PackKey::block(n), vec![(0, fields(n).encode())])));
    content
}

/// The pack that holds `content`, written without a look at it.
fn written(directory: &Path, whole: bool, content: &Content) -> PackFile {
    let path = directory.join("written.pack.partial");
    let span = small_span();
    let mut pages = PageWriter::default();
    for (key, versions) in content {
        pages.key(*key);
        for (place, value) in versions {
            pages.version(*place, value);
        }
    }
    let mut writer = PackWriter::create(&path, FileKind::Pack, span, whole, 3).expect("writer");
    for page in pages.finish() {
        let page = page.store(&span.last_hash, 3).expect("page");
        writer.page(&page).expect("page");
    }
    let written = writer.finish().expect("pack");
    PackFile::open(&path, &written.root.into()).expect("a pack")
}

/// A pack that holds anything a writer would not write of any window is
/// refused by a check of it, and as a part of another pack.
#[test]
fn a_pack_no_writer_writes_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let at = directory.path();
    let refused = |what: &str, whole: bool, change: &dyn Fn(&mut Content)| {
        let mut content = small_content(whole);
        change(&mut content);
        let pack = written(at, whole, &content);
        assert!(pack.verify().is_err(), "{what} passes a check");
    };
    for whole in [false, true] {
        written(at, whole, &small_content(whole))
            .verify()
            .expect("a pack as written");
    }
    let set = |kind: u8, versions: &[(u32, &[u8])]| {
        let versions: Versions = (versions.iter())
            .map(|(place, value)| (*place, value.to_vec()))
            .collect();
        move |content: &mut Content| {
            content.insert(small_key(kind), versions.clone());
        }
    };
    refused(
        "a change past the window",
        false,
        &set(BALANCE, &[(11, &[1])]),
    );
    refused(
        "a start in a pack of changes",
        false,
        &set(BALANCE, &[(0, &[1])]),
    );
    refused("a start without a value", true, &set(BALANCE, &[(0, &[])]));
    refused(
        "a balance of 33 bytes",
        false,
        &set(BALANCE, &[(1, &[1; 33])]),
    );
    refused("a leading zero", false, &set(STORAGE, &[(1, &[0, 1])]));
    refused("a nonce of 9 bytes", false, &set(NONCE, &[(1, &[1; 9])]));
    refused("half a code's hash", false, &set(CODE, &[(1, &[1; 16])]));
    refused("an existence of 2", false, &set(EXISTENCE, &[(1, &[2])]));
    refused("a code not held", false, &set(CODE, &[(1, &[1; 32])]));
    let named = PackKey::code(&keccak256(code(1)));
    let versions = |key: PackKey, versions: Versions| {
        move |content: &mut Content| {
            content.insert(key, versions.clone());
        }
    };
    refused("another code", false, &versions(named, vec![(0, code(2))]));
    refused(
        "a code that changes",
        false,
        &versions(named, vec![(0, code(1)), (1, code(1))]),
    );
    refused(
        "a code from the first block on",
        false,
        &versions(named, vec![(1, code(1))]),
    );
    let unnamed = PackKey::code(&keccak256(code(2)));
    refused(
        "a code none names",
        false,
        &versions(unnamed, vec![(0, code(2))]),
    );
    refused("a block less", false, &|content| {
        content.remove(&PackKey::block(104));
    });
    let past = PackKey::block(110);
    refused(
        "a block more",
        false,
        &versions(past, vec![(0, fields(110).encode())]),
    );
    refused("a block of a later fork", false, &|content| {
        let fields = content.get_mut(&PackKey::block(104)).expect("fields");
        fields[0].1[0] |= 1 << 3;
    });
    refused("another last block", false, &|content| {
        let mut other = fields(109);
        other.hash = B256::ZERO;
        content.insert(PackKey::block(109), vec![(0, other.encode())]);
    });

    // What a check refuses is no source of another pack either.
    let mut content = small_content(true);
    set(BALANCE, &[(11, &[1])])(&mut content);
    let source = written(at, true, &content);
    let mut none = |_: &EraFile| Ok(Vec::new());
    let end = build_pack(&[PackSource::Pack(&source)], &mut none, at, "again", 3, 1);
    assert!(refusal(end).contains("no writer writes"));
}

/// A page that goes on with versions the one before it has, or whose index
/// says that it starts elsewhere, is refused: by the writer when it can tell.
#[test]
fn pages_out_of_order_are_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let span = small_span();
    let key = small_key(BALANCE);
    let page = |places: [u32; 2], says: [u32; 2]| {
        let mut pages = PageWriter::default();
        pages.key(key);
        for place in places {
            pages.version(place, &[1]);
        }
        let mut page = pages.finish().remove(0);
        page.edges = Edges {
            first: (key, says[0]),
            last: (key, says[1]),
        };
        page.store(&span.last_hash, 3).expect("page")
    };
    let path = directory.path().join("written.pack.partial");
    let create = || PackWriter::create(&path, FileKind::Pack, span, false, 3).expect("writer");
    let mut writer = create();
    writer.page(&page([1, 5], [1, 5])).expect("the first page");
    for places in [[5, 6], [3, 8]] {
        assert!(writer.page(&page(places, places)).is_err());
    }
    let mut writer = create();
    writer.page(&page([1, 5], [1, 5])).expect("the first page");
    writer.page(&page([3, 8], [6, 8])).expect("as it says");
    let written = writer.finish().expect("pack");
    let pack = PackFile::open(&path, &written.root.into()).expect("a pack");
    assert!(refusal(pack.verify()).contains("does not lead to its pages"));
    assert!(refusal(walk(&pack, &[])).contains("out of order"));
}

/// Keys of a kind and a table of a later version are passed over by reads
/// and by a check, and only a build that would have to add to them stops.
#[test]
fn what_a_later_version_adds_is_passed_over() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut content = small_content(false);
    let later = PackKey::from_bytes(&[3, 1, 4]).expect("a key of a later table");
    content.insert(small_key(9), vec![(0, vec![0; 40]), (7, vec![])]);
    content.insert(later, vec![(2, vec![0])]);
    let pack = written(directory.path(), false, &content);
    pack.verify().expect("a pack");
    for (key, versions) in &small_content(false) {
        for (place, held) in versions {
            let found = pack.value_at(key, *place).expect("read");
            assert_eq!(found, Some((*place, held.clone())));
        }
    }
    let mut none = |_: &EraFile| Ok(Vec::new());
    let sources = [PackSource::Pack(&pack)];
    let end = build_pack(&sources, &mut none, directory.path(), "again", 3, 1);
    assert!(refusal(end).contains("a later version"));
}

/// The bytes and the content root of a pack are what the format says: a
/// change of either makes every pack written before unreadable or another.
#[test]
fn the_format_is_kept() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut pages = PageWriter::default();
    for (key, versions) in small_content(true).iter().take(5) {
        pages.key(*key);
        for (place, value) in versions {
            pages.version(*place, value);
        }
    }
    let state = pages.finish().remove(0).bytes;
    let columns = [
        // Five keys: the bytes they share, the bytes that follow, versions.
        "05".to_owned(),
        "0015151515".to_owned(),
        "1601010121".to_owned(),
        "0302010202".to_owned(),
        // Places, each after a key's first as the distance from the last.
        "000102".to_owned() + "0109" + "02" + "0401" + "0301",
        "010100".to_owned() + "0202" + "20" + "0100" + "2020",
        "00".to_owned() + &"07".repeat(20) + "00" + "01" + "02" + "03" + "06" + &"03".repeat(32),
        "0205".to_owned() + "0100" + "0101" + &hex::encode(keccak256(code(1))) + "01",
        "09".repeat(64),
    ];
    assert_eq!(hex::encode(state), columns.concat());
    assert_eq!(
        hex::encode(fields(109).encode()),
        "07".to_owned()
            + &hex::encode(hash(109))
            + "0000000000000000000000000000000000000004"
            + &hex::encode(hash(1_109))
            + "8412"
            + "ed87a70e"
            + "09400000000000000000"
            + "6d"
            + "00"
            + "92ffffffffffffffff01"
    );
    let root = |whole| written(directory.path(), whole, &small_content(whole)).content_root();
    assert_eq!(
        [root(false), root(true)].map(hex::encode),
        [
            "0eaf214d1e200fd81ea2e9412f9a0d84c1758a210dce7750828c00b5d2da9950",
            "b8e3bf66d8cd76bbe16dd13b6ed5f8c4ac590f86c395eb28d4bbabd5dc677046",
        ]
    );
}

/// An index page of more children than this version writes is read, up to
/// what a reader takes.
#[test]
fn a_reader_takes_more_children_than_a_writer_lists() {
    let page = |count: u16| {
        let children: Vec<Child> = (0..count)
            .map(|n| Child {
                separator: n.to_be_bytes().to_vec(),
                bytes: 10,
                check: [0; 16],
            })
            .collect();
        PackIndexPage::parse(&encode(8, &children), MAX_CHILDREN)
    };
    let most = u16::try_from(MAX_CHILDREN).expect("small");
    let read = page(most).expect("a page");
    assert_eq!(read.places().len(), MAX_CHILDREN);
    assert_eq!(read.places()[MAX_CHILDREN - 1].offset, 8 + 10 * 1_023);
    page(most + 1).expect_err("more than a page may");
    page(0).expect_err("no children");
}

/// A page no reader takes is not written.
#[test]
fn a_version_longer_than_a_page_may_be_is_not_written() {
    for (more, stored) in [(0, true), (1, false)] {
        let mut pages = PageWriter::default();
        pages.key(PackKey::code(&B256::ZERO));
        // The counts and the key take 37 bytes, the place one and the
        // value's length three.
        pages.version(0, &vec![1; MAX_PAGE_BYTES - 41 + more]);
        let page = pages.finish().remove(0);
        assert_eq!(page.bytes.len(), MAX_PAGE_BYTES + more);
        assert_eq!(page.store(&[0; 32], 3).is_ok(), stored);
    }
}

/// An index page closes before the pages it lists are more than a record
/// takes, which readers refuse.
#[test]
fn an_index_page_lists_no_more_than_a_record_holds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("written.pack.partial");
    let span = small_span();
    let mut writer = PackWriter::create(&path, FileKind::Pack, span, false, 3).expect("writer");
    for n in 0..65 {
        let mut pages = PageWriter::default();
        pages.key(PackKey::code(&B256::with_last_byte(n)));
        pages.version(0, &[1]);
        let page = pages.finish().remove(0);
        let mut page = page.store(&span.last_hash, 3).expect("page");
        page.frame = vec![0; MAX_PAGE_BYTES];
        writer.page(&page).expect("page");
    }
    let written = writer.finish().expect("pack");
    let pack = PackFile::open(&path, &written.root.into()).expect("a pack");
    let roots = pack.read_root_page(&pack.top().places()[0]).expect("roots");
    let listed = roots.places().iter().map(|at| {
        let page = pack.read_index_page(at).expect("an index page");
        page.places().len()
    });
    assert_eq!(listed.collect::<Vec<_>>(), [63, 2]);
}

/// A pack is no file of keys as the readers of eras, periods and bases take.
#[test]
fn a_pack_is_no_era_file() {
    let directory = tempfile::tempdir().expect("tempdir");
    let pack = written(directory.path(), false, &small_content(false));
    let path = directory.path().join("written.pack.partial");
    assert!(refusal(EraFile::open(&path, &pack.root())).contains("a pack"));
}

/// The children that may hold a range of keys from a place on lead to the
/// page of each version that counts from there on, and, but for the last page
/// an index page lists, to no page of a key's earlier versions alone.
#[test]
fn children_lead_to_every_version_from_a_place_on() {
    const BLOCKS: u64 = 1_000;
    let directory = tempfile::tempdir().expect("tempdir");
    let mut history = history(12_000, BLOCKS);
    let address: [u8; 20] = history.keys().nth(6_000).expect("a key")[..20]
        .try_into()
        .expect("an address");
    let busy = [
        key(&address, BALANCE, &[0; 32]),
        key(&address, STORAGE, &[0x80; 32]),
    ];
    for busy in busy {
        let changes = (0..BLOCKS).map(|block| (block, vec![7; 30]));
        history.insert(busy, changes.collect());
    }
    let eras = eras(directory.path(), &history, 0, BLOCKS / 2, 2);
    let sources: Vec<_> = eras.iter().map(PackSource::Era).collect();
    let pack = pack(directory.path(), &sources, PLAIN);
    let mut index = BTreeMap::new();
    for at in pack.top().places() {
        let root = pack.read_root_page(at).expect("root page");
        for at in root.places() {
            index.insert(at.offset, pack.read_index_page(at).expect("index page"));
        }
        index.insert(at.offset, root);
    }

    let end = u32::try_from(BLOCKS).expect("small");
    let account = |fill| {
        let key = key(&[fill; 20], BALANCE, &[0; 32]);
        PackKey::state_bytes(&key).expect("a key")
    };
    let of = |kind, slot| PackKey::state_bytes(&key(&address, kind, &slot)).expect("a key");
    let ranges = [
        account(0)..=account(0xff),
        of(BALANCE, [0; 32])..=of(STORAGE, [0xff; 32]),
        of(BALANCE, [0; 32])..=of(BALANCE, [0; 32]),
        of(EXISTENCE, [0; 32])..=of(EXISTENCE, [0; 32]),
        of(STORAGE, [0x80; 32])..=of(STORAGE, [0x80; 32]),
    ];
    let mut reached = Vec::new();
    for place in [0, 1, end / 2, end] {
        for keys in &ranges {
            let mut lists = 1;
            let mut reach = |last| {
                let mut pages: Vec<_> = pack.top().children(keys, place..=last).collect();
                for _ in 0..2 {
                    lists += pages.len();
                    pages = (pages.iter())
                        .flat_map(|at| index[&at.offset].children(keys, place..=last))
                        .collect();
                }
                pages
            };
            let alone = reach(place);
            let pages = reach(u32::MAX);
            let (mut wanted, mut wanted_alone) = (Vec::new(), Vec::new());
            let held = (history.iter())
                .map(|(key, changes)| (PackKey::state_bytes(key).expect("a key"), changes))
                .filter(|(key, _)| keys.contains(key));
            for (key, changes) in held {
                let later = (changes.keys())
                    .map(|block| u32::try_from(block + 1).expect("small"))
                    .filter(|at| *at > place);
                for (n, place) in std::iter::once(place).chain(later).enumerate() {
                    let mut at = pack.top().child(&key, place);
                    for _ in 0..2 {
                        at = at.and_then(|at| index[&at.offset].child(&key, place));
                    }
                    wanted.extend(at.map(|at| at.offset));
                    if n == 0 {
                        wanted_alone.extend(at.map(|at| at.offset));
                    }
                }
            }
            for (pages, mut wanted) in [(&pages, wanted), (&alone, wanted_alone)] {
                wanted.sort_unstable();
                wanted.dedup();
                let offsets: Vec<_> = pages.iter().map(|at| at.offset).collect();
                assert!(offsets.is_sorted(), "{keys:?} from {place}");
                let missed = wanted.iter().find(|at| !offsets.contains(at));
                assert_eq!(missed, None, "{keys:?} from {place}");
                let spare = offsets.len() - wanted.len();
                assert!(
                    spare <= lists,
                    "{spare} pages more of {keys:?} from {place}"
                );
            }
            reached.push((pages.len(), alone.len()));
        }
    }
    // From the last place on, a busy key is its last page, and at any place
    // the one that holds it and the one it goes on into.
    let of_busy = |place: usize| (reached[5 * place + 2], reached[5 * place + 4]);
    assert_eq!(of_busy(3), ((1, 1), (1, 1)));
    let ((first, alone), (second, also_alone)) = of_busy(0);
    assert!(first > 5 && second > 5, "{reached:?}");
    assert!(alone < 3 && also_alone < 3, "{reached:?}");
    assert!(reached[15 + 1].0 + 8 < reached[1].0, "{reached:?}");
}
