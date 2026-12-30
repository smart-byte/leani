use std::{collections::BTreeMap, path::Path};

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use alloy_trie::{
    HashBuilder, KECCAK_EMPTY, Nibbles, TrieAccount,
    proof::verify_proof,
    root::{state_root, storage_root},
};

use super::{
    build::{Limits, build_with},
    trie::{Leaf, Level, history, root},
    *,
};
use crate::{
    CorpusError, ManifestFile, PackFile,
    pack::{
        PackIndexPage, PackSource,
        index::{Child, encode},
        tests::{History, Numbers, code, eras, hash},
    },
    v1::{BALANCE, CODE, EXISTENCE, NONCE, STORAGE, key},
};

/// The root of a trie of `leaves`, in order.
fn root_of(leaves: &[(B256, Vec<u8>)]) -> B256 {
    let mut builder = HashBuilder::default();
    for (key, value) in leaves {
        builder.add_leaf(Nibbles::unpack(key), value);
    }
    builder.root()
}

/// Check that `nodes` alone prove that the trie with root `root` holds
/// `value` for what hashes to `key`.
fn verify(root: B256, key: B256, value: Option<Vec<u8>>, nodes: &[Bytes]) {
    verify_proof(root, Nibbles::unpack(key), value, nodes).expect("a proof");
}

/// A trie's root after every change is that of its leaves then, whether the
/// keys part early or late, with nodes short enough to be held as they are,
/// and with leaves that come and go.
#[test]
fn a_history_has_the_root_of_the_leaves_at_every_place() {
    let mut numbers = Numbers(1);
    for shared in [0, 1, 7, 30, 31] {
        for count in [1, 2, 3, 40, 200] {
            let mut leaves = BTreeMap::new();
            for _ in 0..count {
                let mut key = B256::repeat_byte(0x5a);
                for byte in &mut key[shared..] {
                    *byte = u8::try_from(numbers.below(256)).expect("a byte");
                }
                let mut versions = Vec::new();
                for place in 0..30_u8 {
                    if numbers.below(4) == 0 {
                        let length = usize::try_from(numbers.below(3) * 20).expect("small");
                        let value = (length > 0).then(|| vec![7 + place; length / 19].into());
                        versions.push((u32::from(place), value));
                    }
                }
                leaves.insert(key, versions);
            }
            let of = |prefix: Option<u8>| {
                (leaves.iter())
                    .filter(|(key, _)| prefix.is_none_or(|prefix| key[0] == prefix))
                    .map(|(key, versions)| Leaf {
                        key: *key,
                        versions: versions.clone(),
                    })
                    .collect::<Vec<_>>()
            };
            let whole = history(of(None), 0);
            let mut parts: Vec<_> = (0..=u8::MAX)
                .map(|part| (part, history(of(Some(part)), 2).into_iter().peekable()))
                .collect();
            let mut level = Level::new(0);
            for place in 0..30 {
                let held: Vec<(B256, Vec<u8>)> = (leaves.iter())
                    .filter_map(|(key, versions)| {
                        let (_, value) = versions.iter().rfind(|(at, _)| *at <= place)?;
                        Some((*key, value.as_ref()?.to_vec()))
                    })
                    .collect();
                let wanted = root_of(&held);
                let node = whole.iter().rfind(|(at, _)| *at <= place);
                let node = node.and_then(|(_, node)| node.as_ref());
                assert_eq!(root(node), wanted, "{count} of {shared} at {place}");
                for (part, changes) in &mut parts {
                    if let Some((_, node)) = changes.next_if(|(at, _)| *at == place) {
                        level.set(*part, node);
                    }
                }
                assert_eq!(root(level.node().as_ref()), wanted, "in parts at {place}");
            }
        }
    }
}

/// An account as a test's chain has it after a block.
#[derive(Clone, Default)]
struct Held {
    account: TrieAccount,
    exists: bool,
    /// Its slots and what they hold, by their hashed keys.
    slots: BTreeMap<B256, (B256, U256)>,
}

/// The accounts a test's chain has after each block, by their hashed
/// addresses, from the block before its first on, with the state roots.
struct Chain {
    states: Vec<BTreeMap<B256, Held>>,
    roots: Vec<B256>,
}

impl Chain {
    fn new(all: &History, blocks: u64) -> Self {
        let mut state = BTreeMap::<B256, Held>::new();
        let (mut states, mut roots) = (vec![state.clone()], vec![EMPTY_ROOT_HASH]);
        for block in 0..blocks {
            for (key, changes) in all {
                let Some(value) = changes.get(&block) else {
                    continue;
                };
                let held = state.entry(keccak256(&key[..20])).or_default();
                let word = U256::from_be_slice;
                match key[20] {
                    BALANCE => held.account.balance = word(value),
                    NONCE => held.account.nonce = word(value).to(),
                    CODE if value.is_empty() => held.account.code_hash = KECCAK_EMPTY,
                    CODE => held.account.code_hash = keccak256(value),
                    EXISTENCE => held.exists = !value.is_empty(),
                    _ => {
                        let slot = B256::from_slice(&key[21..]);
                        held.slots.insert(keccak256(slot), (slot, word(value)));
                    }
                }
            }
            for held in state.values_mut() {
                held.slots.retain(|_, (_, value)| !value.is_zero());
                let slots = held.slots.iter().map(|(key, (_, value))| (*key, *value));
                held.account.storage_root = storage_root(slots);
            }
            state.retain(|_, held| held.exists || held.account != TrieAccount::default());
            let accounts = state.iter().map(|(key, held)| (*key, held.account));
            roots.push(state_root(accounts));
            states.push(state.clone());
        }
        Self { states, roots }
    }

    /// Check that `proven` proves what `address` and `slots` hold after the
    /// block at `place`.
    fn check(&self, address: &Address, slots: &[B256], place: usize, proven: &ProvenState) {
        let key = keccak256(address);
        let held = self.states[place].get(&key);
        let account = held.map(|held| held.account);
        assert_eq!(
            (proven.state_root, proven.account),
            (self.roots[place], account)
        );
        let leaf = account.map(alloy_rlp::encode);
        verify(proven.state_root, key, leaf, &proven.account_proof);
        assert_eq!(proven.storage.len(), slots.len());
        for (slot, (value, nodes)) in slots.iter().zip(&proven.storage) {
            let key = keccak256(slot);
            let word = held.and_then(|held| held.slots.get(&key));
            assert_eq!(*value, word.map_or(U256::ZERO, |(_, word)| *word));
            let root = account.map_or(EMPTY_ROOT_HASH, |account| account.storage_root);
            verify(
                root,
                key,
                word.map(|(_, word)| alloy_rlp::encode(word)),
                nodes,
            );
        }
    }
}

const LARGE: Address = Address::repeat_byte(0x33);
const MIDDLE: Address = Address::repeat_byte(0x99);
const BLOCKS: u64 = 45;
/// Slots whose hashes part at the ninth nibble: the branch there holds small
/// values' leaves as they are.
const NEAR: [u64; 2] = [228_049, 246_446];

/// Accounts of all sorts over [`BLOCKS`] blocks: small ones, one that exists
/// empty for a while, and two contracts of 1,200 and 150 slots and those of
/// [`NEAR`].
fn chain() -> History {
    let mut numbers = Numbers(7);
    let mut all = crate::pack::tests::history(600, BLOCKS);
    // A nonce of a chain fits 64 bits.
    let empty = [0x44; 20];
    all.insert(
        key(&empty, EXISTENCE, &[0; 32]),
        [(5, vec![1]), (31, vec![])].into(),
    );
    for (address, slots) in [(LARGE, 1_200_u16), (MIDDLE, 150)] {
        all.insert(key(&address.0.0, NONCE, &[0; 32]), [(2, vec![1])].into());
        all.insert(key(&address.0.0, CODE, &[0; 32]), [(2, code(3))].into());
        for slot in 0..slots {
            let [high, low] = slot.to_be_bytes();
            let slot = keccak256([address.0[0], low, high]);
            let changes = all.entry(key(&address.0.0, STORAGE, &slot.0)).or_default();
            for _ in 0..=numbers.below(4) {
                let byte = u8::try_from(numbers.below(4)).expect("small");
                let value = vec![byte; usize::from(byte) * 9];
                changes.insert(2 + numbers.below(BLOCKS - 2), value);
            }
        }
        for (block, slot) in (3..).zip(NEAR) {
            let slot = B256::from(U256::from(slot));
            let changes = [(block, vec![7]), (30, Vec::new()), (32, vec![8])];
            all.insert(key(&address.0.0, STORAGE, &slot.0), changes.into());
        }
    }
    // Written, but never with a value: they make no storage a large one.
    for slot in 0..SMALL.kept {
        let slot = keccak256(slot.to_be_bytes());
        let changes = [(4, Vec::new())];
        all.insert(key(&MIDDLE.0.0, STORAGE, &slot.0), changes.into());
    }
    all
}

/// Where a test's keys are cut: the contracts' slots, and among the small
/// accounts.
fn starts(all: &History) -> Vec<Vec<u8>> {
    (all.keys().step_by(20))
        .filter_map(PackKey::state_bytes)
        .map(|key| key.as_bytes().to_vec())
        .collect()
}

/// Small enough that the chain's contracts are cut, one's trie is kept and
/// its groups have more rows than one.
const SMALL: Limits = Limits {
    range: 4,
    wide: 8,
    kept: 1_000,
    row: 600,
    stretch: 500,
};

fn build(
    directory: &Path,
    sources: &[PackSource<'_>],
    starts: Vec<Vec<u8>>,
    roots: &[B256],
    threads: usize,
) -> Result<ManifestFile, CorpusError> {
    let mut asked = 0;
    let first = match sources[0] {
        PackSource::End(pack) => pack.last_block() + 1,
        PackSource::Pack(pack) => pack.span().first_block,
        _ => 0,
    };
    let mut root = |block: u64| {
        let place = usize::try_from(block + 1).expect("place");
        assert_eq!(block, first.max(1) - 1 + asked, "in order");
        asked += 1;
        Ok(Some(roots[place]))
    };
    build_with(
        sources, starts, &mut root, directory, "proofs", threads, &SMALL,
    )
}

fn open(directory: &Path, built: &ManifestFile) -> ProofFile {
    ProofFile::open(&directory.join(&built.name), &built.root).expect("a proof file")
}

/// A proof is the nodes a trie of all leaves has on the way, for accounts
/// and slots it holds and ones it does not, after every block; from a file
/// that starts at genesis as from one that starts where a pack ends, and of
/// a contract with a trie of its own as of one that is hashed whole.
#[test]
fn a_proof_is_the_nodes_on_the_way() {
    let directory = tempfile::tempdir().expect("tempdir");
    let at = directory.path();
    let all = chain();
    let chain = Chain::new(&all, BLOCKS);
    let files = eras(at, &all, 0, 15, 3);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let whole = open_pack(at, &sources[..1]);
    let later = [PackSource::End(&whole), sources[1], sources[2]];
    let small: Vec<Address> = (all.keys().step_by(90))
        .map(|key| Address::from_slice(&key[..20]))
        .collect();
    for (sources, first, step) in [(&sources[..], 0, 1), (&later[..], 15, 4)] {
        let built = build(at, sources, starts(&all), &chain.roots, 3).expect("proofs");
        assert_eq!((built.first_block, built.last_block), (first, BLOCKS - 1));
        let file = open(at, &built);
        assert!(!file.proves(BLOCKS) && file.proves(BLOCKS - 1));
        assert_eq!(file.last_hash(), B256::from(hash(BLOCKS - 1)));
        for block in (first.max(1) - 1..BLOCKS).step_by(step) {
            let place = usize::try_from(block + 1).expect("place");
            let other = B256::repeat_byte(u8::try_from(place).expect("small"));
            let probe = small[place % small.len()];
            for address in [LARGE, MIDDLE, probe, Address::from_word(other)] {
                let asked: Vec<B256> = (all.range(key(&address.0.0, STORAGE, &[0; 32])..))
                    .skip(place)
                    .step_by(23)
                    .take(5)
                    .map(|(key, _)| B256::from_slice(&key[21..]))
                    .chain(NEAR.map(|slot| B256::from(U256::from(slot))))
                    .chain([other])
                    .collect();
                let storage = || {
                    assert_ne!(address, LARGE, "it has a trie of its own");
                    let held = chain.states[place].get(&keccak256(address));
                    let slots = held.iter().flat_map(|held| held.slots.values().copied());
                    Ok::<_, CorpusError>(slots.chain([(B256::ZERO, U256::ZERO)]).collect())
                };
                let proven = file.prove(&address, &asked, block, storage);
                chain.check(&address, &asked, place, &proven.expect("a proof"));
            }
        }
    }
}

fn open_pack(directory: &Path, sources: &[PackSource<'_>]) -> PackFile {
    crate::pack::tests::pack(directory, sources, crate::pack::tests::PLAIN)
}

/// What a file holds depends on its window alone, not on the threads, where
/// the keys are cut, whether they come from packs or whether a pack that
/// comes before the window holds what is gone by its start.
#[test]
fn a_proof_file_is_the_same_however_it_is_built() {
    let directory = tempfile::tempdir().expect("tempdir");
    let at = directory.path();
    let all = chain();
    let chain = Chain::new(&all, BLOCKS);
    let files = eras(at, &all, 0, 15, 3);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    let built = build(at, &sources, starts(&all), &chain.roots, 1).expect("proofs");
    let (first, rest) = (open_pack(at, &sources[..2]), open_pack(at, &sources[2..]));
    let packs = [PackSource::Pack(&first), PackSource::Pack(&rest)];
    let cuts = [starts(&all), Vec::new()];
    for (sources, threads, cuts) in [(&sources[..], 5, &cuts[0]), (&packs[..], 4, &cuts[1])] {
        let again = build(at, sources, cuts.clone(), &chain.roots, threads).expect("proofs");
        assert_eq!(again, built);
    }
    let later = open_pack(at, &[PackSource::End(&first), sources[2]]);
    let after = [PackSource::End(&first), sources[2]];
    let after = build(at, &after, starts(&all), &chain.roots, 2).expect("proofs");
    let own = [PackSource::Pack(&later)];
    let own = build(at, &own, Vec::new(), &chain.roots, 2).expect("proofs");
    assert_eq!(own, after);
    std::fs::remove_file(at.join(&own.name)).expect("the later proofs");
    assert_eq!(
        built.content_root.map(hex::encode).as_deref(),
        Some("59e26c77bc0ad2556fdfc39888cc2ce1359e5f63ee96e1872ddd0b31f4842c26"),
        "a change of the format makes every proof file unreadable"
    );
    let proofs = at.join(&built.name);
    let refused = PackFile::open(&proofs, &built.root).expect_err("no pack");
    assert!(
        refused.to_string().contains("a state proof file"),
        "{refused}"
    );
    let pack = at.join(format!("pack-{:x}.pack", first.root()));
    let refused = ProofFile::open(&pack, &first.root()).expect_err("no proofs");
    assert!(refused.to_string().contains("a pack"), "{refused}");
    let left: Vec<_> = std::fs::read_dir(at)
        .expect("directory")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .into_string()
                .expect("name")
        })
        .filter(|name| name.contains("proofs") && *name != built.name)
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

/// Of a leaf that changes in most blocks a read takes the pages that hold it
/// at its place, not all it has.
#[test]
fn a_leafs_other_versions_are_passed_over() {
    let key = leaf_key(ACCOUNTS, &B256::repeat_byte(0x5a));
    let at = |place: u32| [key.as_bytes(), &place.to_be_bytes()].concat();
    let separators = [
        vec![TRIES],
        at(200),
        at(400),
        at(600),
        vec![TRIES, 0xff, 0xff, 0xff, 0xff],
    ];
    let children = separators.map(|separator| Child {
        separator,
        bytes: 100,
        check: [0; 16],
    });
    let page = PackIndexPage::parse(&encode(0, &children), 8).expect("an index page");
    let keys = key..=key;
    for (place, wanted) in [(0, 0), (199, 0), (200, 1), (399, 1), (400, 2), (599, 2)] {
        let pages = page.children(&keys, place..=place);
        // The one its last versions are in may go on with other keys.
        let read: Vec<_> = pages.map(|at| at.offset / 100).collect();
        assert_eq!(read, [wanted, 3], "at {place}");
    }
}

/// A block whose header has another state root stops the build, which leaves
/// nothing behind.
#[test]
fn a_state_no_header_commits_to_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let at = directory.path();
    let all = chain();
    let chain = Chain::new(&all, BLOCKS);
    let files = eras(at, &all, 0, 15, 3);
    let sources: Vec<PackSource<'_>> = files.iter().map(PackSource::Era).collect();
    for block in [0, 26, BLOCKS - 1] {
        let mut roots = chain.roots.clone();
        roots[usize::try_from(block + 1).expect("place")] = B256::ZERO;
        let refused = build(at, &sources, starts(&all), &roots, 2).expect_err("refused");
        let message = format!("the state after block {block} hashes to");
        assert!(refused.to_string().contains(&message), "{refused}");
    }
    let refused = build(at, &sources[1..], starts(&all), &chain.roots, 2).expect_err("refused");
    assert!(refused.to_string().contains("the whole state"), "{refused}");
    let left = std::fs::read_dir(at).expect("directory");
    assert_eq!(left.count(), 2 * files.len(), "the era files");
    let empty = eras(at, &History::new(), 0, 15, 1);
    let roots = [EMPTY_ROOT_HASH; 16];
    let refused = build(at, &[PackSource::Era(&empty[0])], Vec::new(), &roots, 2);
    let refused = refused.expect_err("no state").to_string();
    assert!(refused.contains("has any state"), "{refused}");
}
