//! Index pages, units, filter chunks and codes that point reads took, kept
//! across reads: pages decoded, key and lean units parsed, address units
//! decoded, chunks as read and codes checked against their hash.

use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, Mutex, PoisonError},
};

use alloy_primitives::{B256, Bytes};

use crate::v1::{Child, Group, GroupChange, Header, LeanRecord, LeanSlot};

/// Decoded index pages, parsed units and checked filter chunks of any corpus
/// files, by file root and offset, era lists by index root and fingerprint,
/// and codes by their hash, all under one byte budget. A record read again
/// moves to the young generation. Before exceeding half the budget, the
/// young generation replaces the old one, so the records stay within budget.
#[derive(Debug)]
pub struct RecordCache {
    inner: Mutex<Generations<Slot, Record>>,
}

type Slot = (B256, u64);

/// Where a code is kept, under its hash: no record lies at the last offset.
const CODE_OFFSET: u64 = u64::MAX;

#[derive(Clone, Debug)]
enum Record {
    Unit(Arc<Vec<u8>>),
    Chunk(Arc<Vec<u8>>),
    /// A filter's chunk hashes, apart from its chunks: a file may place a
    /// chunk where another record's payload starts.
    Hashes(Arc<Vec<u8>>),
    /// A decoded index page and the bytes it holds.
    Page(Arc<Vec<Child>>, u64),
    Top(Arc<(u8, Vec<Child>)>, u64),
    Eras(Arc<[u64]>),
    /// A key unit's groups and the bytes they hold.
    Groups(Arc<Vec<(Group, bool)>>, u64),
    /// A lean unit's records and the bytes they hold.
    Lean(Arc<Vec<LeanRecord>>, u64),
    /// A header chunk's blocks: each one's hash, timestamp and state root.
    Headers(Arc<Vec<Header>>),
    /// A code that hashes to the hash it is kept by.
    Code(Bytes),
}

impl Record {
    fn bytes(&self) -> u64 {
        match self {
            Self::Unit(bytes) | Self::Chunk(bytes) | Self::Hashes(bytes) => bytes.len() as u64,
            Self::Code(code) => code.len() as u64,
            Self::Headers(headers) => (headers.len() * size_of::<Header>()) as u64,
            Self::Page(_, bytes)
            | Self::Top(_, bytes)
            | Self::Groups(_, bytes)
            | Self::Lean(_, bytes) => *bytes,
            // Even an empty list occupies a cache entry.
            Self::Eras(eras) => {
                (size_of::<Slot>() + size_of::<Self>() + size_of_val(eras.as_ref())) as u64
            }
        }
    }
}

/// A byte-budgeted cache with two generations. Reads of older entries
/// promote them to the younger generation. When the next entry would
/// exceed its half of the budget, the young generation replaces the old.
#[derive(Debug)]
pub struct Generations<K, V> {
    half: u64,
    charge: fn(&V) -> u64,
    young: HashMap<K, V>,
    young_bytes: u64,
    old: HashMap<K, V>,
}

impl RecordCache {
    /// A cache that holds at most `budget` bytes of decoded records.
    #[must_use]
    pub fn new(budget: u64) -> Self {
        Self {
            inner: Mutex::new(Generations::new(budget, Record::bytes)),
        }
    }

    fn get(&self, slot: &Slot) -> Option<Record> {
        let (record, dropped) = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .promote(slot);
        drop(dropped);
        record
    }

    fn insert(&self, slot: Slot, record: Record) {
        let dropped = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .add(slot, record);
        drop(dropped);
    }

    pub(crate) fn unit(&self, root: &B256, offset: u64) -> Option<Arc<Vec<u8>>> {
        match self.get(&(*root, offset))? {
            Record::Unit(unit) => Some(unit),
            _ => None,
        }
    }

    pub(crate) fn insert_unit(&self, root: &B256, offset: u64, unit: Arc<Vec<u8>>) {
        self.insert((*root, offset), Record::Unit(unit));
    }

    pub(crate) fn chunk(&self, root: &B256, offset: u64) -> Option<Arc<Vec<u8>>> {
        match self.get(&(*root, offset))? {
            Record::Chunk(chunk) => Some(chunk),
            _ => None,
        }
    }

    pub(crate) fn insert_chunk(&self, root: &B256, offset: u64, chunk: Arc<Vec<u8>>) {
        self.insert((*root, offset), Record::Chunk(chunk));
    }

    pub(crate) fn hashes(&self, root: &B256, offset: u64) -> Option<Arc<Vec<u8>>> {
        match self.get(&(*root, offset))? {
            Record::Hashes(hashes) => Some(hashes),
            _ => None,
        }
    }

    pub(crate) fn insert_hashes(&self, root: &B256, offset: u64, hashes: Arc<Vec<u8>>) {
        self.insert((*root, offset), Record::Hashes(hashes));
    }

    pub(crate) fn page(&self, root: &B256, offset: u64) -> Option<Arc<Vec<Child>>> {
        match self.get(&(*root, offset))? {
            Record::Page(page, _) => Some(page),
            _ => None,
        }
    }

    pub(crate) fn insert_page(&self, root: &B256, offset: u64, page: Arc<Vec<Child>>) {
        let bytes = Self::page_bytes(&page);
        self.insert((*root, offset), Record::Page(page, bytes));
    }

    fn page_bytes(page: &[Child]) -> u64 {
        page.iter()
            .map(|child| (size_of::<Child>() + child.separator.capacity()) as u64)
            .sum()
    }

    pub(crate) fn top(&self, root: &B256, offset: u64) -> Option<Arc<(u8, Vec<Child>)>> {
        match self.get(&(*root, offset))? {
            Record::Top(top, _) => Some(top),
            _ => None,
        }
    }

    pub(crate) fn insert_top(&self, root: &B256, offset: u64, top: Arc<(u8, Vec<Child>)>) {
        let bytes = Self::page_bytes(&top.1) + size_of_val(&*top) as u64;
        self.insert((*root, offset), Record::Top(top, bytes));
    }

    // A fingerprint can coincide with a file offset. The record kind
    // distinguishes the two even if one displaces the other.
    pub(crate) fn eras(&self, root: &B256, fingerprint: [u8; 8]) -> Option<Arc<[u64]>> {
        match self.get(&(*root, u64::from_be_bytes(fingerprint)))? {
            Record::Eras(eras) => Some(eras),
            _ => None,
        }
    }

    pub(crate) fn insert_eras(&self, root: &B256, fingerprint: [u8; 8], eras: &[u64]) {
        self.insert(
            (*root, u64::from_be_bytes(fingerprint)),
            Record::Eras(eras.into()),
        );
    }

    pub(crate) fn groups(&self, root: &B256, offset: u64) -> Option<Arc<Vec<(Group, bool)>>> {
        match self.get(&(*root, offset))? {
            Record::Groups(groups, _) => Some(groups),
            _ => None,
        }
    }

    pub(crate) fn insert_groups(&self, root: &B256, offset: u64, groups: Arc<Vec<(Group, bool)>>) {
        let held = groups.capacity() * size_of::<(Group, bool)>()
            + groups
                .iter()
                .map(|(group, _)| {
                    group.preimages.capacity() * size_of::<Vec<u8>>()
                        + group.preimages.iter().map(Vec::capacity).sum::<usize>()
                        + group.changes.capacity() * size_of::<GroupChange>()
                        + group
                            .changes
                            .iter()
                            .map(|change| change.value.capacity())
                            .sum::<usize>()
                })
                .sum::<usize>();
        self.insert((*root, offset), Record::Groups(groups, held as u64));
    }

    pub(crate) fn lean(&self, root: &B256, offset: u64) -> Option<Arc<Vec<LeanRecord>>> {
        match self.get(&(*root, offset))? {
            Record::Lean(records, _) => Some(records),
            _ => None,
        }
    }

    pub(crate) fn insert_lean(&self, root: &B256, offset: u64, records: Arc<Vec<LeanRecord>>) {
        let held = records.capacity() * size_of::<LeanRecord>()
            + records
                .iter()
                .map(|record| {
                    let account = &record.account;
                    account.balance.as_ref().map_or(0, Vec::capacity)
                        + account.nonce.as_ref().map_or(0, Vec::capacity)
                        + account.storage.capacity() * size_of::<LeanSlot>()
                        + account
                            .storage
                            .iter()
                            .map(|slot| {
                                slot.preimages.capacity() * size_of::<Vec<u8>>()
                                    + slot.preimages.iter().map(Vec::capacity).sum::<usize>()
                                    + slot.value.capacity()
                            })
                            .sum::<usize>()
                })
                .sum::<usize>();
        self.insert((*root, offset), Record::Lean(records, held as u64));
    }

    pub(crate) fn header_chunk(&self, root: &B256, offset: u64) -> Option<Arc<Vec<Header>>> {
        match self.get(&(*root, offset))? {
            Record::Headers(headers) => Some(headers),
            _ => None,
        }
    }

    pub(crate) fn insert_header_chunk(&self, root: &B256, offset: u64, headers: Arc<Vec<Header>>) {
        self.insert((*root, offset), Record::Headers(headers));
    }

    pub(crate) fn code(&self, hash: &B256) -> Option<Bytes> {
        match self.get(&(*hash, CODE_OFFSET))? {
            Record::Code(code) => Some(code),
            _ => None,
        }
    }

    /// Keep `code`, which must hash to `hash`, for any file to read.
    pub(crate) fn insert_code(&self, hash: &B256, code: Bytes) {
        self.insert((*hash, CODE_OFFSET), Record::Code(code));
    }
}

impl<K: Copy + Eq + Hash, V: Clone> Generations<K, V> {
    /// Keep up to `budget` bytes. The deterministic charge of a value must
    /// stay the same while it is held. Each entry costs at least one byte.
    #[must_use]
    pub fn new(budget: u64, charge: fn(&V) -> u64) -> Self {
        Self {
            half: budget / 2,
            charge,
            young: HashMap::new(),
            young_bytes: 0,
            old: HashMap::new(),
        }
    }

    /// Keep up to `budget` bytes from here on; a smaller one takes effect as
    /// values are added.
    pub const fn set_budget(&mut self, budget: u64) {
        self.half = budget / 2;
    }

    /// Return the cached value and renew it, or `None` if it is absent.
    pub fn get(&mut self, slot: &K) -> Option<V> {
        self.promote(slot).0
    }

    /// Cache a value, replacing any previous one at the key. A value
    /// larger than half the budget leaves the cache unchanged.
    pub fn insert(&mut self, slot: K, record: V) {
        drop(self.add(slot, record));
    }

    /// As [`Self::get`], with the generation that makes way, if one does, for
    /// the caller to free once it has let go of the lock.
    pub fn promote(&mut self, slot: &K) -> (Option<V>, Option<HashMap<K, V>>) {
        if let Some(record) = self.young.get(slot) {
            return (Some(record.clone()), None);
        }
        let Some(record) = self.old.remove(slot) else {
            return (None, None);
        };
        let dropped = self.add(*slot, record.clone());
        (Some(record), dropped)
    }

    /// As [`Self::insert`], with the generation that makes way, for the caller
    /// to free once it has let go of the lock: a generation may be millions of
    /// allocations. `None` when none does, also for a value too large to
    /// cache.
    pub fn add(&mut self, slot: K, record: V) -> Option<HashMap<K, V>> {
        let bytes = (self.charge)(&record).max(1);
        if bytes > self.half {
            return None;
        }
        if let Some(replaced) = self.young.remove(&slot) {
            self.young_bytes -= (self.charge)(&replaced).max(1);
        }
        let retired = (self.young_bytes > self.half - bytes).then(|| {
            self.young_bytes = 0;
            std::mem::replace(&mut self.old, std::mem::take(&mut self.young))
        });
        self.young.insert(slot, record);
        self.young_bytes += bytes;
        retired
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use alloy_primitives::{B256, Bytes};

    use super::{Generations, RecordCache};
    use crate::v1::{Child, Group, GroupChange, KEY_BYTES, LeanRecord, LeanSlot, Location};

    const VALUES: usize = 4_096;
    const VALUE: usize = 256;

    #[test]
    fn a_larger_budget_keeps_what_the_smaller_one_would_drop() {
        let mut cache = Generations::new(4, |value: &u64| *value);
        for (budget, all) in [(4, false), (16, true), (4, false)] {
            cache.set_budget(budget);
            (0..8).for_each(|key| cache.insert(key, 1));
            assert_eq!((0..8).all(|key| cache.get(&key).is_some()), all);
        }
    }

    #[test]
    fn promotion_and_replacement_use_the_current_charge() {
        let mut cache = Generations::new(10, |value: &u64| *value);
        cache.insert(0, 3);
        cache.insert(0, 2);
        cache.insert(1, 3);
        assert_eq!(cache.young_bytes, 5);
        cache.insert(2, 3);
        assert_eq!(cache.get(&0), Some(2));
        cache.insert(0, 6);
        cache.insert(3, 0);
        assert_eq!(cache.get(&1), None);
        assert_eq!(cache.get(&0), Some(2));
        assert_eq!(cache.young_bytes, 3);

        let mut empty = Generations::new(0, |_: &u64| 0);
        empty.insert(0, 0);
        assert_eq!(empty.get(&0), None);
    }

    #[test]
    fn both_generations_fit_the_budget_when_the_last_unit_crosses_half() {
        let cache = RecordCache::new(100);
        let mut units = Vec::new();
        for offset in 0..3 {
            let unit = Arc::new(vec![1; 40]);
            units.push(Arc::downgrade(&unit));
            cache.insert_unit(&B256::ZERO, offset, unit);
        }
        let retained: usize = units
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .map(|unit| unit.len())
            .sum();
        assert!(retained <= 100, "retained {retained} bytes");
        assert!(cache.unit(&B256::ZERO, 2).is_some());
    }

    /// A filter's chunk hashes and a chunk kept at one offset are not taken
    /// for each other.
    #[test]
    fn chunk_hashes_are_not_served_as_a_chunk() {
        let (cache, root) = (RecordCache::new(1 << 20), B256::ZERO);
        cache.insert_hashes(&root, 16, Arc::new(vec![1; 32]));
        assert_eq!(cache.chunk(&root, 16), None);
        assert_eq!(cache.hashes(&root, 16), Some(Arc::new(vec![1; 32])));
    }

    #[test]
    fn empty_era_lists_take_space_and_do_not_alias_records() {
        let (cache, root) = (RecordCache::new(1024), B256::ZERO);
        for id in 0..64_u64 {
            cache.insert_eras(&root, id.to_be_bytes(), &[]);
        }
        assert!(cache.eras(&root, [0; 8]).is_none());
        let last = 63_u64.to_be_bytes();
        assert!(cache.eras(&root, last).expect("negative").is_empty());
        assert!(cache.unit(&root, 63).is_none());
        cache.insert_unit(&root, 63, Arc::new(vec![42]));
        assert!(cache.eras(&root, last).is_none());
        assert_eq!(&**cache.unit(&root, 63).expect("unit"), &[42]);
    }

    /// Eight records, each holding 1 MiB of values, through a cache of
    /// 4 MiB: the first is dropped, the last kept.
    fn counts_what_it_holds(
        insert: impl Fn(&RecordCache, &B256),
        kept: impl Fn(&RecordCache, &B256) -> bool,
    ) {
        let cache = RecordCache::new(4 << 20);
        let roots: Vec<B256> = (0..8).map(B256::repeat_byte).collect();
        for root in &roots {
            insert(&cache, root);
        }
        assert!(!kept(&cache, &roots[0]), "the first record is dropped");
        assert!(kept(&cache, &roots[7]), "the last record is kept");
    }

    #[test]
    fn records_count_the_bytes_their_values_hold() {
        let at = Location {
            offset: 0,
            bytes: 0,
            hash: [0; 32],
        };
        let child = Child {
            separator: vec![0; VALUE],
            ordinal: 0,
            keys: 0,
            at,
        };
        counts_what_it_holds(
            |cache, root| cache.insert_page(root, 0, Arc::new(vec![child.clone(); VALUES])),
            |cache, root| cache.page(root, 0).is_some(),
        );
        counts_what_it_holds(
            |cache, root| cache.insert_top(root, 0, Arc::new((1, vec![child.clone(); VALUES]))),
            |cache, root| cache.top(root, 0).is_some(),
        );
        counts_what_it_holds(
            |cache, root| cache.insert_eras(root, [0; 8], &vec![0; (1 << 20) / size_of::<u64>()]),
            |cache, root| cache.eras(root, [0; 8]).is_some(),
        );
        let change = GroupChange {
            offset: 0,
            index: 0,
            value: vec![0; VALUE],
        };
        counts_what_it_holds(
            |cache, root| {
                let group = Group {
                    key: [0; KEY_BYTES],
                    preimages: Vec::new(),
                    changes: vec![change.clone(); VALUES],
                };
                cache.insert_groups(root, 0, Arc::new(vec![(group, false)]));
            },
            |cache, root| cache.groups(root, 0).is_some(),
        );
        let slot = LeanSlot {
            value: vec![0; VALUE],
            ..LeanSlot::default()
        };
        counts_what_it_holds(
            |cache, root| {
                let mut record = LeanRecord::default();
                record.account.storage = vec![slot.clone(); VALUES];
                cache.insert_lean(root, 0, Arc::new(vec![record]));
            },
            |cache, root| cache.lean(root, 0).is_some(),
        );
        counts_what_it_holds(
            |cache, hash| cache.insert_code(hash, Bytes::from(vec![0; VALUES * VALUE])),
            |cache, hash| cache.code(hash).is_some(),
        );
    }
}
