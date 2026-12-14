//! Compacting consecutive v1 era files into a period or a base: each key's
//! last change over them, merged in key order across the eras, as lean
//! accounts. A storage key keeps the preimages of its newest group that has
//! any, so a period or base names the holders of mapping slots. A base
//! leaves out zero values and empty code, which a read from genesis on
//! takes them as, and accounts that hold nothing and do not exist empty; a
//! period keeps them, as the changes they are.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
};

use alloy_primitives::{KECCAK256_EMPTY, keccak256};

use super::{
    BALANCE, CODE, EXISTENCE, FileKind, Key, NONCE, STORAGE,
    group::{Group, GroupChange},
    index::Child,
    key,
    lean::{LeanAccount, LeanSlot},
    read::{File, window_end},
    write::LEAN_UNIT,
};
use crate::CorpusError;

/// Bytes of consecutive key units a compaction cursor reads at once: a
/// base merges thousands of eras, each read one small unit at a time
/// otherwise.
const READ_AHEAD_BYTES: u64 = 1 << 20;

/// A cursor's units, read [`READ_AHEAD_BYTES`] at a time and handed out one
/// by one, each checked to start past the keys of the one before as its
/// index says: a merge of a key range reads only the units the index
/// places the range in.
struct UnitReader<'a> {
    file: &'a File,
    units: &'a [Child],
    kind: [u8; 2],
    /// The first address of the range the units are read for.
    low: [u8; 20],
    next: usize,
    /// Units read but not yet handed out, in file order.
    read: VecDeque<Vec<u8>>,
    handed: usize,
    /// The last key of the unit handed out before.
    last: Option<Key>,
}

impl<'a> UnitReader<'a> {
    const fn new(file: &'a File, units: &'a [Child], kind: [u8; 2], low: [u8; 20]) -> Self {
        Self {
            file,
            units,
            kind,
            low,
            next: 0,
            read: VecDeque::new(),
            handed: 0,
            last: None,
        }
    }

    /// The next unit's payload, `None` past the last.
    fn next(&mut self) -> Result<Option<Vec<u8>>, CorpusError> {
        if self.read.is_empty() {
            if self.next == self.units.len() {
                return Ok(None);
            }
            let end = window_end(self.units, self.next, READ_AHEAD_BYTES);
            self.read
                .extend(self.file.records(&self.units[self.next..end], self.kind)?);
            self.next = end;
        }
        self.handed += 1;
        Ok(self.read.pop_front())
    }

    /// Note `last`, the last key of the unit just handed out, once its keys
    /// are checked to start past the unit before's.
    fn ends_at(&mut self, last: Option<&Key>) -> Result<(), CorpusError> {
        let separator = &self.units[self.handed - 1].separator;
        if self
            .last
            .is_some_and(|before| before.as_slice() >= separator.as_slice())
        {
            return Err(self.file.invalid("its index does not match its keys"));
        }
        if let Some(last) = last {
            self.last = Some(*last);
        }
        Ok(())
    }

    /// Drop the keys before the range's first address from `groups`, the
    /// unit just handed out's, each keyed by `key`: only the first unit,
    /// which the range before reads too, holds such keys, as each later
    /// one's separator is past the range's first address.
    fn drop_below<T>(
        &self,
        groups: &mut Vec<T>,
        key: impl Fn(&T) -> &Key,
    ) -> Result<(), CorpusError> {
        if self.handed == 1 {
            groups.retain(|group| key(group)[..20] >= self.low[..]);
        } else if groups.iter().any(|group| key(group)[..20] < self.low[..]) {
            return Err(self.file.invalid("its index does not match its keys"));
        }
        Ok(())
    }
}

/// One era's groups in key order, a unit at a time, each with only its last
/// change, a split key's read through its fragments: a hot slot changes
/// hundreds of thousands of times in an era, and a base holds a group of
/// every era at once.
struct Cursor<'a> {
    file: &'a File,
    units: UnitReader<'a>,
    decoded: VecDeque<(Group, bool)>,
}

impl<'a> Cursor<'a> {
    /// A cursor over `units`, the keys from `low` on: the first unit's
    /// fragments of a key before it go with that key.
    const fn new(file: &'a File, units: &'a [Child], low: [u8; 20]) -> Self {
        Self {
            file,
            units: UnitReader::new(file, units, super::write::KEY_UNIT, low),
            decoded: VecDeque::new(),
        }
    }

    fn fill(&mut self) -> Result<bool, CorpusError> {
        while self.decoded.is_empty() {
            let Some(unit) = self.units.next()? else {
                return Ok(false);
            };
            let mut groups = self.file.unit_groups(&unit)?;
            self.units
                .ends_at(groups.last().map(|(group, _)| &group.key))?;
            self.units
                .drop_below(&mut groups, |(group, _)| &group.key)?;
            self.decoded.extend(groups);
        }
        Ok(true)
    }

    fn next_group(&mut self) -> Result<Option<Group>, CorpusError> {
        if !self.fill()? {
            return Ok(None);
        }
        let Some((mut group, continuation)) = self.decoded.pop_front() else {
            return Ok(None);
        };
        if continuation {
            return Err(self.file.invalid("a fragment continues no key"));
        }
        group.changes = group.changes.pop().into_iter().collect();
        while self.fill()? {
            match self.decoded.front() {
                Some((next, true)) if next.key == group.key => {
                    let (mut next, _) = self.decoded.pop_front().unwrap_or_else(|| unreachable!());
                    if let Some(last) = next.changes.pop() {
                        group.changes = vec![last];
                    }
                }
                _ => break,
            }
        }
        Ok(Some(group))
    }
}

/// Codes a compaction keeps while it reads periods and bases, shared out
/// among them: their accounts share far fewer codes than they are, each
/// read and checked once while kept.
const LEAN_CODE_CACHE_BYTES: u64 = 256 << 20;

/// A period's or base's keys in key order, each a group of its one value:
/// an account's balance, nonce, code (its bytes, from the file's codes),
/// existence and slots, a split account's through its records. A compaction
/// takes it as it takes an era whose keys changed once.
struct LeanCursor<'a> {
    file: &'a File,
    units: UnitReader<'a>,
    groups: VecDeque<Group>,
    codes: &'a crate::RecordCache,
}

impl<'a> LeanCursor<'a> {
    const fn new(
        file: &'a File,
        units: &'a [Child],
        codes: &'a crate::RecordCache,
        low: [u8; 20],
    ) -> Self {
        Self {
            file,
            units: UnitReader::new(file, units, LEAN_UNIT, low),
            groups: VecDeque::new(),
            codes,
        }
    }

    fn next_group(&mut self) -> Result<Option<Group>, CorpusError> {
        while self.groups.is_empty() {
            let Some(unit) = self.units.next()? else {
                return Ok(None);
            };
            let mut groups = Vec::new();
            for record in self.file.lean_records_of(&unit)? {
                take(self.file, self.codes, record.account, &mut groups)?;
            }
            self.units.ends_at(groups.last().map(|group| &group.key))?;
            self.units.drop_below(&mut groups, |group| &group.key)?;
            self.groups.extend(groups);
        }
        Ok(self.groups.pop_front())
    }
}

/// `account`'s keys from `file`, in key order, as groups of one change, its
/// code's bytes through `codes`.
fn take(
    file: &File,
    codes: &crate::RecordCache,
    account: LeanAccount,
    groups: &mut Vec<Group>,
) -> Result<(), CorpusError> {
    let zero = [0; 32];
    let address = account.address;
    let mut push = |kind, slot: &[u8; 32], value: Vec<u8>, preimages| {
        groups.push(Group {
            key: key(&address, kind, slot),
            preimages,
            changes: vec![GroupChange {
                offset: 0,
                index: 0,
                value,
            }],
        });
    };
    if let Some(balance) = account.balance {
        push(BALANCE, &zero, balance, Vec::new());
    }
    if let Some(nonce) = account.nonce {
        push(NONCE, &zero, nonce, Vec::new());
    }
    if let Some(hash) = account.code_hash {
        let code = if hash == KECCAK256_EMPTY.0 {
            Vec::new()
        } else {
            file.code(&hash, codes)?
                .ok_or_else(|| file.invalid("it lacks a code it references"))?
                .to_vec()
        };
        push(CODE, &zero, code, Vec::new());
    }
    if let Some(exists) = account.existence {
        push(
            EXISTENCE,
            &zero,
            if exists { vec![1] } else { Vec::new() },
            Vec::new(),
        );
    }
    for slot in account.storage {
        push(STORAGE, &slot.slot, slot.value, slot.preimages);
    }
    Ok(())
}

/// What a compaction reads keys from: an era's groups, or a period's or
/// base's values, checked to come in key order.
struct Source<'a> {
    file: &'a File,
    groups: Groups<'a>,
    last: Option<Key>,
}

enum Groups<'a> {
    Era(Cursor<'a>),
    Lean(LeanCursor<'a>),
}

impl<'a> Source<'a> {
    /// The keys of `units`, the file's key units a merge of `range` reads.
    fn new(
        file: &'a File,
        units: &'a [Child],
        codes: &'a crate::RecordCache,
        range: &KeyRange,
    ) -> Self {
        let (first, end) = range.units(units);
        let units = &units[first..end];
        let groups = match file.kind() {
            FileKind::Period | FileKind::Base => {
                Groups::Lean(LeanCursor::new(file, units, codes, range.low))
            }
            _ => Groups::Era(Cursor::new(file, units, range.low)),
        };
        Self {
            file,
            groups,
            last: None,
        }
    }

    fn next_group(&mut self) -> Result<Option<Group>, CorpusError> {
        let next = match &mut self.groups {
            Groups::Era(cursor) => cursor.next_group()?,
            Groups::Lean(cursor) => cursor.next_group()?,
        };
        if let Some(group) = &next {
            if self.last.is_some_and(|last| group.key <= last) {
                return Err(self.file.invalid("its keys are out of order"));
            }
            self.last = Some(group.key);
        }
        Ok(next)
    }
}

/// Slots of an account handed on at once: a contract can hold hundreds of
/// millions, so a larger one goes to the writer in pieces of these.
pub(super) const PIECE_SLOTS: usize = 1_024;

/// A key's last value over the eras merged, and the preimages it keeps.
struct Last {
    key: Key,
    value: Vec<u8>,
    preimages: Vec<Vec<u8>>,
}

/// Accounts gathered from keys in key order, each handed on once a key of
/// the next address arrives, or in pieces of [`PIECE_SLOTS`] slots.
struct Accounts {
    base: bool,
    open: Option<(LeanAccount, Option<Vec<u8>>)>,
}

impl Accounts {
    /// Take `last` into its account; return the account before it once it
    /// is complete and holds anything, or the piece of this one it filled.
    fn take(&mut self, last: Last) -> Option<(LeanAccount, Option<Vec<u8>>)> {
        let address: [u8; 20] = last.key[..20].try_into().unwrap_or_default();
        let slot = last.key[20] == STORAGE;
        let done = self
            .open
            .take_if(|(open, _)| {
                open.address != address || (slot && open.storage.len() >= PIECE_SLOTS)
            })
            .filter(|(done, _)| done.keys() > 0);
        let continues = done
            .as_ref()
            .is_some_and(|(done, _)| done.address == address);
        let (open, code) = self.open.get_or_insert_with(|| {
            (
                LeanAccount {
                    address,
                    continues,
                    ..LeanAccount::default()
                },
                None,
            )
        });
        let zero = last.value.is_empty();
        if self.base && zero {
            return done;
        }
        match last.key[20] {
            BALANCE => open.balance = Some(last.value),
            NONCE => open.nonce = Some(last.value),
            CODE => {
                open.code_hash = Some(if zero {
                    KECCAK256_EMPTY.0
                } else {
                    keccak256(&last.value).0
                });
                *code = (!zero).then_some(last.value);
            }
            STORAGE => open.storage.push(LeanSlot {
                slot: last.key[21..].try_into().unwrap_or_default(),
                preimages: last.preimages,
                value: last.value,
            }),
            EXISTENCE => open.existence = Some(!zero),
            _ => {}
        }
        done
    }

    /// The last account, if it holds anything.
    fn finish(self) -> Option<(LeanAccount, Option<Vec<u8>>)> {
        self.open.filter(|(done, _)| done.keys() > 0)
    }
}

/// The addresses from `low` on and before `high`, none past the last.
#[derive(Clone, Copy)]
struct KeyRange {
    low: [u8; 20],
    high: Option<[u8; 20]>,
}

impl KeyRange {
    /// The first and the end of the units of `units` that may hold a key of
    /// the range, from the last whose separator is at most `low` to the last
    /// whose separator is at most `high`: consecutive ranges share a unit,
    /// so that each pair of consecutive units is read by one of them.
    fn units(&self, units: &[Child]) -> (usize, usize) {
        let first = units
            .partition_point(|unit| unit.separator.as_slice() <= self.low.as_slice())
            .saturating_sub(1);
        let end = self.high.map_or(units.len(), |high| {
            units.partition_point(|unit| unit.separator.as_slice() <= high.as_slice())
        });
        (first, end.max(first))
    }
}

/// Input units per range and input a compaction cuts its address ranges
/// at, on average: a range reads about one unit of each input that its
/// neighbor reads too.
const UNITS_PER_RANGE_AND_INPUT: usize = 8;
/// Separators sampled per range to cut the ranges at.
const SAMPLES_PER_RANGE: usize = 8;
/// Ranges a compaction cuts its address space into at most: past these, a
/// range's own setup costs more than its share of the merge.
const MAX_RANGES: usize = 1 << 14;
/// Cursors a compaction's workers hold at once at most, one per input each,
/// a few hundred kilobytes of read and decoded units apiece: a base from
/// genesis over thousands of eras merges on fewer workers.
const MAX_CURSORS: usize = 1 << 14;

/// The address ranges a compaction of files with key units `units` merges
/// side by side, about as many units of all inputs in each, cut at
/// separators sampled from all of them; one range for few units.
fn ranges(units: &[Vec<Child>]) -> Vec<KeyRange> {
    let total: usize = units.iter().map(Vec::len).sum();
    let count = (total / (UNITS_PER_RANGE_AND_INPUT * units.len().max(1))).min(MAX_RANGES);
    let mut starts = Vec::new();
    if count > 1 {
        let stride = (total / (count * SAMPLES_PER_RANGE)).max(1);
        let mut samples: Vec<[u8; 20]> = units
            .iter()
            .flat_map(|units| units.iter().step_by(stride))
            .map(|unit| {
                let mut address = [0; 20];
                let length = unit.separator.len().min(20);
                address[..length].copy_from_slice(&unit.separator[..length]);
                address
            })
            .collect();
        samples.sort_unstable();
        let per_range = (samples.len() / count).max(1);
        starts = samples
            .into_iter()
            .skip(per_range)
            .step_by(per_range)
            .collect();
        starts.dedup();
        starts.retain(|start| *start != [0; 20]);
    }
    let mut ranges = Vec::with_capacity(starts.len() + 1);
    let mut low = [0; 20];
    for start in starts {
        ranges.push(KeyRange {
            low,
            high: Some(start),
        });
        low = start;
    }
    ranges.push(KeyRange { low, high: None });
    ranges
}

/// The eras' cursors over a range, merged by key.
struct Merge<'a> {
    cursors: Vec<Source<'a>>,
    heads: Vec<Option<Group>>,
    heap: BinaryHeap<Reverse<(Key, usize)>>,
    range: KeyRange,
}

impl<'a> Merge<'a> {
    fn new(
        eras: &'a [&'a File],
        units: &'a [Vec<Child>],
        codes: &'a [crate::RecordCache],
        range: KeyRange,
    ) -> Result<Self, CorpusError> {
        let cursors = eras
            .iter()
            .zip(units)
            .zip(codes)
            .map(|((era, units), codes)| Source::new(era, units, codes, &range))
            .collect::<Vec<_>>();
        let mut merge = Self {
            heads: vec![None; cursors.len()],
            cursors,
            heap: BinaryHeap::new(),
            range,
        };
        for era in 0..eras.len() {
            if let Some(next) = merge.next_in_range(era)? {
                merge.heap.push(Reverse((next.key, era)));
                merge.heads[era] = Some(next);
            }
        }
        Ok(merge)
    }

    /// `era`'s next group in the range; past the range, the era's remaining
    /// groups are read for their order and none is returned.
    fn next_in_range(&mut self, era: usize) -> Result<Option<Group>, CorpusError> {
        let next = self.cursors[era].next_group()?;
        if let (Some(group), Some(high)) = (&next, self.range.high)
            && group.key[..20] >= high[..]
        {
            while self.cursors[era].next_group()?.is_some() {}
            return Ok(None);
        }
        Ok(next)
    }

    /// The next key's last value over the eras, and the newest preimages a
    /// group of it holds.
    fn next(&mut self) -> Result<Option<Last>, CorpusError> {
        let Some(&Reverse((key, era))) = self.heap.peek() else {
            return Ok(None);
        };
        let mut group = self.heads[era].take().unwrap_or_else(|| unreachable!());
        let mut last = Last {
            key,
            value: group
                .changes
                .pop()
                .map(|change| change.value)
                .unwrap_or_default(),
            preimages: group.preimages,
        };
        self.replace_top(era)?;
        while let Some(&Reverse((same, later))) = self.heap.peek()
            && same == key
        {
            let mut group = self.heads[later].take().unwrap_or_else(|| unreachable!());
            if let Some(change) = group.changes.pop() {
                last.value = change.value;
            }
            if !group.preimages.is_empty() {
                last.preimages = group.preimages;
            }
            self.replace_top(later)?;
        }
        Ok(Some(last))
    }

    /// Replace the heap's top, `era`, with the era's next key, or take it
    /// off once the era has none: one sift instead of two.
    fn replace_top(&mut self, era: usize) -> Result<(), CorpusError> {
        let Some(next) = self.next_in_range(era)? else {
            self.heap.pop();
            return Ok(());
        };
        if let Some(mut top) = self.heap.peek_mut() {
            *top = Reverse((next.key, era));
        }
        self.heads[era] = Some(next);
        Ok(())
    }
}

/// Bytes of accounts a range's merge hands on at once, and the handovers
/// that wait for the consumer: the ranges after the one being consumed are
/// merged ahead into these, a range of a large contract waiting for its
/// turn once they are full.
const HANDOVER_BYTES: usize = 1 << 20;
const HANDOVERS_AHEAD: usize = 16;

/// What a range's merge hands on: accounts in order, then its end.
enum Handover {
    Accounts(Vec<(LeanAccount, Option<Vec<u8>>)>),
    Done,
    Failed(CorpusError),
}

/// Each key's last change over `eras`, consecutive and oldest first, passed
/// to `each` as lean accounts in address order with the code each holds. A
/// base or period among them counts as the eras it was compacted from.
/// Address ranges are merged side by side on up to `threads` threads and
/// handed to `each` in order on this thread, so what `each` gets does not
/// depend on the threads.
pub(crate) fn compact(
    eras: &[&File],
    kind: FileKind,
    threads: usize,
    mut each: impl FnMut(LeanAccount, Option<Vec<u8>>) -> Result<(), CorpusError>,
) -> Result<(), CorpusError> {
    let units = eras
        .iter()
        .map(|era| era.key_units())
        .collect::<Result<Vec<_>, _>>()?;
    let lean = |era: &File| matches!(era.kind(), FileKind::Period | FileKind::Base);
    let lean_inputs = eras.iter().filter(|era| lean(era)).count().max(1) as u64;
    let codes: Vec<crate::RecordCache> = eras
        .iter()
        .map(|era| {
            crate::RecordCache::new(if lean(era) {
                LEAN_CODE_CACHE_BYTES / lean_inputs
            } else {
                0
            })
        })
        .collect();
    let ranges = ranges(&units);
    let workers = threads
        .min(MAX_CURSORS / eras.len().max(1))
        .clamp(1, ranges.len());
    let stopped = || match eras.first() {
        Some(era) => era.invalid("a merge of its keys stopped"),
        None => CorpusError::Invalid {
            path: std::path::PathBuf::new(),
            reason: "a merge of no files stopped".to_owned(),
        },
    };
    std::thread::scope(|scope| {
        let mut queues = Vec::with_capacity(workers);
        for worker in 0..workers {
            let (queue, handed) = std::sync::mpsc::sync_channel(1);
            queues.push(handed);
            let (units, codes, ranges) = (&units, &codes, &ranges);
            scope.spawn(move || {
                for range in ranges.iter().skip(worker).step_by(workers) {
                    let (sender, receiver) = std::sync::mpsc::sync_channel(HANDOVERS_AHEAD);
                    if queue.send(receiver).is_err() {
                        return;
                    }
                    let (mut accounts, mut bytes) = (Vec::new(), 0);
                    let merged =
                        compact_range(eras, units, codes, kind, *range, |account, code| {
                            bytes += 128
                                + code.as_ref().map_or(0, Vec::len)
                                + account
                                    .storage
                                    .iter()
                                    .map(|slot| {
                                        96 + slot.value.len()
                                            + slot.preimages.iter().map(Vec::len).sum::<usize>()
                                    })
                                    .sum::<usize>();
                            accounts.push((account, code));
                            if bytes >= HANDOVER_BYTES {
                                bytes = 0;
                                sender
                                    .send(Handover::Accounts(std::mem::take(&mut accounts)))
                                    .map_err(|_| stopped())?;
                            }
                            Ok(())
                        });
                    let end = match merged {
                        Ok(()) => {
                            if !accounts.is_empty()
                                && sender.send(Handover::Accounts(accounts)).is_err()
                            {
                                return;
                            }
                            Handover::Done
                        }
                        Err(error) => Handover::Failed(error),
                    };
                    let failed = matches!(end, Handover::Failed(_));
                    if sender.send(end).is_err() || failed {
                        return;
                    }
                }
            });
        }
        for n in 0..ranges.len() {
            let handovers = queues[n % workers].recv().map_err(|_| stopped())?;
            loop {
                match handovers.recv().map_err(|_| stopped())? {
                    Handover::Accounts(accounts) => {
                        for (account, code) in accounts {
                            each(account, code)?;
                        }
                    }
                    Handover::Done => break,
                    Handover::Failed(error) => return Err(error),
                }
            }
        }
        Ok(())
    })
}

/// [`compact`] of the keys in `range`, on this thread.
fn compact_range(
    eras: &[&File],
    units: &[Vec<Child>],
    codes: &[crate::RecordCache],
    kind: FileKind,
    range: KeyRange,
    mut each: impl FnMut(LeanAccount, Option<Vec<u8>>) -> Result<(), CorpusError>,
) -> Result<(), CorpusError> {
    let mut merge = Merge::new(eras, units, codes, range)?;
    let mut accounts = Accounts {
        base: kind == FileKind::Base,
        open: None,
    };
    while let Some(last) = merge.next()? {
        if let Some((account, code)) = accounts.take(last) {
            each(account, code)?;
        }
    }
    accounts
        .finish()
        .map_or(Ok(()), |(account, code)| each(account, code))
}

/// Write the period (with its sidecar) or base that compacts `eras`, at
/// `path`: the files consecutive and oldest first, each an era, a period,
/// or a base as the first. A base carries `head`, its last header and last
/// 256 block hashes. Its sources are the content roots of `sources`, the
/// era files it holds the compaction of, or with `None` those of `eras`.
pub(crate) fn build(
    eras: &[&File],
    kind: FileKind,
    path: &std::path::Path,
    sidecar: Option<&std::path::Path>,
    head: Option<(Vec<u8>, Vec<[u8; 32]>)>,
    sources: Option<Vec<[u8; 32]>>,
    level: i32,
) -> Result<(super::write::Written, Option<super::write::Written>), CorpusError> {
    let (Some(first), Some(last)) = (eras.first(), eras.last()) else {
        return Err(CorpusError::Invalid {
            path: path.to_owned(),
            reason: "it compacts no era".to_owned(),
        });
    };
    let mut next = first.footer().first_block;
    for (position, era) in eras.iter().enumerate() {
        let compacts = match era.kind() {
            FileKind::Era | FileKind::Period => true,
            FileKind::Base => position == 0,
            _ => false,
        };
        if era.footer().first_block != next || !compacts {
            return Err(era.invalid("it does not follow the era before it"));
        }
        next += era.footer().blocks;
    }
    let span = super::write::Span {
        chain_id: first.footer().chain_id,
        first_block: first.footer().first_block,
        blocks: next - first.footer().first_block,
        first_parent: first.footer().first_parent,
        last_hash: last.footer().last_hash,
    };
    let extras = super::write::LeanExtras {
        head,
        sources: (
            first.footer().first_block / crate::BLOCKS_PER_ERA,
            sources.unwrap_or_else(|| eras.iter().map(|era| era.footer().content_root).collect()),
        ),
    };
    let io = |source| CorpusError::Io {
        path: path.to_owned(),
        source,
    };
    let threads = rayon::current_num_threads();
    std::thread::scope(|scope| {
        let (sender, receiver) = std::sync::mpsc::sync_channel::<
            Result<(LeanAccount, Option<Vec<u8>>), CorpusError>,
        >(4_096);
        let reader = scope.spawn(move || {
            let result = compact(eras, kind, threads, |account, code| {
                sender
                    .send(Ok((account, code)))
                    .map_err(|_| CorpusError::Invalid {
                        path: path.to_owned(),
                        reason: "the writer stopped".to_owned(),
                    })
            });
            if let Err(error) = result {
                let _ = sender.send(Err(error));
            }
        });
        let accounts = receiver
            .into_iter()
            .map(|account| account.map_err(|error| std::io::Error::other(error.to_string())));
        let written = super::write::write_lean(path, sidecar, kind, span, accounts, &extras, level)
            .map_err(io);
        reader
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        written
    })
}

/// A base built from v1 era files and checked.
#[derive(Clone, Copy, Debug)]
pub struct BuiltBase {
    pub root: [u8; 32],
    pub content_root: [u8; 32],
    pub bytes: u64,
    pub keys: u64,
    /// The state root of its accounts.
    pub state_root: [u8; 32],
    /// The state root its last header commits to.
    pub header_root: [u8; 32],
}

/// Build the base of the v1 eras `manifest` lists in `corpus` through era
/// `last`, at `path`, its head `header` (the RLP of the era's last block
/// header), and recompute its state root with scratch space under
/// `scratch`. It compacts `from`, a base and the periods after it or the
/// periods from genesis, consecutive, with the eras after them: what they
/// hold stands for the eras they were compacted from, so the base holds the
/// same as one built from genesis, and lists those eras as its sources. A
/// corpus continuing a base takes the sources of the eras before its own
/// from that base, which `from` then starts with.
///
/// # Errors
///
/// Returns an error when a file cannot be read or written, the eraE header
/// is not the era's last block, `from` does not end before era `last` and
/// within the corpus, a corpus continuing a base is built on another, or
/// the base cannot be root-checked.
#[allow(clippy::too_many_arguments)]
pub fn build_base(
    corpus: &std::path::Path,
    manifest: &crate::Manifest,
    last: usize,
    header: Vec<u8>,
    from: &[crate::EraFile],
    path: &std::path::Path,
    scratch: &std::path::Path,
    level: i32,
) -> Result<BuiltBase, CorpusError> {
    let era_of = |block: u64| usize::try_from(block / crate::BLOCKS_PER_ERA).unwrap_or(usize::MAX);
    let invalid = |reason: String| CorpusError::Invalid {
        path: path.to_owned(),
        reason,
    };
    let start = manifest
        .files
        .first()
        .map_or(0, |file| era_of(file.first_block));
    let first_era = from
        .last()
        .map_or(start, |file| era_of(file.last_block() + 1));
    if first_era > last {
        return Err(invalid(format!(
            "it would compact no era after its inputs, which end at era {first_era}"
        )));
    }
    if first_era < start || last - start >= manifest.files.len() {
        return Err(invalid(format!(
            "its inputs and eras {first_era} through {last} are not the corpus's, which starts at era {start}"
        )));
    }
    let before: Vec<[u8; 32]> = if start == 0 {
        Vec::new()
    } else {
        match from
            .first()
            .map(crate::EraFile::sources)
            .transpose()?
            .flatten()
        {
            Some((0, roots)) if roots.len() == start => {
                roots.into_iter().map(|root| root.0).collect()
            }
            _ => {
                return Err(invalid(format!(
                    "its first input is not a base naming the {start} eras before the corpus as its sources"
                )));
            }
        }
    };
    let mut files = Vec::with_capacity(last + 1 - first_era);
    for listed in &manifest.files[first_era - start..=last - start] {
        let at = corpus.join(&listed.name);
        let reader = std::fs::File::open(&at).map_err(|source| CorpusError::Io {
            path: at.clone(),
            source,
        })?;
        files.push(File::open(
            std::sync::Arc::new(reader),
            &at,
            &listed.root.0,
        )?);
    }
    let hashes = window(&files.iter().collect::<Vec<_>>())?;
    if hashes
        .first()
        .is_none_or(|last_hash| keccak256(&header).0 != *last_hash)
    {
        return Err(CorpusError::Invalid {
            path: path.to_owned(),
            reason: "its head is not the header of the era's last block".to_owned(),
        });
    }
    let inputs: Vec<&File> = from
        .iter()
        .map(crate::EraFile::file)
        .chain(files.iter())
        .collect();
    let sources = before
        .into_iter()
        .chain(
            manifest.files[..=last - start]
                .iter()
                .map(|listed| listed.content_root.unwrap_or_default().0),
        )
        .collect();
    let (written, _) = build(
        &inputs,
        FileKind::Base,
        path,
        None,
        Some((header, hashes)),
        Some(sources),
        level,
    )?;
    let reader = std::fs::File::open(path).map_err(|source| CorpusError::Io {
        path: path.to_owned(),
        source,
    })?;
    let base = File::open(std::sync::Arc::new(reader), path, &written.root)?;
    let (state_root, header_root) = crate::keys::lean_state_root(&base, scratch)?;
    Ok(BuiltBase {
        root: written.root,
        content_root: written.content_root,
        bytes: written.bytes,
        keys: written.keys,
        state_root: state_root.0,
        header_root: header_root.0,
    })
}

/// The hashes of the last 256 blocks `eras` hold, consecutive and oldest
/// first, newest first: the window a base over them carries.
pub(crate) fn window(eras: &[&File]) -> Result<Vec<[u8; 32]>, CorpusError> {
    let mut hashes = Vec::new();
    for era in eras.iter().rev() {
        if hashes.len() >= 256 {
            break;
        }
        hashes.extend(era.headers()?.1.iter().rev().map(|(hash, _, _)| *hash));
    }
    hashes.truncate(256);
    Ok(hashes)
}

/// What a compacted file is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Compaction {
    /// Some consecutive eras, each key's last value over them.
    Period,
    /// Every era from genesis on: the state after the last block.
    Base,
}

/// A period or base written, and its sidecar for a period.
#[derive(Clone, Debug)]
pub struct Compacted {
    /// Its name, which ends with its root.
    pub name: String,
    pub root: alloy_primitives::B256,
    pub content_root: alloy_primitives::B256,
    pub bytes: u64,
    pub sidecar: Option<crate::ManifestSidecar>,
}

/// Write the period or base of `eras`, consecutive and oldest first, into
/// `directory`, named by `stem` and its root; a period's sidecar goes next
/// to it, named by its own. A base written here carries no head:
/// [`build_base`] writes one a replay can start from.
///
/// # Errors
///
/// Returns an error when the eras do not follow each other, a base does not
/// start at genesis, or a file cannot be read or written.
pub fn compact_eras(
    eras: &[crate::EraFile],
    kind: Compaction,
    directory: &std::path::Path,
    stem: &str,
) -> Result<Compacted, CorpusError> {
    use crate::format::place_rooted;

    let path = directory.join(format!("{stem}.erarb.partial"));
    if kind == Compaction::Base && eras.first().is_some_and(|first| first.first_block() != 0) {
        return Err(CorpusError::Invalid {
            path,
            reason: "a base starts at genesis".to_owned(),
        });
    }
    let files: Vec<&File> = eras.iter().map(crate::EraFile::file).collect();
    let sidecar =
        (kind == Compaction::Period).then(|| directory.join(format!("{stem}.erarbs.partial")));
    let file_kind = if kind == Compaction::Period {
        FileKind::Period
    } else {
        FileKind::Base
    };
    let (written, side) = build(&files, file_kind, &path, sidecar.as_deref(), None, None, 3)?;
    let root = alloy_primitives::B256::from(written.root);
    let sidecar = match (side, sidecar) {
        (Some(side), Some(at)) => {
            let root = alloy_primitives::B256::from(side.root);
            Some(crate::ManifestSidecar {
                name: place_rooted(&at, stem, &root, "erarbs")?,
                bytes: side.bytes,
                root,
            })
        }
        _ => None,
    };
    Ok(Compacted {
        name: place_rooted(&path, stem, &root, "erarb")?,
        root,
        content_root: alloy_primitives::B256::from(written.content_root),
        bytes: written.bytes,
        sidecar,
    })
}
