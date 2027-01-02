//! Reading v1 files by byte range: the footer from the file's tail, every
//! other record by a location reached from the footer's root, checked
//! against its hash before use.

use std::{
    collections::VecDeque,
    ops::{Range, RangeInclusive},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, PoisonError, Weak},
};

use rayon::prelude::*;

use super::{
    FileKind, Footer, Key, Location, Strict, decompress, footer_in_tail,
    group::{Group, Parsed, fragment_edges, parse},
    index::{
        Child, IndexTypes, Places, by_ordinal, by_position, decode_inner, decode_leaf, decode_top,
    },
    lean::{LeanRecord, parse_unit, record_edges},
    write::{
        ADDRESS_CHUNKS, ADDRESS_FILTER, BASE_HEAD, CODE_UNIT, CODES, HEADER_BYTES, HEADER_CHUNK,
        HEADER_INDEX, Header, KEY_CHUNKS, KEY_FILTER, KEY_UNIT, KEYS, LEAN_UNIT, OWNER_UNIT,
        OWNERS, PRIMARY, SOURCES,
    },
};
use crate::{
    CorpusError, RangeRead,
    filter::{BLOCK_BYTES, CHUNK_BYTES, holds, locate},
    format::RECORD_HEADER_BYTES,
};

/// Bytes of consecutive records, as stored, one read takes.
const WINDOW_BYTES: u64 = 4 << 20;

/// Whether the record at `next` starts where the one at `at` ends.
fn follows(at: Location, next: Location) -> bool {
    at.offset.checked_add(u64::from(at.bytes)) == Some(next.offset)
}

/// The end of the window of `units` from `start` on that one read takes:
/// as many consecutive units as `bytes` hold, at least one.
pub(crate) fn window_end(units: &[Child], start: usize, bytes: u64) -> usize {
    let mut end = start + 1;
    let mut held = units.get(start).map_or(0, |unit| u64::from(unit.at.bytes));
    while let Some(unit) = units.get(end)
        && held + u64::from(unit.at.bytes) <= bytes
    {
        held += u64::from(unit.at.bytes);
        end += 1;
    }
    end.min(units.len().max(start))
}

/// Those of `units` that may hold positions starting with a byte in `first`.
pub(crate) fn units_of<'a>(units: &'a [Child], first: &RangeInclusive<u8>) -> &'a [Child] {
    let start = units
        .partition_point(|unit| unit.separator.as_slice() <= [*first.start()].as_slice())
        .saturating_sub(1);
    let end = units.partition_point(|unit| {
        unit.separator
            .first()
            .is_none_or(|byte| byte <= first.end())
    });
    &units[start.min(end)..end]
}

/// Add to `children` those of the next index page, which come after them: a
/// page listed twice would multiply on every level.
fn take_page(children: &mut Vec<Child>, page: Vec<Child>) -> Result<(), &'static str> {
    if let (Some(last), Some(next)) = (children.last(), page.first())
        && next.separator <= last.separator
    {
        return Err("does not come after the one before");
    }
    children.extend(page);
    Ok(())
}

/// The windows of `units`, as [`window_end`] ends them.
fn windows(units: &[Child]) -> Vec<Range<usize>> {
    let (mut windows, mut start) = (Vec::new(), 0);
    while start < units.len() {
        let end = window_end(units, start, WINDOW_BYTES);
        windows.push(start..end);
        start = end;
    }
    windows
}

/// A unit's first and last positions and the keys it starts, as the index
/// bounds it.
pub(crate) type Bounds = (Vec<u8>, Vec<u8>, u64);

/// Checks that the accounts of a period or base and a split account's slots
/// come in order.
struct RecordOrder<'a> {
    file: &'a File,
    last: Option<([u8; 20], Option<[u8; 32]>)>,
}

impl<'a> RecordOrder<'a> {
    const fn new(file: &'a File) -> Self {
        Self { file, last: None }
    }

    fn check(&mut self, record: &LeanRecord) -> Result<(), CorpusError> {
        let address = record.account.address;
        let first_slot = record.account.storage.first().map(|slot| slot.slot);
        if record.continuation {
            let (_, last_slot) = self
                .last
                .filter(|(open, _)| *open == address)
                .ok_or_else(|| self.file.invalid("a record continues no account"))?;
            if last_slot >= first_slot {
                return Err(self.file.invalid("a continuation's slots are out of order"));
            }
        } else if self.last.is_some_and(|(open, _)| open >= address) {
            return Err(self.file.invalid("its accounts are out of order"));
        }
        let previous = self
            .last
            .and_then(|(_, slot)| slot)
            .filter(|_| record.continuation);
        let last_slot = record.account.storage.last().map(|slot| slot.slot);
        self.last = Some((address, last_slot.or(previous)));
        Ok(())
    }
}

/// A code and the hash a code unit keeps it by.
type KeptCode<'a> = ([u8; 32], &'a [u8]);

/// An owner and the key ordinals one record of an owner unit lists.
pub(crate) type OwnerRecord = ([u8; 20], Vec<u64>);

/// A compacted file's first source era and its source eras' content roots.
type Sources = (u64, Vec<[u8; 32]>);

/// The groups of a key unit, as [`File::groups_cached`] keeps them.
type KeptGroups = Arc<Vec<(Group, bool)>>;

/// Bytes read from a file's end when it opens: its footer, mostly.
const PROBE_BYTES: u64 = 1 << 10;
/// A footer longer than this is refused.
const MAX_FOOTER_BYTES: u64 = 1 << 20;
/// The tops before the footer are read at open when they hold at most this.
const MAX_TOPS_BYTES: u64 = 4 << 20;
/// Largest decoded unit, as large as the largest record a writer writes: a
/// fragment ends with a whole block's changes.
const MAX_UNIT_BYTES: usize = 64 << 20;
/// Records and slots a thread reads ahead before it waits for its turn: some
/// eight times what a window of a base holds.
const MAX_AHEAD: usize = 1 << 20;
/// Sections each kind of file must hold.
const KNOWN: [[u8; 2]; 17] = [
    crate::pack::TOP,
    *b"AT",
    *b"XT",
    *b"ER",
    super::reads::READS_INDEX,
    KEYS.top,
    HEADER_INDEX,
    CODES.top,
    BASE_HEAD,
    SOURCES,
    PRIMARY,
    OWNERS.top,
    ADDRESS_FILTER,
    ADDRESS_CHUNKS,
    KEY_FILTER,
    KEY_CHUNKS,
    *b"RF",
];

/// A v1 file opened for reading.
#[derive(Debug)]
pub(crate) struct File {
    path: PathBuf,
    reader: Arc<dyn RangeRead>,
    /// The file's size at open, past which no record lies.
    size: u64,
    footer: Footer,
    root: [u8; 32],
    /// The bytes read at open and the offset they start at.
    tail: (u64, Vec<u8>),
    key_top: OnceLock<(u8, Vec<Child>)>,
    address_hashes: Mutex<Weak<Vec<u8>>>,
    key_hashes: Mutex<Weak<Vec<u8>>>,
}

/// Where a filter lookup reads.
struct Lookup {
    /// The bits the item sets in its block.
    bits: [u32; 8],
    /// The chunk the block is in, by number.
    chunk: u64,
    /// The block's offset in the chunk.
    within: usize,
    /// The chunk's offset in the file, and its bytes.
    offset: u64,
    bytes: u64,
}

/// One level of an index walk: the top a file keeps, or a page or pages read
/// for the walk.
enum Level<'a> {
    Borrowed(&'a [Child]),
    Kept(Arc<Vec<Child>>),
}

impl std::ops::Deref for Level<'_> {
    type Target = [Child];

    fn deref(&self) -> &[Child] {
        match self {
            Self::Borrowed(children) => children,
            Self::Kept(children) => children,
        }
    }
}

impl File {
    /// Open the file `reader` reads, refused unless its footer hashes to
    /// `root` and is a v1 footer this reader can read.
    pub(crate) fn open(
        reader: Arc<dyn RangeRead>,
        path: &Path,
        root: &[u8; 32],
    ) -> Result<Self, CorpusError> {
        // Bytes a kept copy spoiled are forgotten and read once more.
        let read = std::sync::Mutex::new(Vec::new());
        match Self::open_once(reader.clone(), path, root, &read) {
            Err(CorpusError::Invalid { .. }) => {
                for (offset, length) in read
                    .into_inner()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                {
                    reader.forget(offset, length);
                }
                Self::open_once(reader, path, root, &std::sync::Mutex::new(Vec::new()))
            }
            opened => opened,
        }
    }

    fn open_once(
        reader: Arc<dyn RangeRead>,
        path: &Path,
        root: &[u8; 32],
        read_ranges: &std::sync::Mutex<Vec<(u64, usize)>>,
    ) -> Result<Self, CorpusError> {
        let io = |source| CorpusError::Io {
            path: path.to_owned(),
            source,
        };
        let invalid = |reason: &str| CorpusError::Invalid {
            path: path.to_owned(),
            reason: reason.to_owned(),
        };
        let size = reader.size().map_err(io)?;
        let read = |start: u64| -> Result<Vec<u8>, CorpusError> {
            let mut bytes = vec![0; usize::try_from(size - start).unwrap_or(usize::MAX)];
            reader.read_exact_at(&mut bytes, start).map_err(io)?;
            read_ranges
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((start, bytes.len()));
            crate::counters::count(super::FOOTER, bytes.len() as u64);
            Ok(bytes)
        };
        let mut start = size.saturating_sub(PROBE_BYTES);
        let mut tail = read(start)?;
        let declared = tail.len().checked_sub(4).map(|at| {
            u64::from(u32::from_le_bytes(
                tail[at..].try_into().unwrap_or_default(),
            ))
        });
        if let Some(declared) = declared
            && declared + 8 > tail.len() as u64
            && declared + 8 <= size.min(MAX_FOOTER_BYTES)
        {
            start = size - declared - 8;
            tail = read(start)?;
        }
        let (footer_at, payload) = footer_in_tail(&tail, size)
            .map_err(|reason| invalid(&format!("its footer {reason}")))?;
        if blake3::hash(payload).as_bytes() != root {
            return Err(invalid("its footer does not hash to its root"));
        }
        let footer =
            Footer::decode(payload).map_err(|reason| invalid(&format!("its footer {reason}")))?;
        if let Some(kind) = footer.unknown_required(&KNOWN) {
            return Err(invalid(&format!(
                "it needs a section {} this reader does not know",
                String::from_utf8_lossy(&kind)
            )));
        }
        // The tops sit before the footer: take them with one more read.
        let tops = footer
            .sections
            .iter()
            .filter(|section| ![ADDRESS_FILTER, KEY_FILTER].contains(&section.kind))
            .map(|section| section.at.offset)
            .min()
            .filter(|first| *first < start && footer_at - first <= MAX_TOPS_BYTES);
        if let Some(first) = tops {
            let length = usize::try_from(start - first).unwrap_or(0);
            let mut before = vec![0; length + tail.len()];
            reader
                .read_exact_at(&mut before[..length], first)
                .map_err(io)?;
            read_ranges
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((first, length));
            crate::counters::count(super::FOOTER, length as u64);
            before[length..].copy_from_slice(&tail);
            (start, tail) = (first, before);
        }
        Ok(Self {
            path: path.to_owned(),
            reader,
            size,
            footer,
            root: *root,
            tail: (start, tail),
            key_top: OnceLock::new(),
            address_hashes: Mutex::default(),
            key_hashes: Mutex::default(),
        })
    }

    pub(crate) fn footer(&self) -> &Footer {
        &self.footer
    }

    /// The chain and blocks the file is of.
    pub(crate) fn span(&self) -> super::Span {
        super::Span {
            chain_id: self.footer.chain_id,
            first_block: self.footer.first_block,
            blocks: self.footer.blocks,
            first_parent: self.footer.first_parent,
            last_hash: self.footer.last_hash,
        }
    }

    pub(crate) fn invalid(&self, reason: &str) -> CorpusError {
        CorpusError::Invalid {
            path: self.path.clone(),
            reason: reason.to_owned(),
        }
    }

    fn section(&self, kind: [u8; 2]) -> Result<Location, CorpusError> {
        self.footer.section(kind).ok_or_else(|| {
            self.invalid(&format!(
                "it holds no {} section",
                String::from_utf8_lossy(&kind)
            ))
        })
    }

    /// The index page of type `kind` at `at`, a leaf page or an inner one,
    /// decoded: from `cache` when it holds it, else read, checked and kept
    /// there when one is given.
    fn page(
        &self,
        at: Location,
        kind: [u8; 2],
        leaf: bool,
        cache: Option<&crate::RecordCache>,
    ) -> Result<Arc<Vec<Child>>, CorpusError> {
        let root = alloy_primitives::B256::from(self.root);
        if let Some(page) = cache.and_then(|cache| cache.page(&root, at.offset)) {
            return Ok(page);
        }
        let record = self.record(at, kind)?;
        let page = if leaf {
            decode_leaf(&record).map_err(|reason| self.invalid(&format!("a leaf page {reason}")))
        } else {
            decode_inner(&record).map_err(|reason| self.invalid(&format!("an inner page {reason}")))
        }?;
        let page = Arc::new(page);
        if let Some(cache) = cache {
            cache.insert_page(&root, at.offset, page.clone());
        }
        Ok(page)
    }

    /// The payload of the record of type `kind` at `at`, checked; bytes a
    /// kept copy spoiled are forgotten and read once more.
    pub(crate) fn record(&self, at: Location, kind: [u8; 2]) -> Result<Vec<u8>, CorpusError> {
        match self.record_once(at, kind, true) {
            // The copy the opening read kept may be the spoiled one.
            Err(CorpusError::Invalid { .. }) => self.record_once(at, kind, false),
            read => read,
        }
    }

    /// The payloads of `units`, consecutive records of type `kind`, taken
    /// with one read and each checked as [`Self::record`] checks its record;
    /// bytes a kept copy spoiled are forgotten and read once more.
    pub(crate) fn records(
        &self,
        units: &[Child],
        kind: [u8; 2],
    ) -> Result<Vec<Vec<u8>>, CorpusError> {
        match self.records_once(units, kind) {
            Err(CorpusError::Invalid { .. }) => self.records_once(units, kind),
            read => read,
        }
    }

    fn records_once(&self, units: &[Child], kind: [u8; 2]) -> Result<Vec<Vec<u8>>, CorpusError> {
        let Some(first) = units.first() else {
            return Ok(Vec::new());
        };
        let start = first.at.offset;
        let mut end = start;
        for unit in units {
            if unit.at.offset != end {
                return Err(self.invalid("a run of its units has a gap"));
            }
            end = end
                .checked_add(u64::from(unit.at.bytes))
                .ok_or_else(|| self.invalid("a run of its units runs past the file"))?;
        }
        let length = self.readable(start, end - start)?;
        for unit in units {
            crate::counters::count(kind, u64::from(unit.at.bytes));
        }
        let lengths: Vec<usize> = units.iter().map(|unit| unit.at.bytes as usize).collect();
        let mut bytes = vec![0; length];
        self.reader
            .read_records(&mut bytes, start, &lengths)
            .map_err(|source| CorpusError::Io {
                path: self.path.clone(),
                source,
            })?;
        let mut left = &bytes[..];
        // Each is checked before the first failure returns: the read made
        // once more must find none of their spoiled copies.
        let payloads: Vec<_> = units
            .iter()
            .zip(lengths)
            .map(|(unit, length)| {
                let record;
                (record, left) = left.split_at(length);
                let payload = self.checked(record, unit.at, kind);
                if payload.is_err() {
                    self.reader.forget(unit.at.offset, length);
                }
                payload
            })
            .collect();
        payloads.into_iter().collect()
    }

    /// The length of the `bytes` at `offset` a read may take, refused before
    /// anything is allocated for them when they run past the file's end or
    /// past the largest unit a file holds.
    fn readable(&self, offset: u64, bytes: u64) -> Result<usize, CorpusError> {
        match offset.checked_add(bytes) {
            Some(end) if end <= self.size && bytes <= MAX_UNIT_BYTES as u64 => {
                Ok(usize::try_from(bytes).unwrap_or(usize::MAX))
            }
            _ => Err(self.invalid("a record runs past the file or past the largest unit")),
        }
    }

    /// The `bytes` at `offset`, read for the pages of type `kind` they hold,
    /// which the caller checks.
    pub(crate) fn unchecked(
        &self,
        offset: u64,
        bytes: u64,
        kind: [u8; 2],
    ) -> Result<Vec<u8>, CorpusError> {
        let mut read = vec![0; self.readable(offset, bytes)?];
        self.reader
            .read_exact_at(&mut read, offset)
            .map_err(|source| CorpusError::Io {
                path: self.path.clone(),
                source,
            })?;
        crate::counters::count(kind, bytes);
        Ok(read)
    }

    /// Check that the `bytes` at `offset` are what a record of type `kind`
    /// holds, as the header before them says.
    pub(crate) fn check_header(
        &self,
        kind: [u8; 2],
        offset: u64,
        bytes: u64,
    ) -> Result<(), CorpusError> {
        let misplaced = || {
            self.invalid(&format!(
                "a {} record is not where its location says",
                String::from_utf8_lossy(&kind)
            ))
        };
        let length = RECORD_HEADER_BYTES as u64;
        let start = offset.checked_sub(length).ok_or_else(misplaced)?;
        let bytes = u32::try_from(bytes).map_err(|_| misplaced())?;
        let mut header = [0; RECORD_HEADER_BYTES];
        header[..2].copy_from_slice(&kind);
        header[2..6].copy_from_slice(&bytes.to_le_bytes());
        if self.unchecked(start, length, kind)? != header {
            return Err(misplaced());
        }
        Ok(())
    }

    /// The file's size when it was opened.
    pub(crate) const fn size(&self) -> u64 {
        self.size
    }

    /// What the file's bytes are read through.
    pub(crate) fn reader(&self) -> &Arc<dyn RangeRead> {
        &self.reader
    }

    fn held(&self, at: Location) -> Option<&[u8]> {
        let start = usize::try_from(at.offset.checked_sub(self.tail.0)?).ok()?;
        self.tail
            .1
            .get(start..start.checked_add(at.bytes as usize)?)
    }

    /// The record at `at`, from the bytes the opening read kept when
    /// `from_tail` and they hold it, else from the file.
    fn record_once(
        &self,
        at: Location,
        kind: [u8; 2],
        from_tail: bool,
    ) -> Result<Vec<u8>, CorpusError> {
        let length = self.readable(at.offset, u64::from(at.bytes))?;
        let mut fetched;
        let bytes = if from_tail && let Some(held) = self.held(at) {
            held
        } else {
            fetched = vec![0; length];
            self.reader
                .read_exact_at(&mut fetched, at.offset)
                .map_err(|source| CorpusError::Io {
                    path: self.path.clone(),
                    source,
                })?;
            crate::counters::count(kind, length as u64);
            &fetched
        };
        let payload = self.checked(bytes, at, kind);
        if payload.is_err() {
            self.reader.forget(at.offset, length);
        }
        payload
    }

    /// The payload of `bytes`, the record of type `kind` at `at`, once its
    /// header and hash are what `at` says.
    fn checked(&self, bytes: &[u8], at: Location, kind: [u8; 2]) -> Result<Vec<u8>, CorpusError> {
        let length = bytes.len();
        if length < RECORD_HEADER_BYTES
            || bytes[..2] != kind
            || u32::from_le_bytes(bytes[2..6].try_into().unwrap_or_default()) as usize
                != length - RECORD_HEADER_BYTES
            || bytes[6..8] != [0, 0]
        {
            return Err(self.invalid(&format!(
                "a {} record is not where its location says",
                String::from_utf8_lossy(&kind)
            )));
        }
        let payload = &bytes[RECORD_HEADER_BYTES..];
        if blake3::hash(payload).as_bytes() != &at.hash {
            return Err(self.invalid(&format!(
                "a {} record does not hash as its location says",
                String::from_utf8_lossy(&kind)
            )));
        }
        Ok(payload.to_vec())
    }

    pub(super) fn decoded(&self, at: Location, kind: [u8; 2]) -> Result<Vec<u8>, CorpusError> {
        self.decode(&self.record(at, kind)?)
    }

    /// The unit a checked `payload` holds.
    fn decode(&self, payload: &[u8]) -> Result<Vec<u8>, CorpusError> {
        decompress(payload, MAX_UNIT_BYTES)
            .map_err(|reason| self.invalid(&format!("a unit {reason}")))
    }

    /// The decoded record of type `kind` at `at`, from `cache` when it holds
    /// it, else read, checked and kept there.
    pub(crate) fn decoded_cached(
        &self,
        at: Location,
        kind: [u8; 2],
        cache: &crate::RecordCache,
    ) -> Result<Arc<Vec<u8>>, CorpusError> {
        let root = alloy_primitives::B256::from(self.root);
        if let Some(unit) = cache.unit(&root, at.offset) {
            return Ok(unit);
        }
        let unit = Arc::new(self.decoded(at, kind)?);
        cache.insert_unit(&root, at.offset, unit.clone());
        Ok(unit)
    }

    /// The groups of the key unit at `at`, from `cache` when it holds them,
    /// else read, checked, parsed and kept there. They come without their
    /// preimages, which reads by key do not take, so the budget holds more
    /// units.
    pub(crate) fn groups_cached(
        &self,
        at: Location,
        cache: &crate::RecordCache,
    ) -> Result<Arc<Vec<(Group, bool)>>, CorpusError> {
        let root = alloy_primitives::B256::from(self.root);
        if let Some(groups) = cache.groups(&root, at.offset) {
            return Ok(groups);
        }
        self.keep_groups(at, &self.decoded(at, KEY_UNIT)?, cache)
    }

    /// The groups of each of the key units `units` in turn, as
    /// [`Self::groups_cached`] gives them, but taking neighbours `cache`
    /// lacks with one read: over a mirror each read waits for a request.
    pub(crate) fn groups_in_turn<'a>(
        &'a self,
        units: &'a [Child],
        cache: &'a crate::RecordCache,
    ) -> impl Iterator<Item = Result<KeptGroups, CorpusError>> + 'a {
        let mut left = units;
        let mut read = Vec::new().into_iter();
        std::iter::from_fn(move || {
            let (unit, after) = left.split_first()?;
            let groups = self.groups_after(&mut read, unit, left, cache);
            left = if groups.is_ok() { after } else { &[] };
            Some(groups)
        })
    }

    /// The groups of `unit`, the first of `units`: from its payload, the
    /// next of `read`, or else from `cache`, or from a read that leaves the
    /// payloads of the units after it in `read`. A payload is decoded only
    /// when its turn comes, as it may be many times its size.
    fn groups_after(
        &self,
        read: &mut std::vec::IntoIter<Vec<u8>>,
        unit: &Child,
        units: &[Child],
        cache: &crate::RecordCache,
    ) -> Result<KeptGroups, CorpusError> {
        if read.len() == 0 {
            let root = alloy_primitives::B256::from(self.root);
            if let Some(groups) = cache.groups(&root, unit.at.offset) {
                return Ok(groups);
            }
            *read = self.payloads_ahead(units, cache)?.into_iter();
        }
        let payload = read.next().unwrap_or_default();
        self.keep_groups(unit.at, &self.decode(&payload)?, cache)
    }

    /// The payloads of the first of `units` and of those after it that one
    /// read takes with it, up to one that `cache` holds.
    fn payloads_ahead(
        &self,
        units: &[Child],
        cache: &crate::RecordCache,
    ) -> Result<Vec<Vec<u8>>, CorpusError> {
        let root = alloy_primitives::B256::from(self.root);
        let held = |unit: &Child| cache.groups(&root, unit.at.offset);
        let run = units
            .windows(2)
            .take_while(|pair| follows(pair[0].at, pair[1].at) && held(&pair[1]).is_none())
            .count()
            + 1;
        let units = &units[..run.min(units.len())];
        self.records(&units[..window_end(units, 0, WINDOW_BYTES)], KEY_UNIT)
    }

    /// Parse the decoded key unit at `at` and keep its groups in `cache`.
    fn keep_groups(
        &self,
        at: Location,
        unit: &[u8],
        cache: &crate::RecordCache,
    ) -> Result<KeptGroups, CorpusError> {
        let root = alloy_primitives::B256::from(self.root);
        let mut groups = self.groups_of(unit)?;
        for (group, _) in &mut groups {
            group.preimages = Vec::new();
            group.changes.shrink_to_fit();
        }
        groups.shrink_to_fit();
        let groups = Arc::new(groups);
        cache.insert_groups(&root, at.offset, groups.clone());
        Ok(groups)
    }

    /// The records of a lean unit's checked `payload`, as
    /// [`Self::records`] reads it.
    pub(crate) fn lean_records_of(&self, payload: &[u8]) -> Result<Vec<LeanRecord>, CorpusError> {
        parse_unit(&self.decode(payload)?)
            .map_err(|reason| self.invalid(&format!("a lean record {reason}")))
    }

    /// The records of the lean unit at `at`, from `cache` when it holds
    /// them, else read, checked, parsed and kept there, their slots without
    /// preimages as [`Self::groups_cached`] keeps groups.
    pub(crate) fn lean_cached(
        &self,
        at: Location,
        cache: &crate::RecordCache,
    ) -> Result<Arc<Vec<LeanRecord>>, CorpusError> {
        let root = alloy_primitives::B256::from(self.root);
        if let Some(records) = cache.lean(&root, at.offset) {
            return Ok(records);
        }
        let mut records = parse_unit(&self.decoded(at, LEAN_UNIT)?)
            .map_err(|reason| self.invalid(&format!("a lean record {reason}")))?;
        for record in &mut records {
            for slot in &mut record.account.storage {
                slot.preimages = Vec::new();
            }
            record.account.storage.shrink_to_fit();
        }
        records.shrink_to_fit();
        let records = Arc::new(records);
        cache.insert_lean(&root, at.offset, records.clone());
        Ok(records)
    }

    /// The byte range read at open: a bundle keeps it for the file.
    pub(crate) fn tail_range(&self) -> (u64, u64) {
        (self.tail.0, self.tail.1.len() as u64)
    }

    /// The key units that may hold positions from `low` to `high`.
    pub(crate) fn key_units_between(
        &self,
        low: &[u8],
        high: &[u8],
        cache: &crate::RecordCache,
    ) -> Result<Vec<Child>, CorpusError> {
        self.units_between(self.key_top()?, KEYS, low, high, Some(cache))
    }

    /// [`Self::key_units_between`], or none for positions more than `span`
    /// children of one level of the index apart, of which no page is read.
    pub(crate) fn key_units_within(
        &self,
        low: &[u8],
        high: &[u8],
        span: usize,
        cache: &crate::RecordCache,
    ) -> Result<Option<Vec<Child>>, CorpusError> {
        self.units_within(self.key_top()?, KEYS, low, high, span, Some(cache))
    }

    /// The groups in a decoded key unit.
    pub(crate) fn parse_groups(&self, unit: &[u8]) -> Result<Vec<(Group, bool)>, CorpusError> {
        self.groups_of(unit)
    }

    pub(crate) fn top(&self, kind: [u8; 2]) -> Result<(u8, Vec<Child>), CorpusError> {
        let record = self.record(self.section(kind)?, kind)?;
        decode_top(&record).map_err(|reason| self.invalid(&format!("an index top {reason}")))
    }

    fn key_top(&self) -> Result<&(u8, Vec<Child>), CorpusError> {
        if let Some(top) = self.key_top.get() {
            return Ok(top);
        }
        let top = self.top(KEYS.top)?;
        Ok(self.key_top.get_or_init(|| top))
    }

    /// The leaf entry `pick` leads to, level by level from `top`.
    fn walk(
        &self,
        (depth, top): &(u8, Vec<Child>),
        types: super::index::IndexTypes,
        pick: &dyn Fn(&[Child]) -> Option<usize>,
        cache: Option<&crate::RecordCache>,
    ) -> Result<Option<Child>, CorpusError> {
        let mut children = Level::Borrowed(top);
        for _ in 1..*depth {
            let Some(child) = pick(&children) else {
                return Ok(None);
            };
            children = Level::Kept(self.page(children[child].at, types.inner, false, cache)?);
        }
        let Some(page) = pick(&children) else {
            return Ok(None);
        };
        let units = self.page(children[page].at, types.leaf, true, cache)?;
        Ok(pick(&units).map(|unit| units[unit].clone()))
    }

    /// The units of the key index from the one that may hold `low` on, an
    /// index page read at a time.
    pub(crate) fn key_units_from(&self, low: &[u8]) -> Result<UnitsFrom<'_>, CorpusError> {
        let (depth, top) = self.key_top()?;
        let from = by_position(top, low).unwrap_or(0);
        Ok(UnitsFrom {
            file: self,
            depth: usize::from(*depth),
            low: low.to_vec(),
            levels: vec![VecDeque::from(top[from..].to_vec())],
        })
    }

    /// The first position of each page the key index's top lists.
    pub(crate) fn key_pages(&self) -> Result<impl Iterator<Item = &[u8]>, CorpusError> {
        let (_, top) = self.key_top()?;
        Ok(top.iter().map(|page| page.separator.as_slice()))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Every unit the key index lists, in order.
    pub(crate) fn key_units(&self) -> Result<Vec<Child>, CorpusError> {
        self.all_units(self.key_top()?, KEYS)
    }

    fn all_units(
        &self,
        (depth, top): &(u8, Vec<Child>),
        types: super::index::IndexTypes,
    ) -> Result<Vec<Child>, CorpusError> {
        let mut pages = top.clone();
        for _ in 1..*depth {
            let mut next = Vec::new();
            self.for_each_page(&pages, types.inner, |page| {
                decode_inner(page)
                    .and_then(|children| take_page(&mut next, children))
                    .map_err(|reason| self.invalid(&format!("an inner page {reason}")))
            })?;
            pages = next;
        }
        let mut units = Vec::new();
        self.for_each_page(&pages, types.leaf, |page| {
            decode_leaf(page)
                .and_then(|children| take_page(&mut units, children))
                .map_err(|reason| self.invalid(&format!("a leaf page {reason}")))
        })?;
        Ok(units)
    }

    /// Pass each of `pages`, records of type `kind`, to `each`, those that
    /// lie side by side taken with one read.
    fn for_each_page(
        &self,
        pages: &[Child],
        kind: [u8; 2],
        mut each: impl FnMut(&[u8]) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        for pages in pages.chunk_by(|page, next| follows(page.at, next.at)) {
            let mut start = 0;
            while start < pages.len() {
                let end = window_end(pages, start, WINDOW_BYTES);
                for page in self.records(&pages[start..end], kind)? {
                    each(&page)?;
                }
                start = end;
            }
        }
        Ok(())
    }

    /// The era's first parent and the locations of its header chunks.
    pub(crate) fn header_index(&self) -> Result<([u8; 32], Vec<Location>), CorpusError> {
        let index = self.record(self.section(HEADER_INDEX)?, HEADER_INDEX)?;
        let mut reader = Strict::new(&index);
        let truncated = || self.invalid("its header index is truncated");
        let (first, count, parent) = (
            reader.u64().ok_or_else(truncated)?,
            reader.u64().ok_or_else(truncated)?,
            reader.array().ok_or_else(truncated)?,
        );
        if first != self.footer.first_block
            || count != self.footer.blocks
            || parent != self.footer.first_parent
        {
            return Err(self.invalid("its header index disagrees with its footer"));
        }
        let mut chunks = Vec::new();
        while !reader.done() {
            chunks.push(Location::decode(&mut reader).ok_or_else(truncated)?);
        }
        if chunks.len() as u64 != count.div_ceil(super::write::HEADER_CHUNK_BLOCKS as u64) {
            return Err(self.invalid("its header index lists another count of chunks"));
        }
        Ok((parent, chunks))
    }

    /// The headers of the chunk at `at`.
    pub(crate) fn header_chunk(&self, at: Location) -> Result<Vec<Header>, CorpusError> {
        self.headers_of(&self.record(at, HEADER_CHUNK)?)
    }

    /// The headers of the first of the chunks at `at` and of each after it
    /// that one read takes with it.
    pub(crate) fn header_chunks(&self, at: &[Location]) -> Result<Vec<Vec<Header>>, CorpusError> {
        let chunks = at
            .iter()
            .map(|at| Child {
                separator: Vec::new(),
                ordinal: 0,
                keys: 0,
                at: *at,
            })
            .collect::<Vec<_>>();
        let run = chunks
            .windows(2)
            .take_while(|pair| follows(pair[0].at, pair[1].at))
            .count()
            + 1;
        let chunks = &chunks[..run.min(chunks.len())];
        self.records(&chunks[..window_end(chunks, 0, WINDOW_BYTES)], HEADER_CHUNK)?
            .iter()
            .map(|chunk| self.headers_of(chunk))
            .collect()
    }

    fn headers_of(&self, chunk: &[u8]) -> Result<Vec<Header>, CorpusError> {
        if !chunk.len().is_multiple_of(HEADER_BYTES) {
            return Err(self.invalid("a header chunk holds part of a header"));
        }
        Ok(chunk
            .as_chunks::<HEADER_BYTES>()
            .0
            .iter()
            .map(|header| {
                (
                    header[..32].try_into().unwrap_or_default(),
                    u64::from_le_bytes(header[32..40].try_into().unwrap_or_default()),
                    header[40..].try_into().unwrap_or_default(),
                )
            })
            .collect())
    }

    /// The era's first parent and per block its hash, timestamp and state
    /// root.
    pub(crate) fn headers(&self) -> Result<([u8; 32], Vec<Header>), CorpusError> {
        let (parent, chunks) = self.header_index()?;
        let blocks = super::write::HEADER_CHUNK_BLOCKS;
        let count = self.footer.blocks;
        let mut headers = Vec::with_capacity(usize::try_from(count).unwrap_or(0).min(1 << 16));
        for at in chunks {
            let chunk = self.header_chunk(at)?;
            // Reads find a block's header by its chunk: each but the last
            // holds as many blocks.
            if !headers.len().is_multiple_of(blocks) || chunk.len() > blocks {
                return Err(self.invalid(&format!(
                    "its header chunks do not hold {blocks} blocks each, the last aside"
                )));
            }
            headers.extend(chunk);
        }
        if headers.len() as u64 != count {
            return Err(self.invalid("its header chunks hold another count of blocks"));
        }
        Ok((parent, headers))
    }

    fn groups_of(&self, unit: &[u8]) -> Result<Vec<(Group, bool)>, CorpusError> {
        let mut reader = Strict::new(unit);
        let mut groups = Vec::new();
        while !reader.done() {
            match parse(&mut reader).map_err(|reason| self.invalid(&format!("a group {reason}")))? {
                Parsed::Group {
                    group,
                    continuation,
                } => {
                    if group
                        .changes
                        .last()
                        .is_some_and(|change| u64::from(change.offset) >= self.footer.blocks)
                    {
                        return Err(self.invalid("a group changes a block past the file's"));
                    }
                    groups.push((group, continuation));
                }
                Parsed::Skipped { .. } => {}
            }
        }
        Ok(groups)
    }

    /// The groups in `payload`, a key unit's as [`Self::records`] reads it.
    pub(crate) fn unit_groups(&self, payload: &[u8]) -> Result<Vec<(Group, bool)>, CorpusError> {
        let decoded = decompress(payload, MAX_UNIT_BYTES)
            .map_err(|reason| self.invalid(&format!("a unit {reason}")))?;
        self.groups_of(&decoded)
    }

    /// Every key's group in key order, a split key's fragments joined, each
    /// key after the one before.
    pub(crate) fn for_each_group(
        &self,
        mut each: impl FnMut(Group) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        self.groups()?.try_for_each(|group| each(group?))
    }

    /// Every key's group in key order as [`Self::for_each_group`] reads them,
    /// one unit decoded at a time.
    pub(crate) fn groups(&self) -> Result<Groups<'_>, CorpusError> {
        Ok(Groups {
            fragments: self.fragments_from(&[])?,
            pending: None,
        })
    }

    /// The groups' fragments from the first key at `low` or after it on.
    pub(crate) fn fragments_from(&self, low: &[u8]) -> Result<Fragments<'_>, CorpusError> {
        Ok(Fragments {
            file: self,
            units: self.key_units_from(low)?,
            low: low.to_vec(),
            decoded: VecDeque::new(),
            before: None,
        })
    }

    /// The units that may hold positions from `low` to `high`, in order:
    /// none when `high` comes before `low`.
    fn units_between(
        &self,
        top: &(u8, Vec<Child>),
        types: super::index::IndexTypes,
        low: &[u8],
        high: &[u8],
        cache: Option<&crate::RecordCache>,
    ) -> Result<Vec<Child>, CorpusError> {
        let units = self.units_within(top, types, low, high, usize::MAX, cache)?;
        Ok(units.unwrap_or_default())
    }

    /// [`Self::units_between`], or `None` once a level of the index has
    /// more than `span` children between the positions: their pages are
    /// not read.
    fn units_within(
        &self,
        (depth, top): &(u8, Vec<Child>),
        types: super::index::IndexTypes,
        low: &[u8],
        high: &[u8],
        span: usize,
        cache: Option<&crate::RecordCache>,
    ) -> Result<Option<Vec<Child>>, CorpusError> {
        if low > high {
            return Ok(Some(Vec::new()));
        }
        let range = |children: &[Child]| {
            by_position(children, high).map(|last| (by_position(children, low).unwrap_or(0), last))
        };
        let mut level = Level::Borrowed(top);
        for depth in (0..*depth).rev() {
            let Some((first, last)) = range(&level) else {
                return Ok(Some(Vec::new()));
            };
            if last - first >= span {
                return Ok(None);
            }
            let (kind, leaf) = if depth == 0 {
                (types.leaf, true)
            } else {
                (types.inner, false)
            };
            level = Level::Kept(if first == last {
                self.page(level[first].at, kind, leaf, cache)?
            } else {
                let mut joined = Vec::new();
                for child in &level[first..=last] {
                    joined.extend_from_slice(&self.page(child.at, kind, leaf, cache)?);
                }
                Arc::new(joined)
            });
        }
        let units =
            range(&level).map_or_else(Vec::new, |(first, last)| level[first..=last].to_vec());
        Ok(Some(units))
    }

    #[cfg(test)]
    /// The whole group of `key`, its fragments joined, or `None` when the
    /// file holds no change of it.
    pub(crate) fn group(&self, key: &super::Key) -> Result<Option<Group>, CorpusError> {
        let units = self.units_between(
            self.key_top()?,
            KEYS,
            &super::position(key, 0),
            &super::position(key, u32::MAX),
            None,
        )?;
        let mut found: Option<Group> = None;
        for unit in units {
            for (group, continuation) in self.groups_of(&self.decoded(unit.at, KEY_UNIT)?)? {
                if group.key != *key {
                    continue;
                }
                match (&mut found, continuation) {
                    (None, false) => found = Some(group),
                    (Some(open), true) => open.changes.extend(group.changes),
                    _ => return Err(self.invalid("a key's fragments are out of order")),
                }
            }
        }
        Ok(found)
    }

    /// The lean accounts of a period or base, in address order, a split
    /// account's storage joined.
    #[cfg(test)]
    pub(crate) fn for_each_account(
        &self,
        mut each: impl FnMut(super::lean::LeanAccount) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        let mut pending: Option<super::lean::LeanAccount> = None;
        self.for_each_record(|record| -> Result<(), CorpusError> {
            if record.continuation {
                let open = pending.as_mut().unwrap_or_else(|| unreachable!());
                open.storage.extend(record.account.storage);
            } else if let Some(done) = pending.replace(record.account) {
                each(done)?;
            }
            Ok(())
        })?;
        pending.map_or(Ok(()), each)
    }

    /// Each lean record of a period or base in order, an account's storage
    /// over several records when it is large; checks that accounts and a
    /// split account's slots are in order.
    pub(crate) fn for_each_record<E: From<CorpusError>>(
        &self,
        each: impl FnMut(LeanRecord) -> Result<(), E>,
    ) -> Result<(), E> {
        self.for_each_record_in(&self.key_units()?, each)
    }

    /// [`Self::for_each_record`] over `units`, consecutive key units of the
    /// file from one that starts an account.
    pub(crate) fn for_each_record_in<E: From<CorpusError>>(
        &self,
        units: &[Child],
        mut each: impl FnMut(LeanRecord) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut order = RecordOrder::new(self);
        let mut start = 0;
        while start < units.len() {
            let end = window_end(units, start, WINDOW_BYTES);
            let payloads = self.records(&units[start..end], LEAN_UNIT)?;
            start = end;
            // Decoded one unit at a time: a unit holds up to 64 MiB.
            for payload in &payloads {
                for record in self.lean_records_of(payload)? {
                    order.check(&record)?;
                    each(record)?;
                }
            }
        }
        Ok(())
    }

    /// [`Self::for_each_record`] for the accounts whose address starts with a
    /// byte in `first`, of the file's key `units`, each as `taken` takes it
    /// from its record. `threads` threads read, decode and take ahead. Whoever
    /// `each` hands them to checks their order.
    pub(crate) fn for_each_record_of<T: Send, E: From<CorpusError>>(
        &self,
        units: &[Child],
        first: &RangeInclusive<u8>,
        threads: usize,
        taken: impl Fn(LeanRecord) -> Result<T, CorpusError> + Sync,
        mut each: impl FnMut(T) -> Result<(), E>,
    ) -> Result<(), E> {
        let units = units_of(units, first);
        let windows = windows(units);
        crate::ordered::in_order(
            windows.len(),
            threads,
            1,
            |window, send| {
                // Taken whole before its turn, as most of the time goes there,
                // unless it decompresses to far more than a real one does.
                let (mut ahead, mut held) = (Vec::new(), 0);
                for payload in self.records(&units[windows[window].clone()], LEAN_UNIT)? {
                    for record in self.lean_records_of(&payload)? {
                        if first.contains(&record.account.address[0]) {
                            held += 1 + record.account.storage.len();
                            ahead.push(taken(record)?);
                        }
                    }
                    if held > MAX_AHEAD {
                        send(std::mem::take(&mut ahead))?;
                        held = 0;
                    }
                }
                send(ahead)
            },
            |ahead| ahead.into_iter().try_for_each(&mut each),
        )
    }

    /// Every code of the file's code section, by hash.
    #[cfg(test)]
    pub(crate) fn codes(
        &self,
    ) -> Result<std::collections::BTreeMap<[u8; 32], Vec<u8>>, CorpusError> {
        let mut codes = std::collections::BTreeMap::new();
        self.for_each_code(3, |hash, code| -> Result<(), CorpusError> {
            codes.insert(hash, code);
            Ok(())
        })?;
        Ok(codes)
    }

    /// The hashes of the codes in the file's code section, each code checked
    /// against its hash as it streams past.
    pub(crate) fn code_hashes(&self) -> Result<std::collections::BTreeSet<[u8; 32]>, CorpusError> {
        self.for_each_code(rayon::current_num_threads(), |_, _| Ok(()))
    }

    /// Each code of the file's code section in hash order, checked against
    /// its hash, with `threads` threads that read and decode ahead; return
    /// the hashes.
    pub(crate) fn for_each_code<E: From<CorpusError>>(
        &self,
        threads: usize,
        mut each: impl FnMut([u8; 32], Vec<u8>) -> Result<(), E>,
    ) -> Result<std::collections::BTreeSet<[u8; 32]>, E> {
        let mut hashes = std::collections::BTreeSet::new();
        self.for_each_code_of(&self.code_units()?, threads, |hash, code| {
            hashes.insert(hash);
            each(hash, code)
        })?;
        Ok(hashes)
    }

    /// Every unit of the file's code section, in order.
    pub(crate) fn code_units(&self) -> Result<Vec<Child>, CorpusError> {
        let top = self.top(CODES.top)?;
        if top.1.is_empty() {
            return Ok(Vec::new());
        }
        self.all_units(&top, CODES)
    }

    /// [`Self::for_each_code`] over `units`, consecutive ones of the section.
    pub(crate) fn for_each_code_of<E: From<CorpusError>>(
        &self,
        units: &[Child],
        threads: usize,
        mut each: impl FnMut([u8; 32], Vec<u8>) -> Result<(), E>,
    ) -> Result<(), E> {
        let windows = windows(units);
        let mut last = None;
        crate::ordered::in_order(
            windows.len(),
            threads,
            1,
            |window, send| {
                self.records(&units[windows[window].clone()], CODE_UNIT)?
                    .iter()
                    .try_for_each(|payload| {
                        let unit = self.decode(payload)?;
                        let codes = self.codes_in(&unit)?;
                        if codes
                            .iter()
                            .any(|(hash, code)| alloy_primitives::keccak256(code).0 != *hash)
                        {
                            return Err(
                                self.invalid("a code does not hash to the hash it is kept by")
                            );
                        }
                        send(
                            codes
                                .into_iter()
                                .map(|(hash, code)| (hash, code.to_vec()))
                                .collect::<Vec<_>>(),
                        )
                    })
            },
            |codes| {
                for (hash, code) in codes {
                    if last.replace(hash).is_some_and(|last| last >= hash) {
                        return Err(self.invalid("its codes are out of order").into());
                    }
                    each(hash, code)?;
                }
                Ok(())
            },
        )
    }

    /// A base's last header as RLP and the hashes of its last 256 blocks,
    /// newest first.
    pub(crate) fn base_head(&self) -> Result<(Vec<u8>, Vec<[u8; 32]>), CorpusError> {
        let payload = self.record(self.section(BASE_HEAD)?, BASE_HEAD)?;
        let mut reader = Strict::new(&payload);
        let header = reader
            .bytes()
            .ok_or_else(|| self.invalid("its head is truncated"))?
            .to_vec();
        let mut hashes = Vec::new();
        while !reader.done() {
            hashes.push(
                reader
                    .array()
                    .ok_or_else(|| self.invalid("its head is truncated"))?,
            );
        }
        Ok((header, hashes))
    }

    /// The first source era and the content roots of the eras a period or
    /// base compacts; `None` for a file without them.
    pub(crate) fn sources(&self) -> Result<Option<Sources>, CorpusError> {
        let Some(at) = self.footer.section(SOURCES) else {
            return Ok(None);
        };
        let payload = self.record(at, SOURCES)?;
        let mut reader = Strict::new(&payload);
        let truncated = || self.invalid("its sources are truncated");
        let first = reader.u64().ok_or_else(truncated)?;
        let count = reader.u64().ok_or_else(truncated)?;
        let roots = (0..count)
            .map(|_| reader.array().ok_or_else(truncated))
            .collect::<Result<Vec<_>, _>>()?;
        if !reader.done() {
            return Err(truncated());
        }
        Ok(Some((first, roots)))
    }

    /// A sidecar's primary content root.
    pub(crate) fn primary(&self) -> Result<[u8; 32], CorpusError> {
        let payload = self.record(self.section(PRIMARY)?, PRIMARY)?;
        payload
            .try_into()
            .map_err(|_| self.invalid("its primary root is not 32 bytes"))
    }

    /// Where a lookup of `item` reads in the filter at `filter`, which has
    /// `hashes` bytes of chunk hashes.
    fn lookup(&self, item: &[u8], filter: Location, hashes: usize) -> Result<Lookup, CorpusError> {
        let filter_bytes = u64::from(filter.bytes).saturating_sub(RECORD_HEADER_BYTES as u64);
        let filter_blocks = crate::filter::blocks_of(filter_bytes, hashes)
            .ok_or_else(|| self.invalid("its filter is not whole blocks with a hash per chunk"))?;
        let (block, bits) = locate(item, filter_blocks);
        let chunk = block * BLOCK_BYTES as u64 / CHUNK_BYTES as u64;
        let start = chunk * CHUNK_BYTES as u64;
        Ok(Lookup {
            bits,
            chunk,
            within: usize::try_from(block * BLOCK_BYTES as u64 - start).unwrap_or(0),
            offset: filter
                .offset
                .saturating_add(RECORD_HEADER_BYTES as u64 + start),
            bytes: (filter_bytes - start).min(CHUNK_BYTES as u64),
        })
    }

    /// Whether [`Self::may_hold_cached`] of `item` will take no request of
    /// its own: its chunk is in `cache`, or the reader keeps it or asked
    /// for it here without waiting. `false` while the filter's chunk hashes
    /// are not in `cache`, which place the chunk.
    pub(crate) fn hold_ahead(
        &self,
        item: &[u8],
        blocks: [u8; 2],
        chunks: [u8; 2],
        cache: &crate::RecordCache,
    ) -> bool {
        let (Ok(filter), Ok(chunks_at)) = (self.section(blocks), self.section(chunks)) else {
            return false;
        };
        let root = alloy_primitives::B256::from(self.root);
        let Some(lookup) = cache
            .hashes(&root, chunks_at.offset)
            .and_then(|hashes| self.lookup(item, filter, hashes.len()).ok())
        else {
            return false;
        };
        cache.chunk(&root, lookup.offset).is_some()
            || self
                .readable(lookup.offset, lookup.bytes)
                .is_ok_and(|length| self.reader.read_ahead(lookup.offset, length))
    }

    // Simultaneous cold lookups can each copy several MiB from the same
    // tail. Share the verified table only while a reader or cache holds it.
    fn filter_hashes(&self, at: Location, kind: [u8; 2]) -> Result<Arc<Vec<u8>>, CorpusError> {
        if let Some(bytes) = self.held(at) {
            let table = match kind {
                ADDRESS_CHUNKS => &self.address_hashes,
                KEY_CHUNKS => &self.key_hashes,
                _ => return self.record(at, kind).map(Arc::new),
            };
            let mut shared = table.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(hashes) = shared.upgrade() {
                return Ok(hashes);
            }
            if let Ok(payload) = self.checked(bytes, at, kind) {
                let hashes = Arc::new(payload);
                *shared = Arc::downgrade(&hashes);
                return Ok(hashes);
            }
        }
        // A missing or spoiled table may need I/O. Never hold the lock for it.
        self.record(at, kind).map(Arc::new)
    }

    /// Whether the filter in `blocks` may hold `item`, its chunk hashes, in
    /// `chunks`, and the chunk read kept in `cache`.
    pub(crate) fn may_hold_cached(
        &self,
        item: &[u8],
        blocks: [u8; 2],
        chunks: [u8; 2],
        cache: &crate::RecordCache,
    ) -> Result<bool, CorpusError> {
        let filter = self.section(blocks)?;
        let chunks_at = self.section(chunks)?;
        let root = alloy_primitives::B256::from(self.root);
        let hashes = if let Some(hashes) = cache.hashes(&root, chunks_at.offset) {
            hashes
        } else {
            let hashes = self.filter_hashes(chunks_at, chunks)?;
            cache.insert_hashes(&root, chunks_at.offset, hashes.clone());
            hashes
        };
        let Lookup {
            bits,
            chunk,
            within,
            offset,
            bytes,
        } = self.lookup(item, filter, hashes.len())?;
        let bytes = if let Some(bytes) = cache.chunk(&root, offset) {
            bytes
        } else {
            let length = self.readable(offset, bytes)?;
            let expected = hashes
                .get(usize::try_from(chunk * 32).unwrap_or(usize::MAX)..)
                .and_then(|rest| rest.get(..32));
            // A spoiled copy, as a stale cache serves it, is forgotten and the
            // chunk read once more.
            let mut verified = None;
            for _ in 0..2 {
                let mut bytes = vec![0; length];
                self.reader
                    .read_exact_at(&mut bytes, offset)
                    .map_err(|source| CorpusError::Io {
                        path: self.path.clone(),
                        source,
                    })?;
                crate::counters::count(blocks, bytes.len() as u64);
                if expected == Some(blake3::hash(&bytes).as_bytes().as_slice()) {
                    verified = Some(bytes);
                    break;
                }
                self.reader.forget(offset, bytes.len());
            }
            let bytes = Arc::new(verified.ok_or_else(|| {
                self.invalid("a filter chunk does not hash as its chunk hashes say")
            })?);
            cache.insert_chunk(&root, offset, bytes.clone());
            bytes
        };
        let block = bytes
            .get(within..within + BLOCK_BYTES)
            .ok_or_else(|| self.invalid("a filter chunk is shorter than its blocks"))?;
        Ok(holds(block, &bits))
    }

    /// Read the owner index top and both filters' chunk hashes now.
    pub(crate) fn preload_filters(&self) -> Result<(), CorpusError> {
        self.top(OWNERS.top)?;
        for chunks in [ADDRESS_CHUNKS, KEY_CHUNKS] {
            self.record(self.section(chunks)?, chunks)?;
        }
        Ok(())
    }

    /// The code that hashes to `hash` in the file's code section, from
    /// `cache` when it holds it, else read, checked and kept there.
    pub(crate) fn code(
        &self,
        hash: &[u8; 32],
        cache: &crate::RecordCache,
    ) -> Result<Option<alloy_primitives::Bytes>, CorpusError> {
        let kept = alloy_primitives::B256::from(*hash);
        if let Some(code) = cache.code(&kept) {
            return Ok(Some(code));
        }
        let top = self.top(CODES.top)?;
        if top.1.is_empty() {
            return Ok(None);
        }
        for unit in self.units_between(&top, CODES, hash, hash, Some(cache))? {
            let decoded = self.decoded(unit.at, *b"RC")?;
            let mut reader = Strict::new(&decoded);
            while !reader.done() {
                let found: [u8; 32] = reader
                    .array()
                    .ok_or_else(|| self.invalid("a code unit is truncated"))?;
                let code = reader
                    .bytes()
                    .ok_or_else(|| self.invalid("a code unit is truncated"))?;
                if found == *hash {
                    if alloy_primitives::keccak256(code).0 != *hash {
                        return Err(self.invalid("a code does not hash to the hash it is kept by"));
                    }
                    let code = alloy_primitives::Bytes::copy_from_slice(code);
                    cache.insert_code(&kept, code.clone());
                    return Ok(Some(code));
                }
            }
        }
        Ok(None)
    }

    /// Read every record the file holds outside its indexes, each checked
    /// against the hash its footer or chunk hashes name: every section,
    /// every header chunk and every chunk of its filters.
    pub(crate) fn verify_records(&self) -> Result<(), CorpusError> {
        for section in &self.footer.sections {
            // A filter is read by chunk, below.
            if ![ADDRESS_FILTER, KEY_FILTER].contains(&section.kind) {
                self.record(section.at, section.kind)?;
            }
        }
        if self.footer.section(HEADER_INDEX).is_some() {
            self.headers()?;
        }
        for (blocks, chunks) in [(ADDRESS_FILTER, ADDRESS_CHUNKS), (KEY_FILTER, KEY_CHUNKS)] {
            let (Some(filter), Some(at)) =
                (self.footer.section(blocks), self.footer.section(chunks))
            else {
                continue;
            };
            let hashes = self.record(at, chunks)?;
            let filter_bytes = u64::from(filter.bytes).saturating_sub(RECORD_HEADER_BYTES as u64);
            crate::filter::blocks_of(filter_bytes, hashes.len()).ok_or_else(|| {
                self.invalid("its filter is not whole blocks with a hash per chunk")
            })?;
            for (n, expected) in hashes.chunks(32).enumerate() {
                let start = n as u64 * CHUNK_BYTES as u64;
                let offset = filter
                    .offset
                    .saturating_add(RECORD_HEADER_BYTES as u64 + start);
                let length =
                    self.readable(offset, (filter_bytes - start).min(CHUNK_BYTES as u64))?;
                let mut bytes = vec![0; length];
                self.reader
                    .read_exact_at(&mut bytes, offset)
                    .map_err(|source| CorpusError::Io {
                        path: self.path.clone(),
                        source,
                    })?;
                if blake3::hash(&bytes).as_bytes().as_slice() != expected {
                    return Err(
                        self.invalid("a filter chunk does not hash as its chunk hashes say")
                    );
                }
            }
        }
        Ok(())
    }

    /// Read every page and unit of the index `types`, its units of record
    /// type `unit`, each checked against its hash, and check that the index
    /// routes to each unit as its writer places it: each page starts with
    /// its first child, and each unit's separator, first ordinal and count
    /// of keys follow from its edges and the edges of the unit before, which
    /// `bounds` reads from a decoded unit. Returns the keys the units start.
    pub(crate) fn verify_index(
        &self,
        types: IndexTypes,
        unit: [u8; 2],
        mut bounds: impl FnMut(&[u8]) -> Result<Bounds, CorpusError>,
    ) -> Result<u64, CorpusError> {
        if self.footer.section(types.top).is_none() {
            return Ok(0);
        }
        let unrouted =
            || self.invalid("its index does not route to its units as their edges place them");
        let starts = |page: &Child, children: &[Child]| {
            children.first().is_some_and(|first| {
                first.separator == page.separator && first.ordinal == page.ordinal
            })
        };
        let (depth, mut pages) = self.top(types.top)?;
        for _ in 1..depth {
            let mut next = Vec::new();
            for page in &pages {
                let children = decode_inner(&self.record(page.at, types.inner)?)
                    .map_err(|reason| self.invalid(&format!("an inner page {reason}")))?;
                if !starts(page, &children) {
                    return Err(unrouted());
                }
                next.extend(children);
            }
            pages = next;
        }
        let mut places = Places::default();
        for page in &pages {
            let units = decode_leaf(&self.record(page.at, types.leaf)?)
                .map_err(|reason| self.invalid(&format!("a leaf page {reason}")))?;
            if !starts(page, &units) {
                return Err(unrouted());
            }
            // A unit per thread at a time: a unit holds up to 64 MiB.
            for children in units.chunks(rayon::current_num_threads()) {
                let decoded = children
                    .par_iter()
                    .map(|child| self.decoded(child.at, unit))
                    .collect::<Result<Vec<_>, _>>()?;
                for (child, decoded) in children.iter().zip(decoded) {
                    let (first, last, keys) = bounds(&decoded)?;
                    if child.keys != keys
                        || places.next(&first, last, keys)
                            != Some((child.separator.clone(), child.ordinal))
                    {
                        return Err(unrouted());
                    }
                }
            }
        }
        Ok(places.keys())
    }

    /// The edges of a decoded key unit and the keys it starts: a split key
    /// starts in the unit of its first fragment.
    pub(crate) fn key_bounds(&self, unit: &[u8]) -> Result<Bounds, CorpusError> {
        let groups = self.groups_of(unit)?;
        let (Some((first, first_continues)), Some((last, last_continues))) =
            (groups.first(), groups.last())
        else {
            return Err(self.invalid("a key unit holds no key"));
        };
        let keys = groups.iter().filter(|(_, continues)| !continues).count() as u64;
        Ok((
            fragment_edges(&first.key, &first.changes, *first_continues)
                .0
                .to_vec(),
            fragment_edges(&last.key, &last.changes, *last_continues)
                .1
                .to_vec(),
            keys,
        ))
    }

    /// The edges of a decoded lean unit and the keys it holds.
    pub(crate) fn lean_bounds(&self, unit: &[u8]) -> Result<Bounds, CorpusError> {
        let records =
            parse_unit(unit).map_err(|reason| self.invalid(&format!("a lean record {reason}")))?;
        let (Some(first), Some(last)) = (records.first(), records.last()) else {
            return Err(self.invalid("a lean unit holds no record"));
        };
        Ok((
            record_edges(&first.account, first.continuation).0.to_vec(),
            record_edges(&last.account, last.continuation).1.to_vec(),
            records.iter().map(|record| record.account.keys()).sum(),
        ))
    }

    /// The edges of a decoded code unit, its first and last code's hashes,
    /// and the codes it holds.
    pub(crate) fn code_bounds(&self, unit: &[u8]) -> Result<Bounds, CorpusError> {
        let codes = self.codes_in(unit)?;
        let (Some((first, _)), Some((last, _))) = (codes.first(), codes.last()) else {
            return Err(self.invalid("a code unit holds no code"));
        };
        Ok((first.to_vec(), last.to_vec(), codes.len() as u64))
    }

    /// The codes of a decoded code unit, each with the hash it is kept by.
    fn codes_in<'a>(&self, unit: &'a [u8]) -> Result<Vec<KeptCode<'a>>, CorpusError> {
        let truncated = || self.invalid("a code unit is truncated");
        let mut reader = Strict::new(unit);
        let mut codes = Vec::new();
        while !reader.done() {
            let hash: [u8; 32] = reader.array().ok_or_else(truncated)?;
            codes.push((hash, reader.bytes().ok_or_else(truncated)?));
        }
        Ok(codes)
    }

    /// The roots of a period or base whose accounts `accounts` hands to
    /// the hasher in order, with the file's own headers and codes.
    pub(crate) fn lean_roots(
        &self,
        accounts: impl FnOnce(&mut super::content::ContentHasher) -> Result<(), CorpusError>,
    ) -> Result<super::content::Roots, CorpusError> {
        let mut content = super::content::ContentHasher::default();
        content.headers(&self.footer.first_parent);
        if self.footer.section(BASE_HEAD).is_some() {
            let (header, hashes) = self.base_head()?;
            let mut payload = Vec::new();
            super::put_bytes(&mut payload, &header);
            for hash in &hashes {
                payload.extend_from_slice(hash);
            }
            content.headers(&payload);
        }
        accounts(&mut content)?;
        self.for_each_code(
            rayon::current_num_threads(),
            |hash, code| -> Result<(), CorpusError> {
                content.code(&hash, &code);
                Ok(())
            },
        )?;
        Ok(content.finish(
            self.footer.kind,
            self.footer.chain_id,
            self.footer.first_block,
            self.footer.blocks,
        ))
    }

    /// The edges of a decoded owner unit and the owners it starts: an owner
    /// whose ordinals continue from the unit before, `previous` names, starts
    /// there. `previous` then names the unit's last owner.
    pub(crate) fn owner_bounds(
        &self,
        unit: &[u8],
        previous: &mut Option<[u8; 20]>,
    ) -> Result<Bounds, CorpusError> {
        let records = owner_records_in(unit).map_err(|reason| self.invalid(reason))?;
        let edge = |record: Option<&OwnerRecord>, first: bool| {
            let (owner, ordinals) = record?;
            let ordinal = if first {
                ordinals.first()
            } else {
                ordinals.last()
            };
            Some(super::write::owner_position(owner, *ordinal?).to_vec())
        };
        let (Some(first), Some(last)) = (edge(records.first(), true), edge(records.last(), false))
        else {
            return Err(self.invalid("an owner unit holds no ordinal"));
        };
        let mut starts = 0;
        for (owner, ordinals) in &records {
            if ordinals.is_empty() {
                return Err(self.invalid("an owner record lists no ordinal"));
            }
            if *previous != Some(*owner) {
                starts += 1;
                *previous = Some(*owner);
            }
        }
        Ok((first, last, starts))
    }

    /// The ordinals of the keys a sidecar attributes to `owner`, in order,
    /// from each record of its address in the units its postings span.
    pub(crate) fn owned(&self, owner: &[u8; 20]) -> Result<Vec<u64>, CorpusError> {
        let top = self.top(OWNERS.top)?;
        if top.1.is_empty() {
            return Ok(Vec::new());
        }
        let units = self.units_between(
            &top,
            OWNERS,
            &super::write::owner_position(owner, 0),
            &super::write::owner_position(owner, u64::MAX),
            None,
        )?;
        let mut listed: Vec<u64> = Vec::new();
        for unit in units {
            let decoded = self.decoded(unit.at, OWNER_UNIT)?;
            for ordinal in owner_ordinals(&decoded, owner).map_err(|reason| self.invalid(reason))? {
                if listed.last().is_some_and(|last| *last >= ordinal) {
                    return Err(self.invalid("an owner's records repeat an ordinal"));
                }
                listed.push(ordinal);
            }
        }
        Ok(listed)
    }

    /// The unit of the index `types` whose range holds `position`, its
    /// top and pages from `cache` when one is given and holds them, and kept
    /// there.
    pub(crate) fn unit_at(
        &self,
        types: super::index::IndexTypes,
        position: &[u8],
        cache: Option<&crate::RecordCache>,
    ) -> Result<Option<Child>, CorpusError> {
        let root = self.root();
        let offset = self.section(types.top)?.offset;
        let top = if let Some(top) = cache.and_then(|cache| cache.top(&root, offset)) {
            top
        } else {
            let top = Arc::new(self.top(types.top)?);
            if let Some(cache) = cache {
                cache.insert_top(&root, offset, top.clone());
            }
            top
        };
        if top.1.is_empty() {
            return Ok(None);
        }
        self.walk(
            &top,
            types,
            &|children| by_position(children, position),
            cache,
        )
    }

    /// The payload of the section of type `kind`.
    pub(crate) fn section_payload(&self, kind: [u8; 2]) -> Result<Vec<u8>, CorpusError> {
        self.record(self.section(kind)?, kind)
    }

    /// The length of the payload of the section of type `kind`, as the
    /// footer locates it, without reading it.
    pub(crate) fn payload_bytes(&self, kind: [u8; 2]) -> Result<u64, CorpusError> {
        Ok(u64::from(self.section(kind)?.bytes).saturating_sub(RECORD_HEADER_BYTES as u64))
    }

    /// The unit holding the key of `ordinal` and the keys before it there.
    pub(crate) fn unit_of_ordinal(
        &self,
        ordinal: u64,
    ) -> Result<Option<(Child, u64)>, CorpusError> {
        let found = self.walk(
            self.key_top()?,
            KEYS,
            &|children| by_ordinal(children, ordinal),
            None,
        )?;
        Ok(found.map(|unit| {
            let before = ordinal - unit.ordinal;
            (unit, before)
        }))
    }

    pub(crate) fn kind(&self) -> FileKind {
        self.footer.kind
    }

    /// The hash of the file's footer, which names its records in a cache.
    pub(crate) fn root(&self) -> alloy_primitives::B256 {
        alloy_primitives::B256::from(self.root)
    }

    /// The roots of what the file holds, computed from its records; zero for
    /// a file without them. Each key read on the way goes into `derived`,
    /// when given, as the file's sidecar derives it.
    pub(crate) fn computed_roots(
        &self,
        mut derived: Option<&mut super::write::Derived>,
    ) -> Result<super::content::Roots, CorpusError> {
        let mut content = super::content::ContentHasher::default();
        let mut ordinal = 0;
        match self.footer.kind {
            FileKind::Era | FileKind::Logs => {
                let (parent, headers) = self.headers()?;
                content.headers(&parent);
                for chunk in headers.chunks(super::write::HEADER_CHUNK_BLOCKS) {
                    let mut payload = Vec::with_capacity(chunk.len() * HEADER_BYTES);
                    for (hash, timestamp, state_root) in chunk {
                        payload.extend_from_slice(hash);
                        payload.extend_from_slice(&timestamp.to_le_bytes());
                        payload.extend_from_slice(state_root);
                    }
                    content.headers(&payload);
                }
                self.for_each_group(|group| {
                    content.group(&group);
                    if let Some(derived) = derived.as_deref_mut() {
                        derived.add(&group.key, ordinal, &group.preimages);
                    }
                    ordinal += 1;
                    Ok(())
                })?;
            }
            FileKind::Period | FileKind::Base => {
                return self.lean_roots(|content| {
                    self.for_each_record(|record| -> Result<(), CorpusError> {
                        content.account(&record.account);
                        if let Some(derived) = derived.as_deref_mut() {
                            ordinal = derived.add_lean(&record.account, ordinal);
                        }
                        Ok(())
                    })
                });
            }
            _ => {
                return Ok(super::content::Roots {
                    content: [0; 32],
                    changes: [0; 32],
                });
            }
        }
        Ok(content.finish(
            self.footer.kind,
            self.footer.chain_id,
            self.footer.first_block,
            self.footer.blocks,
        ))
    }
}

/// The units of one index of a file, decoded in order.
pub(crate) struct DecodedUnits<'a> {
    file: &'a File,
    units: std::vec::IntoIter<Child>,
    kind: [u8; 2],
}

impl<'a> DecodedUnits<'a> {
    /// The units of the index `types` of `file`, of record type `kind`.
    pub(crate) fn new(
        file: &'a File,
        types: IndexTypes,
        kind: [u8; 2],
    ) -> Result<Self, CorpusError> {
        let top = file.top(types.top)?;
        let units = if top.1.is_empty() {
            Vec::new()
        } else {
            file.all_units(&top, types)?
        };
        Ok(Self {
            file,
            units: units.into_iter(),
            kind,
        })
    }
}

impl Iterator for DecodedUnits<'_> {
    type Item = Result<Vec<u8>, CorpusError>;

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.units.next()?;
        Some(self.file.decoded(next.at, self.kind))
    }
}

/// The units of one index of a file, decoded in order, compared with the
/// records handed to it in order: whether they hold those records and
/// nothing else, as a writer packing them would.
pub(crate) struct UnitStream<'a> {
    units: DecodedUnits<'a>,
    unit: Vec<u8>,
    at: usize,
    same: bool,
}

impl<'a> UnitStream<'a> {
    /// The units of the index `types` of `file`, of record type `kind`.
    pub(crate) fn new(
        file: &'a File,
        types: IndexTypes,
        kind: [u8; 2],
    ) -> Result<Self, CorpusError> {
        Ok(Self {
            units: DecodedUnits::new(file, types, kind)?,
            unit: Vec::new(),
            at: 0,
            same: true,
        })
    }

    /// Compare `record` with the bytes the units hold next.
    pub(crate) fn push(&mut self, mut record: &[u8]) -> Result<(), CorpusError> {
        while self.same && !record.is_empty() {
            if self.at == self.unit.len() {
                let Some(next) = self.units.next() else {
                    self.same = false;
                    break;
                };
                (self.unit, self.at) = (next?, 0);
            }
            let take = record.len().min(self.unit.len() - self.at);
            self.same = record[..take] == self.unit[self.at..self.at + take];
            record = &record[take..];
            self.at += take;
        }
        Ok(())
    }

    /// Whether the units held the records handed in, and nothing after
    /// them.
    pub(crate) fn finish(mut self) -> bool {
        self.same && self.at == self.unit.len() && self.units.next().is_none()
    }
}

/// The key ordinals an owner unit `unit` attributes to `owner`, or why it is
/// malformed.
fn owner_ordinals(unit: &[u8], owner: &[u8; 20]) -> Result<Vec<u64>, &'static str> {
    Ok(owner_records_in(unit)?
        .into_iter()
        .filter(|(address, _)| address == owner)
        .flat_map(|(_, ordinals)| ordinals)
        .collect())
}

/// Every record of the owner unit `unit`, in order: an owner and the
/// ordinals it lists.
pub(crate) fn owner_records_in(unit: &[u8]) -> Result<Vec<OwnerRecord>, &'static str> {
    let truncated = "an owner unit is truncated";
    let mut reader = Strict::new(unit);
    let mut records = Vec::new();
    while !reader.done() {
        let address: [u8; 20] = reader.array().ok_or(truncated)?;
        let count = reader.length().ok_or(truncated)?;
        let mut ordinals = Vec::with_capacity(count.min(1 << 16));
        let mut ordinal = 0_u64;
        for n in 0..count {
            let step = reader.varint().ok_or(truncated)?;
            ordinal = if n == 0 {
                step
            } else if step == 0 {
                return Err("an owner unit repeats an ordinal");
            } else {
                ordinal.checked_add(step).ok_or(truncated)?
            };
            ordinals.push(ordinal);
        }
        records.push((address, ordinals));
    }
    Ok(records)
}

/// The units of a file's key index from a position on: the children not yet
/// taken of a page on each level of the index, the top's first.
pub(crate) struct UnitsFrom<'a> {
    file: &'a File,
    /// The levels of pages the index has, its top's children the first.
    depth: usize,
    low: Vec<u8>,
    levels: Vec<VecDeque<Child>>,
}

impl Iterator for UnitsFrom<'_> {
    type Item = Result<Child, CorpusError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let level = self.levels.len();
            let Some(child) = self.levels.last_mut()?.pop_front() else {
                self.levels.pop();
                continue;
            };
            if level > self.depth {
                return Some(Ok(child));
            }
            let leaf = level == self.depth;
            let kind = if leaf { KEYS.leaf } else { KEYS.inner };
            match self.file.page(child.at, kind, leaf, None) {
                Ok(page) => {
                    let from = by_position(&page, &self.low).unwrap_or(0);
                    self.levels.push(VecDeque::from(page[from..].to_vec()));
                }
                Err(error) => {
                    self.levels.clear();
                    return Some(Err(error));
                }
            }
        }
    }
}

/// The groups of a file in key order as its units hold them, each with
/// whether it goes on with the key of the one before, from the blocks after
/// its last: a split key's changes come a fragment at a time.
pub(crate) struct Fragments<'a> {
    file: &'a File,
    units: UnitsFrom<'a>,
    low: Vec<u8>,
    decoded: VecDeque<(Group, bool)>,
    /// The key of the fragment before, and the block of its last change.
    before: Option<(Key, u32)>,
}

impl Fragments<'_> {
    /// Why `group` cannot come after the fragment before, if it cannot.
    fn refused(&mut self, group: &Group, continuation: bool) -> Option<&'static str> {
        let (first, last) = (group.changes.first()?, group.changes.last()?);
        match (self.before.replace((group.key, last.offset)), continuation) {
            (Some((key, end)), true) if key == group.key => (end >= first.offset)
                .then_some("a fragment starts before its key's previous one ends"),
            (_, true) => Some("a fragment continues no key"),
            (Some((key, _)), false) if key >= group.key => Some("its keys are out of order"),
            _ => None,
        }
    }
}

impl Iterator for Fragments<'_> {
    type Item = Result<(Group, bool), CorpusError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some((group, continuation)) = self.decoded.pop_front() else {
                match (self.units.next()?)
                    .and_then(|unit| self.file.decoded(unit.at, KEY_UNIT))
                    .and_then(|decoded| self.file.groups_of(&decoded))
                {
                    Ok(groups) => self.decoded = groups.into(),
                    Err(error) => return Some(Err(error)),
                }
                continue;
            };
            if group.key.as_slice() < self.low.as_slice() {
                continue;
            }
            return Some(match self.refused(&group, continuation) {
                Some(reason) => Err(self.file.invalid(reason)),
                None => Ok((group, continuation)),
            });
        }
    }
}

/// The groups of a file in key order, a split key's fragments joined.
pub(crate) struct Groups<'a> {
    fragments: Fragments<'a>,
    pending: Option<Group>,
}

impl Iterator for Groups<'_> {
    type Item = Result<Group, CorpusError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.fragments.next() {
                Some(Ok((group, true))) => {
                    if let Some(open) = &mut self.pending {
                        open.changes.extend(group.changes);
                    }
                }
                Some(Ok((group, false))) => {
                    if let Some(done) = self.pending.replace(group) {
                        return Some(Ok(done));
                    }
                }
                Some(Err(error)) => return Some(Err(error)),
                None => return self.pending.take().map(Ok),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{super::put_varint, *};

    #[test]
    fn an_index_that_lists_a_page_twice_is_refused() {
        let page = |separators: [u8; 2]| {
            separators.map(|separator| Child {
                separator: vec![separator],
                ordinal: 0,
                keys: 0,
                at: Location {
                    offset: 0,
                    bytes: 1,
                    hash: Default::default(),
                },
            })
        };
        let mut children = Vec::new();
        for next in [[1, 2], [3, 4]] {
            assert_eq!(take_page(&mut children, page(next).into()), Ok(()));
        }
        assert!(take_page(&mut children, page([3, 4]).into()).is_err());
        assert_eq!(children.len(), 4);
    }

    /// An owner unit lists each owner's key ordinals in increasing order:
    /// one that repeats an ordinal is refused.
    #[test]
    fn an_owner_unit_that_repeats_an_ordinal_is_refused() {
        let unit = |steps: &[u64]| {
            let mut unit = vec![0x44; 20];
            put_varint(&mut unit, steps.len() as u64);
            for step in steps {
                put_varint(&mut unit, *step);
            }
            unit
        };
        assert_eq!(owner_ordinals(&unit(&[3, 2]), &[0x44; 20]), Ok(vec![3, 5]));
        assert!(owner_ordinals(&unit(&[3, 0]), &[0x44; 20]).is_err());
    }
}
