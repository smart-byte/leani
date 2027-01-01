//! A run holds blocks of prefix-truncated entries, with a full key every 16
//! entries for a binary search, snappy-compressed where that saves a tenth and
//! each followed by a checksum, then the block index, the bloom filter, the
//! addresses whose storage its changes wiped, and a footer. A wipe hides the
//! address's slots in older runs, not the run's own, which the account wrote
//! after it.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
    fmt,
    fs::{self, File},
    io::{BufWriter, Write},
    ops::Range,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use super::{Entry, KeyRange, STORAGE};
use crate::ReplayError;

const RUN_MAGIC: u64 = u64::from_le_bytes(*b"lsr.run2");
/// Uncompressed bytes after which a block ends.
const BLOCK_BYTES: usize = if cfg!(test) { 256 } else { 4 << 10 };
/// Entries between two full keys of a block.
const RESTART_INTERVAL: u64 = if cfg!(test) { 2 } else { 16 };
/// Largest block once decompressed: a block holds at least one entry, and
/// code entries reach a megabyte.
const MAX_BLOCK_BYTES: usize = 4 << 20;
const BLOOM_BITS_PER_KEY: u64 = 10;
const BLOOM_PROBES: usize = 7;
const FOOTER_WORDS: usize = 10;
const FOOTER_BYTES: usize = FOOTER_WORDS * 8;

/// A stable 64-bit hash: bloom filters and checksums are written to disk.
pub(super) fn key_hash(bytes: &[u8]) -> u64 {
    let mut hash = 0x243f_6a88_85a3_08d3_u64 ^ bytes.len() as u64;
    for chunk in bytes.chunks(8) {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        hash = (hash ^ u64::from_le_bytes(word))
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left(29);
    }
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

#[derive(Clone, Debug)]
struct Bloom {
    words: Vec<u64>,
}

impl Bloom {
    fn with_keys(keys: u64) -> Self {
        let bits = keys
            .saturating_mul(BLOOM_BITS_PER_KEY)
            .max(64)
            .next_multiple_of(64);
        Self {
            words: vec![0; usize::try_from(bits / 64).unwrap_or(usize::MAX)],
        }
    }

    fn positions(&self, hash: u64) -> [u64; BLOOM_PROBES] {
        let bits = self.words.len() as u64 * 64;
        let step = hash.rotate_left(32) | 1;
        std::array::from_fn(|probe| hash.wrapping_add((probe as u64).wrapping_mul(step)) % bits)
    }

    fn insert(&mut self, hash: u64) {
        for bit in self.positions(hash) {
            self.words[(bit / 64) as usize] |= 1 << (bit % 64);
        }
    }

    fn may_contain(&self, hash: u64) -> bool {
        self.positions(hash)
            .iter()
            .all(|bit| self.words[(bit / 64) as usize] & (1 << (bit % 64)) != 0)
    }
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value.to_le_bytes()[0] | 0x80);
        value >>= 7;
    }
    out.push(value.to_le_bytes()[0]);
}

fn get_varint(bytes: &[u8], position: &mut usize) -> Option<u64> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*position)?;
        *position += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

/// Decode the entry at `position`, rebuilding its key in `key` from the
/// previous one; returns the range of its value, `None` for a deletion.
fn decode_entry(
    block: &[u8],
    position: &mut usize,
    key: &mut Vec<u8>,
) -> Result<Option<Range<usize>>, ReplayError> {
    let corrupt = || ReplayError::Corrupt("a run block holds a malformed entry".to_owned());
    let shared =
        usize::try_from(get_varint(block, position).ok_or_else(corrupt)?).map_err(|_| corrupt())?;
    let unshared =
        usize::try_from(get_varint(block, position).ok_or_else(corrupt)?).map_err(|_| corrupt())?;
    let value =
        usize::try_from(get_varint(block, position).ok_or_else(corrupt)?).map_err(|_| corrupt())?;
    if shared > key.len() {
        return Err(corrupt());
    }
    key.truncate(shared);
    let suffix = block
        .get(*position..*position + unshared)
        .ok_or_else(corrupt)?;
    key.extend_from_slice(suffix);
    *position += unshared;
    let range = *position..*position + value;
    if range.end > block.len() {
        return Err(corrupt());
    }
    *position = range.end;
    Ok((value > 0).then_some(range))
}

/// The shortest key at least `last` and below `next`, given `last < next`:
/// a block's index key, which only has to separate it from the next block.
fn separator(last: &[u8], next: &[u8]) -> Vec<u8> {
    let common = last.iter().zip(next).take_while(|(a, b)| a == b).count();
    match (last.get(common), next.get(common)) {
        (Some(&low), Some(&high)) if u16::from(low) + 1 < u16::from(high) => {
            let mut separator = last[..common].to_vec();
            separator.push(low + 1);
            separator
        }
        _ => last.to_vec(),
    }
}

fn run_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("{id:010}.run"))
}

#[derive(Debug)]
pub(super) struct RunWriter {
    directory: PathBuf,
    id: u64,
    file: BufWriter<File>,
    written: u64,
    block: Vec<u8>,
    block_entries: u64,
    /// Offsets of the block's entries that hold their full key.
    restarts: Vec<u32>,
    last: Vec<u8>,
    index: Vec<u8>,
    /// The stored length and entries of the last block written, whose index
    /// entry waits for the next block's first key.
    pending: Option<(u64, u64)>,
    blocks: u64,
    bloom: Bloom,
    entries: u64,
}

impl RunWriter {
    pub(super) fn create(
        directory: &Path,
        id: u64,
        expected_keys: u64,
    ) -> Result<Self, ReplayError> {
        let file = File::create(run_path(directory, id))?;
        Ok(Self {
            directory: directory.to_owned(),
            id,
            file: BufWriter::with_capacity(1 << 20, file),
            written: 0,
            block: Vec::with_capacity(BLOCK_BYTES * 2),
            block_entries: 0,
            restarts: Vec::new(),
            last: Vec::new(),
            index: Vec::new(),
            pending: None,
            blocks: 0,
            bloom: Bloom::with_keys(expected_keys),
            entries: 0,
        })
    }

    /// Add the next entry, `None` deleting `key`; keys must increase.
    pub(super) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<(), ReplayError> {
        if self.entries > 0 && key <= self.last.as_slice() {
            return Err(ReplayError::Corrupt("run keys do not increase".to_owned()));
        }
        if let Some((length, entries)) = self.pending.take() {
            let separator = separator(&self.last, key);
            self.index_entry(&separator, length, entries);
        }
        let shared = if self.block_entries.is_multiple_of(RESTART_INTERVAL) {
            self.restarts.push(
                u32::try_from(self.block.len())
                    .map_err(|_| ReplayError::Corrupt("a run block is too large".to_owned()))?,
            );
            0
        } else {
            self.last
                .iter()
                .zip(key)
                .take_while(|(a, b)| a == b)
                .count()
        };
        put_varint(&mut self.block, shared as u64);
        put_varint(&mut self.block, (key.len() - shared) as u64);
        put_varint(&mut self.block, value.map_or(0, <[u8]>::len) as u64);
        self.block.extend_from_slice(&key[shared..]);
        self.block.extend_from_slice(value.unwrap_or_default());
        self.last.clear();
        self.last.extend_from_slice(key);
        self.bloom.insert(key_hash(key));
        self.entries += 1;
        self.block_entries += 1;
        if self.block.len() >= BLOCK_BYTES {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<(), ReplayError> {
        if self.block.is_empty() {
            return Ok(());
        }
        for restart in &self.restarts {
            self.block.extend_from_slice(&restart.to_le_bytes());
        }
        let restarts = u32::try_from(self.restarts.len()).unwrap_or(u32::MAX);
        self.block.extend_from_slice(&restarts.to_le_bytes());
        self.restarts.clear();
        let compressed = snap::raw::Encoder::new()
            .compress_vec(&self.block)
            .map_err(|error| {
                ReplayError::Corrupt(format!("a run block does not compress: {error}"))
            })?;
        let mut stored = Vec::with_capacity(self.block.len() + 5);
        if compressed.len() * 10 < self.block.len() * 9 {
            stored.push(1);
            stored.extend_from_slice(&compressed);
        } else {
            stored.push(0);
            stored.extend_from_slice(&self.block);
        }
        let checksum = key_hash(&stored).to_le_bytes();
        stored.extend_from_slice(&checksum[..4]);
        self.file.write_all(&stored)?;
        self.pending = Some((stored.len() as u64, self.block_entries));
        self.written += stored.len() as u64;
        self.blocks += 1;
        self.block.clear();
        self.block_entries = 0;
        Ok(())
    }

    fn index_entry(&mut self, key: &[u8], length: u64, entries: u64) {
        put_varint(&mut self.index, key.len() as u64);
        self.index.extend_from_slice(key);
        put_varint(&mut self.index, length);
        put_varint(&mut self.index, entries);
    }

    /// End the last block: nothing more is added to it.
    fn close(&mut self) -> Result<(), ReplayError> {
        self.flush_block()?;
        if let Some((length, entries)) = self.pending.take() {
            let last = std::mem::take(&mut self.last);
            self.index_entry(&last, length, entries);
        }
        Ok(())
    }

    /// End this run with what `next` holds, whose keys all follow its own and
    /// which was created for as many; `next`'s file is gone then.
    pub(super) fn append(&mut self, mut next: Self) -> Result<(), ReplayError> {
        self.close()?;
        next.close()?;
        self.file.flush()?;
        drop(
            next.file
                .into_inner()
                .map_err(std::io::IntoInnerError::into_error)?,
        );
        let path = run_path(&next.directory, next.id);
        std::io::copy(&mut File::open(&path)?, self.file.get_mut())?;
        fs::remove_file(path)?;
        self.index.append(&mut next.index);
        for (word, other) in self.bloom.words.iter_mut().zip(next.bloom.words) {
            *word |= other;
        }
        self.written += next.written;
        self.blocks += next.blocks;
        self.entries += next.entries;
        Ok(())
    }

    /// Write the index, filter, `wipes` and footer and sync the file; `None`
    /// when the run holds nothing.
    pub(super) fn finish(
        mut self,
        mut wipes: Vec<[u8; 20]>,
    ) -> Result<Option<Arc<Run>>, ReplayError> {
        self.close()?;
        wipes.sort_unstable();
        wipes.dedup();
        let path = run_path(&self.directory, self.id);
        if self.entries == 0 && wipes.is_empty() {
            drop(self.file);
            fs::remove_file(&path)?;
            return Ok(None);
        }
        let index_offset = self.written;
        self.file.write_all(&self.index)?;
        let bloom_offset = index_offset + self.index.len() as u64;
        for word in &self.bloom.words {
            self.file.write_all(&word.to_le_bytes())?;
        }
        let wipes_offset = bloom_offset + self.bloom.words.len() as u64 * 8;
        for wipe in &wipes {
            self.file.write_all(wipe)?;
        }
        let mut footer = [
            RUN_MAGIC,
            index_offset,
            self.index.len() as u64,
            self.blocks,
            bloom_offset,
            self.bloom.words.len() as u64,
            wipes_offset,
            wipes.len() as u64,
            self.entries,
            0,
        ];
        footer[FOOTER_WORDS - 1] = key_hash(&footer_bytes(&footer[..FOOTER_WORDS - 1]));
        self.file.write_all(&footer_bytes(&footer))?;
        self.file
            .into_inner()
            .map_err(std::io::IntoInnerError::into_error)?
            .sync_all()?;
        Ok(Some(Arc::new(Run::open(&self.directory, self.id)?)))
    }
}

fn footer_bytes(words: &[u64]) -> Vec<u8> {
    words.iter().flat_map(|word| word.to_le_bytes()).collect()
}

/// An opened run: its block index, filter and wipes, read up front.
pub(super) struct Run {
    pub(super) id: u64,
    pub(super) path: PathBuf,
    file: File,
    blocks: BlockIndex,
    bloom: Bloom,
    wipes: Vec<[u8; 20]>,
    entries: u64,
    pub(super) bytes: u64,
}

/// Each block's key, at least its last key and below the next block's
/// first, in one buffer, and where the block lies in the file.
#[derive(Default)]
struct BlockIndex {
    keys: Vec<u8>,
    key_ends: Vec<u32>,
    offsets: Vec<u64>,
    lengths: Vec<u32>,
    entries: Vec<u32>,
}

impl BlockIndex {
    fn len(&self) -> usize {
        self.offsets.len()
    }

    fn key(&self, block: usize) -> &[u8] {
        let start = block
            .checked_sub(1)
            .map_or(0, |previous| self.key_ends[previous] as usize);
        &self.keys[start..self.key_ends[block] as usize]
    }
}

impl fmt::Debug for Run {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Run")
            .field("path", &self.path)
            .field("entries", &self.entries)
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

/// Little-endian 64-bit words.
fn le_words(bytes: &[u8]) -> Vec<u64> {
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|word| u64::from_le_bytes(*word))
        .collect()
}

pub(super) enum Lookup {
    Value(Vec<u8>),
    Deleted,
    Absent,
}

impl Run {
    pub(super) fn open(directory: &Path, id: u64) -> Result<Self, ReplayError> {
        Self::open_with(directory, id, true)
    }

    /// Open the run, without its bloom filter unless `bloom`: a lookup then
    /// reads the block a key would be in even when the run lacks the key.
    pub(super) fn open_with(directory: &Path, id: u64, bloom: bool) -> Result<Self, ReplayError> {
        let path = run_path(directory, id);
        let corrupt =
            |reason: &str| ReplayError::Corrupt(format!("run {}: {reason}", path.display()));
        let file = File::open(&path)?;
        let bytes = file.metadata()?.len();
        let footer_offset = bytes
            .checked_sub(FOOTER_BYTES as u64)
            .ok_or_else(|| corrupt("too short"))?;
        let mut footer = [0; FOOTER_BYTES];
        file.read_exact_at(&mut footer, footer_offset)?;
        let words: Vec<u64> = footer
            .as_chunks::<8>()
            .0
            .iter()
            .map(|word| u64::from_le_bytes(*word))
            .collect();
        let [
            magic,
            index_offset,
            index_length,
            blocks,
            bloom_offset,
            bloom_words,
            wipes_offset,
            wipe_count,
            entries,
            checksum,
        ] = words[..]
        else {
            return Err(corrupt("a malformed footer"));
        };
        if magic != RUN_MAGIC || checksum != key_hash(&footer[..(FOOTER_WORDS - 1) * 8]) {
            return Err(corrupt("a malformed footer"));
        }
        if index_offset.checked_add(index_length) != Some(bloom_offset)
            || bloom_offset.checked_add(bloom_words.saturating_mul(8)) != Some(wipes_offset)
            || wipes_offset.checked_add(wipe_count.saturating_mul(20)) != Some(footer_offset)
            || bloom_words == 0
        {
            return Err(corrupt("sections that do not tile the file"));
        }
        let read = |offset: u64, length: u64| -> Result<Vec<u8>, ReplayError> {
            let mut buffer =
                vec![0; usize::try_from(length).map_err(|_| corrupt("a huge section"))?];
            file.read_exact_at(&mut buffer, offset)?;
            Ok(buffer)
        };
        let index = read(index_offset, index_length)?;
        let mut position = 0;
        let mut offset = 0;
        let mut refs = BlockIndex::default();
        for _ in 0..blocks {
            let length =
                get_varint(&index, &mut position).ok_or_else(|| corrupt("a malformed index"))?;
            let key = index
                .get(position..position + usize::try_from(length).unwrap_or(usize::MAX))
                .ok_or_else(|| corrupt("a malformed index"))?;
            position += key.len();
            let stored =
                get_varint(&index, &mut position).ok_or_else(|| corrupt("a malformed index"))?;
            let block_entries =
                get_varint(&index, &mut position).ok_or_else(|| corrupt("a malformed index"))?;
            refs.keys.extend_from_slice(key);
            refs.key_ends
                .push(u32::try_from(refs.keys.len()).map_err(|_| corrupt("a huge index"))?);
            refs.offsets.push(offset);
            refs.lengths
                .push(u32::try_from(stored).map_err(|_| corrupt("a huge block"))?);
            refs.entries
                .push(u32::try_from(block_entries).map_err(|_| corrupt("a huge block"))?);
            offset += stored;
        }
        if position != index.len() || offset != index_offset {
            return Err(corrupt("an index that does not match its blocks"));
        }
        let bloom = Bloom {
            words: if bloom {
                le_words(&read(bloom_offset, bloom_words * 8)?)
            } else {
                vec![u64::MAX]
            },
        };
        let wipes = read(wipes_offset, wipe_count * 20)?
            .as_chunks::<20>()
            .0
            .to_vec();
        Ok(Self {
            id,
            path,
            file,
            blocks: refs,
            bloom,
            wipes,
            entries,
            bytes,
        })
    }

    /// The first block that may hold `key` or a later one.
    fn first_block(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.blocks.len());
        while low < high {
            let middle = usize::midpoint(low, high);
            if self.blocks.key(middle) < key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    fn read_block(&self, index: usize) -> Result<Vec<u8>, ReplayError> {
        let corrupt = || {
            ReplayError::Corrupt(format!(
                "run {}: block {index} does not match its checksum",
                self.path.display()
            ))
        };
        let mut stored = vec![0; self.blocks.lengths[index] as usize];
        self.file
            .read_exact_at(&mut stored, self.blocks.offsets[index])?;
        let (payload, checksum) = stored.split_at(stored.len().checked_sub(4).ok_or_else(corrupt)?);
        if key_hash(payload).to_le_bytes()[..4] != *checksum {
            return Err(corrupt());
        }
        match payload.split_first() {
            Some((0, raw)) => Ok(raw.to_vec()),
            Some((1, compressed)) => {
                if snap::raw::decompress_len(compressed).map_err(|_| corrupt())? > MAX_BLOCK_BYTES {
                    return Err(corrupt());
                }
                snap::raw::Decoder::new()
                    .decompress_vec(compressed)
                    .map_err(|_| corrupt())
            }
            _ => Err(corrupt()),
        }
    }

    pub(super) fn get(&self, key: &[u8], hash: u64) -> Result<Lookup, ReplayError> {
        if !self.bloom.may_contain(hash) {
            return Ok(Lookup::Absent);
        }
        let index = self.first_block(key);
        if index == self.blocks.len() {
            return Ok(Lookup::Absent);
        }
        let block = self.read_block(index)?;
        let view = BlockView::parse(&block)?;
        let mut current = Vec::with_capacity(53);
        let (mut low, mut high) = (0, view.restarts());
        while high - low > 1 {
            let middle = usize::midpoint(low, high);
            let mut position = view.restart(middle);
            current.clear();
            decode_entry(&block, &mut position, &mut current)?;
            if current.as_slice() <= key {
                low = middle;
            } else {
                high = middle;
            }
        }
        let mut position = view.restart(low);
        let end = if low + 1 < view.restarts() {
            view.restart(low + 1)
        } else {
            view.entries_end
        };
        current.clear();
        while position < end {
            let value = decode_entry(&block, &mut position, &mut current)?;
            match current.as_slice().cmp(key) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => {
                    return Ok(value.map_or(Lookup::Deleted, |range| {
                        Lookup::Value(block[range].to_vec())
                    }));
                }
                std::cmp::Ordering::Greater => break,
            }
        }
        Ok(Lookup::Absent)
    }

    pub(super) fn wipes(&self, address: &[u8; 20]) -> bool {
        self.wipes.binary_search(address).is_ok()
    }

    /// Entries of the blocks that hold `ranges`, at least as many as the
    /// ranges hold.
    fn entries_in(&self, ranges: &[KeyRange]) -> u64 {
        ranges
            .iter()
            .map(|(low, high)| {
                let start = self.first_block(low);
                let end = high.as_ref().map_or(self.blocks.len(), |high| {
                    (self.first_block(high) + 1).min(self.blocks.len())
                });
                self.blocks.entries[start..end.max(start)]
                    .iter()
                    .map(|entries| u64::from(*entries))
                    .sum::<u64>()
            })
            .sum()
    }
}

/// A decoded block: its entries, then the offsets of the entries that hold
/// their full key as little-endian `u32`s, then their count.
struct BlockView<'a> {
    offsets: &'a [u8],
    entries_end: usize,
}

impl<'a> BlockView<'a> {
    fn parse(block: &'a [u8]) -> Result<Self, ReplayError> {
        let corrupt =
            || ReplayError::Corrupt("a run block's restart index is malformed".to_owned());
        let count_at = block.len().checked_sub(4).ok_or_else(corrupt)?;
        let count = u32::from_le_bytes(block[count_at..].try_into().map_err(|_| corrupt())?);
        let entries_end = usize::try_from(count)
            .ok()
            .and_then(|count| count.checked_mul(4))
            .and_then(|bytes| count_at.checked_sub(bytes))
            .ok_or_else(corrupt)?;
        let view = Self {
            offsets: &block[entries_end..count_at],
            entries_end,
        };
        if view.restarts() == 0
            || view.restart(0) != 0
            || (1..view.restarts()).any(|index| view.restart(index - 1) >= view.restart(index))
            || view.restart(view.restarts() - 1) >= entries_end
        {
            return Err(corrupt());
        }
        Ok(view)
    }

    fn restarts(&self) -> usize {
        self.offsets.len() / 4
    }

    fn restart(&self, index: usize) -> usize {
        let bytes: [u8; 4] = self.offsets[index * 4..index * 4 + 4]
            .try_into()
            .unwrap_or_default();
        u32::from_le_bytes(bytes) as usize
    }
}

/// The entries of one run from `low` until `high`, in key order.
pub(super) struct RangeCursor {
    run: Arc<Run>,
    low: Vec<u8>,
    high: Option<Vec<u8>>,
    next_block: usize,
    block: Vec<u8>,
    position: usize,
    /// Where the block's entries end and its restart offsets begin.
    end: usize,
    key: Vec<u8>,
    done: bool,
}

impl RangeCursor {
    pub(super) fn new(run: Arc<Run>, low: Vec<u8>, high: Option<Vec<u8>>) -> Self {
        let next_block = run.first_block(&low);
        Self {
            run,
            low,
            high,
            next_block,
            block: Vec::new(),
            position: 0,
            end: 0,
            key: Vec::new(),
            done: false,
        }
    }

    pub(super) fn next(&mut self) -> Result<Option<Entry>, ReplayError> {
        while !self.done {
            if self.position >= self.end {
                if self.next_block >= self.run.blocks.len() {
                    self.done = true;
                    break;
                }
                self.block = self.run.read_block(self.next_block)?;
                self.end = BlockView::parse(&self.block)?.entries_end;
                self.next_block += 1;
                self.position = 0;
                self.key.clear();
                continue;
            }
            let value = decode_entry(&self.block, &mut self.position, &mut self.key)?;
            if self.key < self.low {
                continue;
            }
            if self.high.as_ref().is_some_and(|high| self.key >= *high) {
                self.done = true;
                break;
            }
            return Ok(Some((
                self.key.clone(),
                value.map(|range| self.block[range].to_vec()),
            )));
        }
        Ok(None)
    }
}

/// The entries of one run within several key ranges, in key order.
struct Cursor {
    ranges: VecDeque<RangeCursor>,
}

impl Cursor {
    fn new(run: &Arc<Run>, ranges: &[KeyRange]) -> Self {
        Self {
            ranges: ranges
                .iter()
                .map(|(low, high)| RangeCursor::new(run.clone(), low.clone(), high.clone()))
                .collect(),
        }
    }

    fn next(&mut self) -> Result<Option<Entry>, ReplayError> {
        while let Some(range) = self.ranges.front_mut() {
            if let Some(entry) = range.next()? {
                return Ok(Some(entry));
            }
            self.ranges.pop_front();
        }
        Ok(None)
    }
}

/// The entries of runs within key ranges in key order, each key once: its
/// newest version, from the newest run that holds it, runs newest first.
pub(super) struct Merged {
    cursors: Vec<Cursor>,
    heads: Vec<Option<Entry>>,
    heap: BinaryHeap<Reverse<(Vec<u8>, usize)>>,
}

impl Merged {
    pub(super) fn new(inputs: &[Arc<Run>], ranges: &[KeyRange]) -> Result<Self, ReplayError> {
        let mut merged = Self {
            cursors: inputs.iter().map(|run| Cursor::new(run, ranges)).collect(),
            heads: vec![None; inputs.len()],
            heap: BinaryHeap::new(),
        };
        for rank in 0..inputs.len() {
            merged.refill(rank)?;
        }
        Ok(merged)
    }

    /// The next key's newest entry and the rank of the run it is from.
    pub(super) fn next(&mut self) -> Result<Option<(Entry, usize)>, ReplayError> {
        let Some(Reverse((key, rank))) = self.heap.pop() else {
            return Ok(None);
        };
        let entry = self.heads[rank]
            .take()
            .ok_or_else(|| ReplayError::Corrupt("a merge lost its input".to_owned()))?;
        self.refill(rank)?;
        while self
            .heap
            .peek()
            .is_some_and(|Reverse((other, _))| *other == key)
        {
            if let Some(Reverse((_, older))) = self.heap.pop() {
                self.heads[older] = None;
                self.refill(older)?;
            }
        }
        Ok(Some((entry, rank)))
    }

    fn refill(&mut self, rank: usize) -> Result<(), ReplayError> {
        self.heads[rank] = self.cursors[rank].next()?;
        if let Some((key, _)) = &self.heads[rank] {
            self.heap.push(Reverse((key.clone(), rank)));
        }
        Ok(())
    }
}

/// Merge `inputs`, newest first, within `ranges` into a new run: each key's
/// newest version, without versions a newer input's wipe hides. A `bottom`
/// merge has nothing older to hide, so it drops deletions and wipes.
pub(super) fn merge_runs(
    directory: &Path,
    id: u64,
    inputs: &[Arc<Run>],
    ranges: &[KeyRange],
    bottom: bool,
) -> Result<Option<Arc<Run>>, ReplayError> {
    let expected = inputs.iter().map(|run| run.entries_in(ranges)).sum();
    let mut writer = RunWriter::create(directory, id, expected)?;
    let mut merged = Merged::new(inputs, ranges)?;
    let wiping = inputs.iter().any(|run| !run.wipes.is_empty());
    while let Some(((key, value), rank)) = merged.next()? {
        if wiping && key[0] == STORAGE {
            let address: [u8; 20] = key[1..21]
                .try_into()
                .map_err(|_| ReplayError::Corrupt("a short storage key".to_owned()))?;
            if inputs[..rank].iter().any(|run| run.wipes(&address)) {
                continue;
            }
        }
        match value {
            Some(value) => writer.add(&key, Some(&value))?,
            None if !bottom => writer.add(&key, None)?,
            None => {}
        }
    }
    let wipes = if bottom {
        Vec::new()
    } else {
        inputs
            .iter()
            .flat_map(|run| run.wipes.iter().copied())
            .collect()
    };
    writer.finish(wipes)
}
