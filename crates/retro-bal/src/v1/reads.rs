//! Reads files: what the block access lists of an era hold beyond the
//! changes its era file keeps, so each list can be rebuilt byte for byte
//! and checked against the `block_access_list_hash` its header commits to.
//!
//! A reads file spans its era file's blocks. For each block it holds every
//! account of the block's list (EIP-7928) that has storage reads or no
//! change, in address order, with its `storage_reads` in slot order; a block
//! without a list holds none. Its canonical form, which the content root
//! hashes, is per block a varint count of entries, each a 20-byte address, a
//! varint count of slots and each slot as a word.
//!
//! Chunks `RR` hold consecutive blocks: a chunk ends with the first of its
//! blocks that takes its canonical form to 32 MiB. A chunk is one
//! zstd frame of its distinct addresses (a varint count, then each,
//! ascending), its distinct reads (a varint count, then each as a varint step
//! in the address table from the read before and its slot as a word,
//! ascending), then for each block a varint count of entries, each a varint
//! step in the address table from the entry before, a varint count of slots
//! and a varint step for each among its address's reads. A first step counts
//! from zero, every other step is at least one, except an address step
//! between reads of one address, and every address and read is used. The
//! index `RX` lists each chunk's first block, as an offset in the file
//! (`u32`), and its location.

use std::{path::Path, sync::Arc};

use alloy_primitives::B256;

use super::{
    FileKind, Footer, LOCATION_BYTES, Location, Section, Span, Strict, Written, compress,
    content::reads_root, decompress, put_varint, put_word, read::File, write::FileWriter,
};
use crate::{CorpusError, RangeRead};

pub(crate) const READS_CHUNK: [u8; 2] = *b"RR";
pub(crate) const READS_INDEX: [u8; 2] = *b"RX";
/// Canonical bytes at which a chunk ends, with the block that reaches them:
/// a chunk decodes to about as many, under the largest record a reader
/// takes.
const CHUNK_BYTES: usize = 32 << 20;
/// Largest decoded chunk: one past [`CHUNK_BYTES`] by its last block.
const MAX_CHUNK_BYTES: usize = 64 << 20;
const INDEX_ENTRY_BYTES: usize = 4 + LOCATION_BYTES;

/// One account a block read: its address and the storage slots it read
/// without writing them, ascending.
pub type ReadEntry = ([u8; 20], Vec<[u8; 32]>);

/// A block's entries in canonical form, after `out`.
pub(crate) fn put_canonical(out: &mut Vec<u8>, entries: &[ReadEntry]) {
    put_varint(out, entries.len() as u64);
    for (address, slots) in entries {
        out.extend_from_slice(address);
        put_varint(out, slots.len() as u64);
        for slot in slots {
            put_word(out, slot);
        }
    }
}

/// The next block's entries of `reader`, a canonical stream.
pub(crate) fn take_canonical(reader: &mut Strict<'_>) -> Option<Vec<ReadEntry>> {
    let count = reader.length()?;
    let mut entries = Vec::with_capacity(count.min(reader.remaining() / 21));
    for _ in 0..count {
        let address = reader.array()?;
        let slots = reader.length()?;
        let mut read = Vec::with_capacity(slots.min(reader.remaining()));
        for _ in 0..slots {
            read.push(padded(reader.word(32)?));
        }
        entries.push((address, read));
    }
    Some(entries)
}

fn padded(word: &[u8]) -> [u8; 32] {
    let mut slot = [0; 32];
    slot[32 - word.len()..].copy_from_slice(word);
    slot
}

/// Whether `entries` are in canonical order: addresses ascending, each
/// address's slots ascending.
fn ordered(entries: &[ReadEntry]) -> bool {
    entries.windows(2).all(|pair| pair[0].0 < pair[1].0)
        && entries
            .iter()
            .all(|(_, slots)| slots.windows(2).all(|pair| pair[0] < pair[1]))
}

/// Writes a reads file a block after another.
pub(crate) struct ReadsWriter {
    file: FileWriter,
    span: Span,
    level: i32,
    blocks: u64,
    /// The open chunk's first block offset, its blocks and their canonical
    /// bytes.
    chunk: (u64, Vec<Vec<ReadEntry>>, usize),
    canonical: blake3::Hasher,
    scratch: Vec<u8>,
    index: Vec<u8>,
    decoded: u64,
    slots: u64,
}

impl ReadsWriter {
    pub(crate) fn create(path: &Path, span: Span, level: i32) -> std::io::Result<Self> {
        Ok(Self {
            file: FileWriter::create(path)?,
            span,
            level,
            blocks: 0,
            chunk: (0, Vec::new(), 0),
            canonical: blake3::Hasher::new(),
            scratch: Vec::new(),
            index: Vec::new(),
            decoded: 0,
            slots: 0,
        })
    }

    /// Add the next block's entries, in canonical order.
    pub(crate) fn push(&mut self, entries: Vec<ReadEntry>) -> std::io::Result<()> {
        if !ordered(&entries) {
            return Err(std::io::Error::other(
                "a block's reads must come in address and slot order",
            ));
        }
        if self.blocks == self.span.blocks {
            return Err(std::io::Error::other("reads past the file's blocks"));
        }
        self.scratch.clear();
        put_canonical(&mut self.scratch, &entries);
        self.canonical.update(&self.scratch);
        self.slots += entries
            .iter()
            .map(|(_, slots)| slots.len() as u64)
            .sum::<u64>();
        self.chunk.1.push(entries);
        self.chunk.2 += self.scratch.len();
        self.blocks += 1;
        if self.chunk.2 >= CHUNK_BYTES {
            self.close()?;
        }
        Ok(())
    }

    fn close(&mut self) -> std::io::Result<()> {
        if self.chunk.1.is_empty() {
            return Ok(());
        }
        let payload = encode_chunk(&self.chunk.1);
        self.decoded += payload.len() as u64;
        let at = self
            .file
            .put(READS_CHUNK, &compress(&payload, self.level)?)?;
        let first = u32::try_from(self.chunk.0).map_err(std::io::Error::other)?;
        self.index.extend_from_slice(&first.to_le_bytes());
        at.encode(&mut self.index);
        self.chunk = (self.blocks, Vec::new(), 0);
        Ok(())
    }

    /// Write the index and the footer once every block of the span is in.
    pub(crate) fn finish(mut self) -> std::io::Result<Written> {
        if self.blocks == 0 || self.blocks != self.span.blocks {
            return Err(std::io::Error::other("reads short of the file's blocks"));
        }
        self.close()?;
        let index = self.file.put(READS_INDEX, &self.index)?;
        let root = reads_root(
            self.span.chain_id,
            self.span.first_block,
            self.span.blocks,
            &self.canonical,
        );
        let footer = Footer {
            kind: FileKind::Reads,
            chain_id: self.span.chain_id,
            first_block: self.span.first_block,
            blocks: self.span.blocks,
            first_parent: self.span.first_parent,
            last_hash: self.span.last_hash,
            keys: self.slots,
            decoded_bytes: self.decoded,
            content_root: root,
            changes_root: root,
            sections: vec![Section {
                kind: READS_INDEX,
                required: true,
                at: index,
            }],
        };
        self.file.finish(&footer)
    }
}

/// `blocks` as one chunk's payload.
fn encode_chunk(blocks: &[Vec<ReadEntry>]) -> Vec<u8> {
    let mut addresses: Vec<[u8; 20]> = blocks
        .iter()
        .flatten()
        .map(|(address, _)| *address)
        .collect();
    addresses.sort_unstable();
    addresses.dedup();
    let at = |address: &[u8; 20]| addresses.binary_search(address).unwrap_or_default();
    let mut reads: Vec<(usize, [u8; 32])> = blocks
        .iter()
        .flatten()
        .flat_map(|(address, slots)| slots.iter().map(move |slot| (at(address), *slot)))
        .collect();
    reads.sort_unstable();
    reads.dedup();
    let mut out = Vec::new();
    put_varint(&mut out, addresses.len() as u64);
    for address in &addresses {
        out.extend_from_slice(address);
    }
    put_varint(&mut out, reads.len() as u64);
    let mut previous = 0;
    for (address, slot) in &reads {
        put_varint(&mut out, (address - previous) as u64);
        put_word(&mut out, slot);
        previous = *address;
    }
    for entries in blocks {
        put_varint(&mut out, entries.len() as u64);
        let mut previous = 0;
        for (address, slots) in entries {
            let address = at(address);
            put_varint(&mut out, (address - previous) as u64);
            previous = address;
            put_varint(&mut out, slots.len() as u64);
            let first = reads.partition_point(|read| read.0 < address);
            let mut before = first;
            for slot in slots {
                let read = reads.binary_search(&(address, *slot)).unwrap_or_default();
                put_varint(&mut out, (read - before) as u64);
                before = read;
            }
        }
    }
    out
}

/// The `blocks` blocks of a chunk's payload, or why it is malformed.
fn decode_chunk(payload: &[u8], blocks: u64) -> Result<Vec<Vec<ReadEntry>>, &'static str> {
    let malformed = "is malformed";
    let mut reader = Strict::new(payload);
    let count = reader.length().ok_or(malformed)?;
    let mut addresses: Vec<[u8; 20]> = Vec::with_capacity(count.min(reader.remaining() / 20));
    for _ in 0..count {
        let address: [u8; 20] = reader.array().ok_or(malformed)?;
        if addresses.last().is_some_and(|last| *last >= address) {
            return Err("lists its addresses out of order");
        }
        addresses.push(address);
    }
    let count = reader.length().ok_or(malformed)?;
    let mut reads: Vec<(usize, [u8; 32])> = Vec::with_capacity(count.min(reader.remaining() / 2));
    for _ in 0..count {
        let step = reader.length().ok_or(malformed)?;
        let previous = reads.last().map_or(0, |read| read.0);
        let address = previous.checked_add(step).ok_or(malformed)?;
        let slot = padded(reader.word(32).ok_or(malformed)?);
        if address >= addresses.len() || reads.last().is_some_and(|last| *last >= (address, slot)) {
            return Err("lists its reads out of order");
        }
        reads.push((address, slot));
    }
    // The first read of each address, and of none past the last.
    let mut starts = vec![0; addresses.len() + 1];
    for (address, start) in starts.iter_mut().enumerate() {
        *start = reads.partition_point(|read| read.0 < address);
    }
    let mut used = (vec![false; addresses.len()], vec![false; reads.len()]);
    // A block takes a byte of the chunk at least.
    let mut decoded = Vec::with_capacity(
        usize::try_from(blocks).map_or(0, |blocks| blocks.min(reader.remaining())),
    );
    for _ in 0..blocks {
        let count = reader.length().ok_or(malformed)?;
        let mut entries = Vec::with_capacity(count.min(reader.remaining() / 2));
        let mut previous: Option<usize> = None;
        for _ in 0..count {
            let step = reader.length().ok_or(malformed)?;
            let address = match previous {
                None => step,
                Some(_) if step == 0 => return Err("lists an address twice in a block"),
                Some(previous) => previous.checked_add(step).ok_or(malformed)?,
            };
            if address >= addresses.len() {
                return Err("names an address past its table");
            }
            previous = Some(address);
            used.0[address] = true;
            let (start, end) = (starts[address], starts[address + 1]);
            let slots = reader.length().ok_or(malformed)?;
            if slots > end - start {
                return Err("names more reads of an address than its table holds");
            }
            let mut read = Vec::with_capacity(slots);
            let mut at: Option<usize> = None;
            for _ in 0..slots {
                let step = reader.length().ok_or(malformed)?;
                let position = match at {
                    None => start.checked_add(step),
                    Some(_) if step == 0 => return Err("lists a read twice in a block"),
                    Some(at) => at.checked_add(step),
                }
                .filter(|position| *position < end)
                .ok_or("names a read past its address's")?;
                at = Some(position);
                used.1[position] = true;
                read.push(reads[position].1);
            }
            entries.push((addresses[address], read));
        }
        decoded.push(entries);
    }
    if !reader.done() {
        return Err("holds bytes past its blocks");
    }
    if used.0.contains(&false) || used.1.contains(&false) {
        return Err("lists an address or read no block names");
    }
    Ok(decoded)
}

/// An opened reads file.
#[derive(Debug)]
pub struct ReadsFile {
    file: File,
}

impl ReadsFile {
    /// Open `path`, the reads file whose footer hashes to `root`.
    ///
    /// # Errors
    ///
    /// Returns an error for a file that is no reads file or whose footer
    /// does not hash to `root`.
    pub fn open(path: &Path, root: &B256) -> Result<Self, CorpusError> {
        let file = std::fs::File::open(path).map_err(|source| CorpusError::Io {
            path: path.to_owned(),
            source,
        })?;
        Self::open_range(Arc::new(file), path, root)
    }

    /// Open the reads file `file` reads, named `path` in errors, as
    /// [`Self::open`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_range(
        file: Arc<dyn RangeRead>,
        path: &Path,
        root: &B256,
    ) -> Result<Self, CorpusError> {
        let file = File::open(file, path, &root.0)?;
        if file.kind() != FileKind::Reads {
            return Err(file.invalid(&format!("it is {}, not a reads file", file.kind().named())));
        }
        Ok(Self { file })
    }

    #[must_use]
    pub fn first_block(&self) -> u64 {
        self.file.footer().first_block
    }

    #[must_use]
    pub fn blocks(&self) -> u64 {
        self.file.footer().blocks
    }

    pub(crate) fn footer(&self) -> &Footer {
        self.file.footer()
    }

    pub(crate) fn invalid(&self, reason: &str) -> CorpusError {
        self.file.invalid(reason)
    }

    /// Hand `each` every block's number and entries, in block order, each
    /// chunk checked as it is read. A file whose blocks do not hash to its
    /// content root fails once all are read: `each` has had them by then.
    ///
    /// # Errors
    ///
    /// Returns an error for a record that cannot be read or is malformed,
    /// chunks not in their canonical places or content other than the
    /// content root names, and the first error of `each`.
    pub fn for_each_block(
        &self,
        mut each: impl FnMut(u64, Vec<ReadEntry>) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        let footer = self.file.footer();
        let index = self.file.section_payload(READS_INDEX)?;
        if index.is_empty() || index.len() % INDEX_ENTRY_BYTES != 0 {
            return Err(self.invalid("its reads index is malformed"));
        }
        let chunks: Vec<(u64, Location)> = index
            .chunks(INDEX_ENTRY_BYTES)
            .map(|entry| {
                let mut reader = Strict::new(entry);
                let first = reader.u32().map(u64::from);
                first.zip(Location::decode(&mut reader))
            })
            .collect::<Option<_>>()
            .ok_or_else(|| self.invalid("its reads index is malformed"))?;
        let mut canonical = blake3::Hasher::new();
        let mut scratch = Vec::new();
        for (n, (first, at)) in chunks.iter().enumerate() {
            let end = chunks.get(n + 1).map_or(footer.blocks, |next| next.0);
            if (n == 0 && *first != 0) || *first >= end {
                return Err(self.invalid("its reads chunks do not follow one another"));
            }
            let frame = self.file.record(*at, READS_CHUNK)?;
            let payload = decompress(&frame, MAX_CHUNK_BYTES)
                .map_err(|reason| self.invalid(&format!("a reads chunk {reason}")))?;
            let blocks = decode_chunk(&payload, end - first)
                .map_err(|reason| self.invalid(&format!("a reads chunk {reason}")))?;
            let mut bytes = 0;
            for (offset, entries) in (*first..).zip(blocks) {
                // A chunk ends with the block that takes it to its bytes.
                if bytes >= CHUNK_BYTES {
                    return Err(self.invalid("a reads chunk goes on past its bytes"));
                }
                scratch.clear();
                put_canonical(&mut scratch, &entries);
                canonical.update(&scratch);
                bytes += scratch.len();
                each(footer.first_block + offset, entries)?;
            }
            if n + 1 < chunks.len() && bytes < CHUNK_BYTES {
                return Err(self.invalid("a reads chunk ends short of its bytes"));
            }
        }
        if reads_root(
            footer.chain_id,
            footer.first_block,
            footer.blocks,
            &canonical,
        ) != footer.content_root
            || footer.changes_root != footer.content_root
        {
            return Err(self.invalid("its reads do not hash to its content root"));
        }
        Ok(())
    }
}

/// The reads file of the era `runs` make, written at `path` from `reads`,
/// one reads file or none for each run: `None` when no run has one. A run
/// without reads before one with them holds blocks without lists.
pub(crate) fn merge_reads(
    runs: &[super::EraFile],
    reads: &[Option<ReadsFile>],
    path: &Path,
    level: i32,
) -> Result<Option<Written>, CorpusError> {
    if reads.len() != runs.len() {
        return Err(CorpusError::Manifest(
            "runs to merge take one reads file or none each".to_owned(),
        ));
    }
    let (Some(first), Some(last)) = (runs.first(), runs.last()) else {
        return Ok(None);
    };
    if reads.iter().all(Option::is_none) {
        return Ok(None);
    }
    let io = |source| CorpusError::Io {
        path: path.to_owned(),
        source,
    };
    let span = Span {
        chain_id: first.chain_id(),
        first_block: first.first_block(),
        blocks: last.last_block() + 1 - first.first_block(),
        first_parent: first.first_parent().0,
        last_hash: last.file().footer().last_hash,
    };
    let mut writer = ReadsWriter::create(path, span, level).map_err(io)?;
    let mut whole = false;
    for (run, reads) in runs.iter().zip(reads) {
        match reads {
            Some(reads) => {
                run.check_reads(reads)?;
                whole = true;
                reads.for_each_block(|_, entries| writer.push(entries).map_err(io))?;
            }
            None if whole => {
                return Err(run.file().invalid("it has no reads after a run with them"));
            }
            None => {
                for _ in run.first_block()..=run.last_block() {
                    writer.push(Vec::new()).map_err(io)?;
                }
            }
        }
    }
    writer.finish().map(Some).map_err(io)
}

/// Read the canonical stream `canonical` as blocks and hand each to
/// `writer`.
pub(crate) fn push_canonical(
    writer: &mut ReadsWriter,
    canonical: &[u8],
    blocks: u64,
) -> std::io::Result<()> {
    let mut reader = Strict::new(canonical);
    for _ in 0..blocks {
        let entries = take_canonical(&mut reader)
            .ok_or_else(|| std::io::Error::other("reads kept for a block are malformed"))?;
        writer.push(entries)?;
    }
    if reader.done() {
        Ok(())
    } else {
        Err(std::io::Error::other("reads kept past the blocks"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(blocks: u64) -> Span {
        Span {
            chain_id: 11_155_111,
            first_block: 8_192,
            blocks,
            first_parent: [1; 32],
            last_hash: [2; 32],
        }
    }

    fn slot(byte: u8) -> [u8; 32] {
        let mut slot = [0; 32];
        slot[31] = byte;
        slot
    }

    fn blocks() -> Vec<Vec<ReadEntry>> {
        vec![
            vec![([3; 20], vec![slot(0), slot(7)]), ([9; 20], Vec::new())],
            Vec::new(),
            vec![([3; 20], vec![slot(7)]), ([4; 20], vec![[0xff; 32]])],
        ]
    }

    fn write(dir: &Path, blocks: &[Vec<ReadEntry>]) -> (std::path::PathBuf, Written) {
        let path = dir.join("reads");
        let mut writer = ReadsWriter::create(&path, span(blocks.len() as u64), 3).expect("create");
        for entries in blocks {
            writer.push(entries.clone()).expect("push");
        }
        (path, writer.finish().expect("finish"))
    }

    fn read(path: &Path, written: &Written) -> Result<Vec<(u64, Vec<ReadEntry>)>, CorpusError> {
        let file = ReadsFile::open(path, &B256::from(written.root))?;
        let mut read = Vec::new();
        file.for_each_block(|number, entries| {
            read.push((number, entries));
            Ok(())
        })?;
        Ok(read)
    }

    #[test]
    fn a_reads_file_gives_back_each_block_s_reads() {
        let dir = tempfile::tempdir().expect("dir");
        let (path, written) = write(dir.path(), &blocks());
        let read = read(&path, &written).expect("read");
        assert_eq!(read, (8_192..).zip(blocks()).collect::<Vec<_>>());
        assert_eq!(written.keys, 4);
    }

    #[test]
    fn the_content_root_is_the_canonical_stream_s() {
        let dir = tempfile::tempdir().expect("dir");
        let (_, written) = write(dir.path(), &blocks());
        let mut canonical = blake3::Hasher::new();
        for entries in blocks() {
            let mut bytes = Vec::new();
            put_canonical(&mut bytes, &entries);
            canonical.update(&bytes);
        }
        assert_eq!(
            written.content_root,
            reads_root(11_155_111, 8_192, 3, &canonical)
        );
    }

    #[test]
    fn reads_out_of_order_are_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let mut writer =
            ReadsWriter::create(&dir.path().join("reads"), span(1), 3).expect("create");
        assert!(
            writer
                .push(vec![([9; 20], Vec::new()), ([3; 20], Vec::new())])
                .is_err()
        );
        assert!(
            writer
                .push(vec![([3; 20], vec![slot(7), slot(0)])])
                .is_err()
        );
    }

    #[test]
    fn a_chunk_ends_where_its_bytes_reach_the_bound() {
        // Each block's canonical form: a count, then 3,000 entries of a
        // 20-byte address, a count and one 32-byte word.
        let wide = |block: u32| -> Vec<ReadEntry> {
            (0..3_000_u32)
                .map(|n| {
                    let mut address = [0; 20];
                    address[..4].copy_from_slice(&n.to_be_bytes());
                    let mut slot = [0xaa; 32];
                    slot[28..].copy_from_slice(&block.to_be_bytes());
                    (address, vec![slot])
                })
                .collect()
        };
        let per_block = {
            let mut bytes = Vec::new();
            put_canonical(&mut bytes, &wide(0));
            bytes.len()
        };
        let blocks: Vec<Vec<ReadEntry>> = (0..u32::try_from(CHUNK_BYTES / per_block + 3)
            .expect("blocks"))
            .map(wide)
            .collect();
        let dir = tempfile::tempdir().expect("dir");
        let (path, written) = write(dir.path(), &blocks);
        let file = ReadsFile::open(&path, &B256::from(written.root)).expect("open");
        let index = file.file.section_payload(READS_INDEX).expect("index");
        let second = u32::from_le_bytes(index[INDEX_ENTRY_BYTES..][..4].try_into().expect("u32"));
        assert_eq!(index.len(), 2 * INDEX_ENTRY_BYTES);
        assert_eq!(second as usize, CHUNK_BYTES.div_ceil(per_block));
        assert_eq!(read(&path, &written).expect("read").len(), blocks.len());
    }

    #[test]
    fn a_chunk_naming_an_unused_read_is_refused() {
        let mut payload = Vec::new();
        put_varint(&mut payload, 1);
        payload.extend_from_slice(&[3; 20]);
        put_varint(&mut payload, 2);
        for byte in [1, 2] {
            put_varint(&mut payload, 0);
            put_word(&mut payload, &slot(byte));
        }
        put_varint(&mut payload, 1);
        put_varint(&mut payload, 0);
        put_varint(&mut payload, 1);
        put_varint(&mut payload, 0);
        assert_eq!(
            decode_chunk(&payload, 1),
            Err("lists an address or read no block names")
        );
        payload.truncate(payload.len() - 3);
        put_varint(&mut payload, 0);
        put_varint(&mut payload, 2);
        put_varint(&mut payload, 0);
        put_varint(&mut payload, 1);
        assert_eq!(
            decode_chunk(&payload, 1),
            Ok(vec![vec![([3; 20], vec![slot(1), slot(2)])]])
        );
    }

    /// A chunk said to hold more blocks than its bytes could is refused
    /// before anything is set aside for them.
    #[test]
    fn a_chunk_of_more_blocks_than_its_bytes_is_refused() {
        assert_eq!(decode_chunk(&[0, 0], u64::MAX), Err("is malformed"));
    }

    #[test]
    fn a_file_of_another_kind_is_no_reads_file() {
        let dir = tempfile::tempdir().expect("dir");
        let (path, written) = write(dir.path(), &blocks());
        let error = crate::EraFile::open(&path, &B256::from(written.root)).expect_err("refused");
        assert!(error.to_string().contains("reads file"), "{error}");
    }
}
