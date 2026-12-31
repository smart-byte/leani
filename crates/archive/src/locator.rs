//! Where a transaction or block hash lies: a table of every hash's block and
//! position, split into 256 bucket files by the hash's first byte, each
//! sorted by the next eight bytes.
//!
//! An entry is 16 bytes: those eight hash bytes, the block number (`u32`),
//! the transaction's position (`u16`) and the kind (`u16`: 0 a transaction,
//! 1 a block), little-endian. Eight bytes of a hash may match another's, so a
//! lookup returns every candidate, which the caller checks against the block.
//!
//! The table is split by era into at most four segments, each with its own
//! buckets: the whole years before the head's year, the whole periods of the
//! head's year before the head's period, the eras of the head's period
//! before the head, and the head era. The hashes of an era spread over every
//! bucket, so adding blocks to the head era rewrites the buckets of the last
//! segment only; the others are written again once an era, a period and a
//! year.
//!
//! A published locator names each bucket by its segment and digest, and a
//! node reads it by range. Hash bytes spread evenly, so a lookup estimates
//! where its key lies from the key's value and reads the entries around that
//! place at once: most lookups take one read per segment.
//!
//! A node checks each range it reads. A bucket is hashed by chunks of
//! [`CHUNK_ENTRIES`] entries, the chunk hashes by groups of
//! [`GROUP_CHUNKS`], and the digest of a bucket's group hashes is its root,
//! which the locator's manifest lists. A segment's hashes are one file: each
//! bucket's group hashes, then each bucket's chunk hashes, in the order of
//! the buckets.

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{self, File},
    io::{BufReader, BufWriter, Read as _, Seek as _, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

use rayon::prelude::*;

use alloy_primitives::B256;
use leani_retro_bal::{BLOCKS_PER_ERA, PERIOD_ERAS, RangeRead};
use serde::{Deserialize, Serialize};

use crate::{ArchiveError, ReleasePart, Stop};

const ENTRY_BYTES: usize = 16;
/// The directory an addition's runs wait in, inside the locator's, and the
/// file an addition holds locked while it writes.
const RUNS: &str = ".runs";
const ADDING: &str = ".adding";
/// The file in the runs directory that says every run is written, how many
/// and the eras they hold: a finish stopped after it is finished by the next
/// addition.
const SEALED: &str = "sealed";
/// What a segment's directory is named while it is written.
const PARTIAL: &str = "partial";
/// Run and segment files a finish keeps open at once over the buckets it
/// merges side by side: a bucket with more inputs is merged in passes.
const FILES_AT_ONCE: usize = 512;
const BUCKETS: usize = 256;
const TRANSACTION: u16 = 0;
const BLOCK: u16 = 1;
/// The eras of a year, by which with [`PERIOD_ERAS`] the table is split
/// into segments: ten periods of the eras an archive compacts.
const YEAR_ERAS: u64 = 10 * PERIOD_ERAS;
/// Entries a read takes past a lookup's estimate, on either side, at least:
/// with the estimate's spread, about two times the square root of the
/// entries it estimates within, besides.
const WINDOW_ENTRIES: u64 = 512;
/// Entries a read takes at most.
const MAX_WINDOW_ENTRIES: u64 = 1 << 16;
/// Entries a published bucket is hashed by, 64 KiB: a lookup reads whole
/// chunks, which a node checks against the bucket's chunk hashes.
const CHUNK_BYTES: usize = 4096 * ENTRY_BYTES;
const CHUNK_ENTRIES: u64 = (CHUNK_BYTES / ENTRY_BYTES) as u64;
/// Entries a page of the disk holds, 4 KiB: what a lookup reads at a time of
/// a bucket on this machine, where a second read costs less than a long one.
const PAGE_ENTRIES: u64 = 4096 / ENTRY_BYTES as u64;
/// Chunk hashes a group hash covers: a read of a large bucket checks the
/// chunk hashes of the groups it reaches, not the bucket's all.
const GROUP_CHUNKS: usize = 64;
const HASH_BYTES: usize = 32;
/// The bytes of a bucket at most, which bound what a node holds of its
/// group hashes: 8 MiB.
const MAX_BUCKET_BYTES: u64 = 1 << 40;
/// Entries of one key a lookup returns at most. Nine bytes of two hashes
/// hardly ever match, so a bucket with more was written by no addition.
const MAX_CANDIDATES: usize = 64;
/// Segments a locator names at most: the ones [`tiers`] gives for any head.
const MAX_SEGMENTS: usize = 4;
/// The file in a segment's directory that holds its buckets' hashes.
const HASHES: &str = "hashes.loc";

/// The format of a published locator's manifest.
pub const LOCATOR_FORMAT: &str = "leani.archive.locator.v1";

/// A published locator: its segments in the order of their eras.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocatorManifest {
    pub format: String,
    pub segments: Vec<LocatorSegment>,
}

/// A segment of a published locator: the eras whose hashes it holds and its
/// buckets in the order of their hashes' first byte, each named by the
/// segment and its digest, so a cache may keep a name's bytes for good.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocatorSegment {
    pub first_era: u64,
    pub last_era: u64,
    pub buckets: Vec<ReleasePart>,
    /// Each bucket's root, the digest of its group hashes, in the order of
    /// the buckets: what a node checks a range read of the bucket against.
    pub roots: Vec<B256>,
    /// The segment's hashes, named by the segment and their digest.
    pub hashes: ReleasePart,
}

impl LocatorManifest {
    /// The manifest in `bytes`.
    ///
    /// # Errors
    ///
    /// Returns why the bytes are no locator manifest: another format, more
    /// than [`MAX_SEGMENTS`] segments, segments out of order or sharing an
    /// era, a segment with other than
    /// 256 buckets or roots, a bucket named otherwise, cut within an entry
    /// or past [`MAX_BUCKET_BYTES`], or hashes named otherwise or not as
    /// long as the buckets' hashes.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let manifest: Self = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if manifest.format != LOCATOR_FORMAT {
            return Err(format!(
                "format {} is not {LOCATOR_FORMAT}",
                manifest.format
            ));
        }
        if manifest.segments.len() > MAX_SEGMENTS {
            return Err(format!(
                "the locator names {} segments, past the {MAX_SEGMENTS} a locator holds",
                manifest.segments.len()
            ));
        }
        let mut next = 0;
        for segment in &manifest.segments {
            let name = segment_name(segment.first_era, segment.last_era);
            let after = segment.last_era.checked_add(1);
            if segment.first_era < next || segment.last_era < segment.first_era || after.is_none() {
                return Err(format!("segment {name} is out of order"));
            }
            next = after.unwrap_or(u64::MAX);
            if segment.buckets.len() != BUCKETS {
                return Err(format!(
                    "segment {name} has {} buckets, not {BUCKETS}",
                    segment.buckets.len()
                ));
            }
            for (bucket, part) in segment.buckets.iter().enumerate() {
                if part.name != published_name(&name, bucket, &part.digest)
                    || part.bytes % ENTRY_BYTES as u64 != 0
                    || part.bytes > MAX_BUCKET_BYTES
                {
                    return Err(format!(
                        "bucket {bucket:02x} of segment {name} is not named by its digest, cut \
                         within an entry or too large"
                    ));
                }
            }
            let hashes: u64 = segment
                .buckets
                .iter()
                .map(|part| {
                    let (chunks, groups) = hashed(part.bytes);
                    chunks + groups
                })
                .sum();
            if segment.roots.len() != BUCKETS
                || segment.hashes.name != hashes_name(&name, &segment.hashes.digest)
                || segment.hashes.bytes != hashes * HASH_BYTES as u64
            {
                return Err(format!(
                    "the hashes of segment {name} are not a root for each bucket, named by \
                     their digest and as long as its buckets' hashes"
                ));
            }
        }
        Ok(manifest)
    }
}

/// The name a published bucket takes, relative to the locator: its
/// segment's eras, the first byte of its hashes and its digest.
fn published_name(segment: &str, bucket: usize, digest: &B256) -> String {
    format!(
        "{segment}/{bucket:02x}-{}.loc",
        alloy_primitives::hex::encode(digest)
    )
}

/// The name a segment's published hashes take, relative to the locator.
fn hashes_name(segment: &str, digest: &B256) -> String {
    format!(
        "{segment}/hashes-{}.loc",
        alloy_primitives::hex::encode(digest)
    )
}

/// The chunks a bucket of `bytes` is hashed by, and the groups of their
/// hashes.
fn hashed(bytes: u64) -> (u64, u64) {
    let chunks = bytes.div_ceil(CHUNK_BYTES as u64);
    (chunks, chunks.div_ceil(GROUP_CHUNKS as u64))
}

/// A bucket's group hashes and its chunk hashes: the digest of each chunk
/// of `bytes`, and of the chunk hashes of each group.
fn bucket_hashes(bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let list = |parts: std::slice::Chunks<'_, u8>| -> Vec<u8> {
        parts
            .flat_map(|part| leani_retro_bal::digest(part).0)
            .collect()
    };
    let chunks = list(bytes.chunks(CHUNK_BYTES));
    let groups = list(chunks.chunks(GROUP_CHUNKS * HASH_BYTES));
    (groups, chunks)
}

/// A segment's name: the first and last era whose hashes it may hold.
fn segment_name(first: u64, last: u64) -> String {
    format!("{first:05}-{last:05}")
}

/// The eras a segment's name names.
fn parse_range(name: &str) -> Option<(u64, u64)> {
    let (first, last) = name.split_once('-')?;
    let (first, last) = (first.parse().ok()?, last.parse().ok()?);
    (first <= last).then_some((first, last))
}

/// The directory of the segment of the locator in `directory` that counts
/// for the eras `range` names, as a published bucket's name starts.
#[must_use]
pub(crate) fn segment_directory(directory: &Path, range: &str) -> Option<PathBuf> {
    let (first, last) = parse_range(range)?;
    live(&segments(directory).ok()?)
        .into_iter()
        .find(|segment| (segment.first, segment.last) == (first, last))
        .map(|segment| segment.path)
}

/// A hash's place: the block, and for a transaction its position in it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Located {
    Transaction { block: u64, position: u32 },
    Block { block: u64 },
}

/// A locator's segments.
#[derive(Debug)]
pub struct Locator {
    buckets: Buckets,
}

#[derive(Debug)]
enum Buckets {
    /// The segments of a directory, which additions write.
    Directory(PathBuf),
    /// A published locator's segments, each its buckets by name in the
    /// order of their first byte.
    Published(Vec<Vec<(String, Arc<dyn RangeRead>)>>),
}

/// A segment's directory: the eras it may hold, and which of the segments
/// written for those eras it is.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Segment {
    first: u64,
    last: u64,
    version: u64,
    path: PathBuf,
}

/// The whole segments in `directory`: one still being written is named
/// apart.
fn segments(directory: &Path) -> Result<Vec<Segment>, ArchiveError> {
    let listing = match fs::read_dir(directory) {
        Ok(listing) => listing,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(io(directory, error)),
    };
    let mut found = Vec::new();
    for entry in listing {
        let entry = entry.map_err(|error| io(directory, error))?;
        let name = entry.file_name();
        let Some((range, version)) = name.to_str().and_then(|name| name.split_once('.')) else {
            continue;
        };
        if let (Some((first, last)), Ok(version)) = (parse_range(range), version.parse()) {
            found.push(Segment {
                first,
                last,
                version,
                path: entry.path(),
            });
        }
    }
    Ok(found)
}

/// The segments that count, in the order of their eras: the last written
/// for its eras, unless another one's eras hold them, which was written from
/// it.
fn live(segments: &[Segment]) -> Vec<Segment> {
    let mut counting: Vec<Segment> = segments
        .iter()
        .filter(|segment| {
            !segments.iter().any(|other| {
                other != *segment
                    && other.first <= segment.first
                    && segment.last <= other.last
                    && ((other.first, other.last) != (segment.first, segment.last)
                        || other.version > segment.version)
            })
        })
        .cloned()
        .collect();
    counting.sort_by_key(|segment| segment.first);
    counting
}

/// The eras each segment holds once the table reaches era `head`: the whole
/// years before the head's, the whole periods of its year before its period,
/// and its period through `head`; none that would hold no era. The address
/// index is split the same way.
#[must_use]
pub fn levels(head: u64) -> Vec<(u64, u64)> {
    let next = head + 1;
    let year = next / YEAR_ERAS * YEAR_ERAS;
    let period = next / PERIOD_ERAS * PERIOD_ERAS;
    [(0, year), (year, period), (period, next)]
        .into_iter()
        .filter(|(first, end)| first < end)
        .map(|(first, end)| (first, end - 1))
        .collect()
}

/// The eras each segment of the table holds once it reaches era `head`:
/// [`levels`] of the eras before `head`, then `head` alone, the era a
/// replay adds blocks to.
fn tiers(head: u64) -> Vec<(u64, u64)> {
    let mut tiers = head.checked_sub(1).map(levels).unwrap_or_default();
    tiers.push((head, head));
    tiers
}

fn bucket_path(directory: &Path, bucket: usize) -> PathBuf {
    directory.join(format!("{bucket:02x}.loc"))
}

fn entry(
    hash: &B256,
    block: u64,
    position: u16,
    kind: u16,
) -> Result<[u8; ENTRY_BYTES], ArchiveError> {
    let block = u32::try_from(block)
        .map_err(|_| ArchiveError::Invalid(format!("block {block} is past the locator's range")))?;
    let mut entry = [0; ENTRY_BYTES];
    entry[..8].copy_from_slice(&hash[1..9]);
    entry[8..12].copy_from_slice(&block.to_le_bytes());
    entry[12..14].copy_from_slice(&position.to_le_bytes());
    entry[14..].copy_from_slice(&kind.to_le_bytes());
    Ok(entry)
}

fn block_of(entry: &[u8; ENTRY_BYTES]) -> u64 {
    u64::from(u32::from_le_bytes(
        entry[8..12].try_into().unwrap_or_default(),
    ))
}

/// The era of an entry's block.
fn era_of(entry: &[u8; ENTRY_BYTES]) -> u64 {
    block_of(entry) / BLOCKS_PER_ERA
}

fn located(entry: &[u8; ENTRY_BYTES]) -> Located {
    let block = block_of(entry);
    let position = u16::from_le_bytes(entry[12..14].try_into().unwrap_or_default());
    match u16::from_le_bytes(entry[14..].try_into().unwrap_or_default()) {
        BLOCK => Located::Block { block },
        _ => Located::Transaction {
            block,
            position: u32::from(position),
        },
    }
}

/// A published bucket whose reads are checked: each chunk read against its
/// hash, those chunk hashes against their groups', and the group hashes
/// against the bucket's root, which the release's manifest lists. Bytes that
/// fail are forgotten, so the next read fetches them again.
#[derive(Debug)]
struct Checked {
    file: Arc<dyn RangeRead>,
    bytes: u64,
    /// The segment's hashes, and where in them the bucket's group hashes
    /// and its chunk hashes start.
    hashes: Arc<dyn RangeRead>,
    groups_at: u64,
    chunks_at: u64,
    root: B256,
    groups: OnceLock<Vec<u8>>,
}

fn unreleased() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "the bytes read are not the released locator's",
    )
}

fn length(bytes: u64) -> std::io::Result<usize> {
    usize::try_from(bytes).map_err(std::io::Error::other)
}

impl Checked {
    /// The bucket's group hashes, read and checked once.
    fn groups(&self) -> std::io::Result<&[u8]> {
        if let Some(groups) = self.groups.get() {
            return Ok(groups);
        }
        let mut groups = vec![0; length(hashed(self.bytes).1)? * HASH_BYTES];
        self.hashes.read_exact_at(&mut groups, self.groups_at)?;
        if leani_retro_bal::digest(&groups) != self.root {
            self.hashes.forget(self.groups_at, groups.len());
            return Err(unreleased());
        }
        Ok(self.groups.get_or_init(|| groups))
    }
}

impl RangeRead for Checked {
    fn size(&self) -> std::io::Result<u64> {
        Ok(self.bytes)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        let end = offset
            .checked_add(buffer.len() as u64)
            .filter(|end| *end <= self.bytes)
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::UnexpectedEof))?;
        if buffer.is_empty() {
            return Ok(());
        }
        // The chunks the range lies in, and the chunk hashes of their groups.
        let (chunk, group, hash) = (CHUNK_BYTES as u64, GROUP_CHUNKS as u64, HASH_BYTES as u64);
        let (first, last) = (offset / chunk, (end - 1) / chunk);
        let start = first * chunk;
        let mut read = vec![0; length(((last + 1) * chunk).min(self.bytes) - start)?];
        let listed_from = first / group * group;
        let listed_to = ((last / group + 1) * group).min(hashed(self.bytes).0);
        let listed_at = self.chunks_at + listed_from * hash;
        let mut listed = vec![0; length(listed_to - listed_from)? * HASH_BYTES];
        let stop = Stop::current().unwrap_or_default();
        // Each read waits for its server: they go out at once.
        let groups = std::thread::scope(|scope| {
            let panicked = |_| std::io::Error::other("a locator read panicked");
            let groups = scope.spawn(|| stop.enter(|| self.groups()));
            let hashes =
                scope.spawn(|| stop.enter(|| self.hashes.read_exact_at(&mut listed, listed_at)));
            let bucket = self.file.read_exact_at(&mut read, start);
            let groups = groups.join().map_err(panicked);
            hashes.join().map_err(panicked)??;
            bucket?;
            groups?
        })?;
        let groups_from = length(first / group)?;
        for (listed_group, hashes) in listed.chunks(GROUP_CHUNKS * HASH_BYTES).enumerate() {
            let at = (groups_from + listed_group) * HASH_BYTES;
            if groups.get(at..at + HASH_BYTES) != Some(leani_retro_bal::digest(hashes).as_slice()) {
                self.hashes.forget(listed_at, listed.len());
                return Err(unreleased());
            }
        }
        let hashes = &listed[length(first - listed_from)? * HASH_BYTES..];
        for (read_chunk, bytes) in read.chunks(CHUNK_BYTES).enumerate() {
            let at = read_chunk * HASH_BYTES;
            if hashes.get(at..at + HASH_BYTES) != Some(leani_retro_bal::digest(bytes).as_slice()) {
                self.file.forget(start, read.len());
                return Err(unreleased());
            }
        }
        buffer.copy_from_slice(&read[length(offset - start)?..][..buffer.len()]);
        Ok(())
    }
}

impl Locator {
    /// The locator in `directory`, which may hold no segment yet.
    #[must_use]
    pub fn open(directory: &Path) -> Self {
        Self {
            buckets: Buckets::Directory(directory.to_owned()),
        }
    }

    /// The published locator `manifest` lists, whose files `open` reads by
    /// name: each range read of a bucket is checked against the manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when `open` cannot read a file the manifest names.
    pub(crate) fn published(
        manifest: &LocatorManifest,
        open: impl Fn(&str) -> Result<Arc<dyn RangeRead>, ArchiveError>,
    ) -> Result<Self, ArchiveError> {
        let segments = manifest
            .segments
            .iter()
            .map(|segment| {
                let hashes = open(&segment.hashes.name)?;
                let groups: u64 = segment
                    .buckets
                    .iter()
                    .map(|part| hashed(part.bytes).1)
                    .sum();
                let (mut groups_at, mut chunks_at) = (0, groups * HASH_BYTES as u64);
                segment
                    .buckets
                    .iter()
                    .zip(&segment.roots)
                    .map(|(part, root)| {
                        let file: Arc<dyn RangeRead> = Arc::new(Checked {
                            file: open(&part.name)?,
                            bytes: part.bytes,
                            hashes: hashes.clone(),
                            groups_at,
                            chunks_at,
                            root: *root,
                            groups: OnceLock::new(),
                        });
                        let (chunks, groups) = hashed(part.bytes);
                        groups_at += groups * HASH_BYTES as u64;
                        chunks_at += chunks * HASH_BYTES as u64;
                        Ok((part.name.clone(), file))
                    })
                    .collect::<Result<_, ArchiveError>>()
            })
            .collect::<Result<_, ArchiveError>>()?;
        Ok(Self {
            buckets: Buckets::Published(segments),
        })
    }

    fn directory(&self) -> Result<&Path, ArchiveError> {
        match &self.buckets {
            Buckets::Directory(directory) => Ok(directory),
            Buckets::Published(_) => Err(ArchiveError::Invalid(
                "a published locator is read only".to_owned(),
            )),
        }
    }

    /// Every place a hash may lie, by its first nine bytes.
    ///
    /// # Errors
    ///
    /// Returns an error when the hash's bucket of a segment cannot be read.
    pub fn locate(&self, hash: &B256) -> Result<Vec<Located>, ArchiveError> {
        let bucket = usize::from(hash[0]);
        let mut key = [0; 8];
        key.copy_from_slice(&hash[1..9]);
        let search = |path: &Path, file: &dyn RangeRead, kept: Kept| {
            let entries = file.size().map_err(|error| io(path, error))? / ENTRY_BYTES as u64;
            matching(file, entries, key, kept).map_err(|error| io(path, error))
        };
        let found = match &self.buckets {
            Buckets::Directory(directory) => {
                let mut found = Vec::new();
                for segment in live(&segments(directory)?) {
                    let path = bucket_path(&segment.path, bucket);
                    let file = match File::open(&path) {
                        Ok(file) => file,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(error) => return Err(io(&path, error)),
                    };
                    found.extend(search(&path, &file, Kept::OnDisk)?);
                }
                found
            }
            // Each segment's read waits for its server: they go out at once.
            Buckets::Published(segments) => std::thread::scope(|scope| {
                let stop = Stop::current().unwrap_or_default();
                let reads: Vec<_> = segments
                    .iter()
                    .map(|files| {
                        let (name, file) = &files[bucket];
                        let stop = stop.clone();
                        scope.spawn(move || {
                            stop.enter(|| search(Path::new(name), &**file, Kept::Published))
                        })
                    })
                    .collect();
                reads.into_iter().try_fold(Vec::new(), |mut found, read| {
                    found.extend(read.join().map_err(|_| {
                        ArchiveError::Invalid("a locator read panicked".to_owned())
                    })??);
                    Ok::<_, ArchiveError>(found)
                })
            })?,
        };
        Ok(found.iter().map(located).collect())
    }

    /// The manifest that publishes this directory's segments, each bucket
    /// named by its segment and digest. Each bucket is checked as
    /// [`Self::verify`] checks it, on the bytes read here: whole entries,
    /// sorted with none repeated. Each segment's hashes are written into its
    /// directory, unless they are there. A hashes file that exists but
    /// differs from the buckets is rewritten. A segment before the last
    /// whose hashes file is the one `kept` names for its eras, and whose
    /// eras end by the block `kept` comes with, is listed as `kept` lists
    /// it, its buckets unread: the release that named `kept` checked every
    /// block through that one.
    ///
    /// # Errors
    ///
    /// Returns an error for a published locator, while an addition writes to
    /// the directory or stopped before it finished, and when a bucket cannot
    /// be read. A bucket that is not whole entries or is out of order or
    /// repeated is named by its segment and bucket, and no hashes file is
    /// written for any segment.
    pub fn manifest(&self) -> Result<LocatorManifest, ArchiveError> {
        self.manifest_with_blocks(None, |_| {})
    }

    /// Like [`Self::manifest`], visiting the height of each block entry
    /// in bucket order during validation, and every height of the eras of a
    /// segment it lists unread. Heights may repeat across hashes.
    ///
    /// # Errors
    ///
    /// As for [`Self::manifest`]. Discard the visited heights on error.
    pub fn manifest_with_blocks(
        &self,
        kept: Option<(&LocatorManifest, u64)>,
        mut visit: impl FnMut(u64),
    ) -> Result<LocatorManifest, ArchiveError> {
        let directory = self.directory()?;
        if directory.join(ADDING).exists() {
            return Err(ArchiveError::Invalid(format!(
                "an addition to the locator in {} has not finished",
                directory.display()
            )));
        }
        let mut rewrites: Vec<(PathBuf, Vec<u8>)> = Vec::new();
        let counting = live(&segments(directory)?);
        let last = counting.len().saturating_sub(1);
        let segments = counting
            .into_iter()
            .enumerate()
            .map(|(at, segment)| {
                // The last segment holds the era a replay adds blocks to,
                // and an era past `proven` may lack blocks the release
                // before did not name.
                let listed = kept
                    .into_iter()
                    .flat_map(|(kept, proven)| {
                        kept.segments.iter().filter(move |listed| {
                            (listed.last_era + 1).saturating_mul(BLOCKS_PER_ERA)
                                <= proven.saturating_add(1)
                        })
                    })
                    .find(|listed| {
                        at < last
                            && (listed.first_era, listed.last_era) == (segment.first, segment.last)
                            && fs::read(segment.path.join(HASHES))
                                .is_ok_and(|hashes| listed.hashes.matches(&hashes))
                    });
                if let Some(listed) = listed {
                    (segment.first * BLOCKS_PER_ERA..(segment.last + 1) * BLOCKS_PER_ERA)
                        .for_each(&mut visit);
                    return Ok(listed.clone());
                }
                let name = segment_name(segment.first, segment.last);
                let (mut hashes, mut chunks) = (Vec::new(), Vec::new());
                let mut roots = Vec::with_capacity(BUCKETS);
                let buckets = (0..BUCKETS)
                    .map(|bucket| {
                        let path = bucket_path(&segment.path, bucket);
                        let bytes = fs::read(&path).map_err(|error| io(&path, error))?;
                        check_length(&name, bucket, bytes.len() as u64)?;
                        check_order(&name, bucket, &mut None, &bytes, &mut visit)?;
                        let digest = leani_retro_bal::digest(&bytes);
                        let (groups, bucket_chunks) = bucket_hashes(&bytes);
                        roots.push(leani_retro_bal::digest(&groups));
                        hashes.extend(groups);
                        chunks.extend(bucket_chunks);
                        Ok(ReleasePart {
                            name: published_name(&name, bucket, &digest),
                            bytes: bytes.len() as u64,
                            digest,
                        })
                    })
                    .collect::<Result<_, ArchiveError>>()?;
                hashes.extend(chunks);
                let path = segment.path.join(HASHES);
                let digest = leani_retro_bal::digest(&hashes);
                let released = LocatorSegment {
                    first_era: segment.first,
                    last_era: segment.last,
                    buckets,
                    roots,
                    hashes: ReleasePart {
                        name: hashes_name(&name, &digest),
                        bytes: hashes.len() as u64,
                        digest,
                    },
                };
                if fs::read(&path).ok().as_deref() != Some(&hashes[..]) {
                    rewrites.push((path, hashes));
                }
                Ok(released)
            })
            .collect::<Result<_, ArchiveError>>()?;
        for (path, hashes) in rewrites {
            let partial = path.with_extension(PARTIAL);
            fs::write(&partial, &hashes).map_err(|error| io(&partial, error))?;
            fs::rename(&partial, &path).map_err(|error| io(&path, error))?;
        }
        Ok(LocatorManifest {
            format: LOCATOR_FORMAT.to_owned(),
            segments,
        })
    }

    /// Checks the segments of a local locator before [`Self::manifest`]
    /// signs it, as a node checks the reads of a published one. Each bucket
    /// is whole entries, sorted with none repeated: a lookup's binary search
    /// relies on the order, and merges write each entry once. A segment's
    /// hashes file, when there is one, holds the group and chunk hashes of
    /// its buckets in the layout [`Self::published`] checks reads against.
    /// Buckets are read a group of chunks at a time, so memory stays bounded.
    ///
    /// Bucket membership is not checked: an entry stores the hash's bytes
    /// after its first, and that first byte is what selects the bucket.
    ///
    /// Call it on [`Self::open`] of the directory the additions wrote, before
    /// [`Self::manifest`], which writes the hashes of a segment that has none.
    ///
    /// # Errors
    ///
    /// Returns an error naming the segment and bucket that fails: a bucket
    /// that is missing or cannot be read, is not whole entries, or is out of
    /// order or repeated; or a hashes file that is not as long as its
    /// buckets' hashes or does not hold them. A published locator is read
    /// only and is refused.
    pub fn verify(&self) -> Result<(), ArchiveError> {
        let directory = self.directory()?;
        for segment in live(&segments(directory)?) {
            verify_segment(&segment.path, &segment_name(segment.first, segment.last))?;
        }
        Ok(())
    }
}

/// Checks a segment's buckets and, when its hashes file is there, that file
/// against them, as [`Locator::verify`] describes.
fn verify_segment(directory: &Path, name: &str) -> Result<(), ArchiveError> {
    let mut sizes = Vec::with_capacity(BUCKETS);
    for bucket in 0..BUCKETS {
        let path = bucket_path(directory, bucket);
        let bytes = fs::metadata(&path).map_err(|error| io(&path, error))?.len();
        check_length(name, bucket, bytes)?;
        sizes.push(bytes);
    }
    let (chunks, groups) = sizes
        .iter()
        .map(|&bytes| hashed(bytes))
        .fold((0, 0), |(chunks, groups), (more_chunks, more_groups)| {
            (chunks + more_chunks, groups + more_groups)
        });
    let hashes_path = directory.join(HASHES);
    let mut hashes = match File::open(&hashes_path) {
        Ok(file) => Some(file),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(io(&hashes_path, error)),
    };
    if let Some(file) = &hashes {
        let expected = (chunks + groups) * HASH_BYTES as u64;
        let length = file
            .metadata()
            .map_err(|error| io(&hashes_path, error))?
            .len();
        if length != expected {
            return Err(ArchiveError::Invalid(format!(
                "the hashes of segment {name} are {length} bytes, not the {expected} its buckets make"
            )));
        }
    }
    let window = CHUNK_BYTES * GROUP_CHUNKS;
    let mut buffer = vec![0; window];
    let (mut groups_at, mut chunks_at) = (0, groups * HASH_BYTES as u64);
    for (bucket, &bytes) in sizes.iter().enumerate() {
        let path = bucket_path(directory, bucket);
        let mut file = File::open(&path).map_err(|error| io(&path, error))?;
        let mut last: Option<[u8; ENTRY_BYTES]> = None;
        let mut remaining = bytes;
        while remaining > 0 {
            let take = usize::try_from(remaining).map_or(window, |left| left.min(window));
            let read = &mut buffer[..take];
            file.read_exact(read).map_err(|error| io(&path, error))?;
            remaining -= take as u64;
            check_order(name, bucket, &mut last, read, &mut |_| {})?;
            if let Some(hashes) = hashes.as_mut() {
                let (group, chunk_hashes) = bucket_hashes(read);
                let held = same_at(hashes, groups_at, &group)
                    .and_then(|same| Ok(same && same_at(hashes, chunks_at, &chunk_hashes)?))
                    .map_err(|error| io(&hashes_path, error))?;
                if !held {
                    return Err(bad_bucket(
                        name,
                        bucket,
                        "does not match the hashes of its segment",
                    ));
                }
                groups_at += group.len() as u64;
                chunks_at += chunk_hashes.len() as u64;
            }
        }
    }
    Ok(())
}

/// The error for a check of bucket `bucket` of segment `name` that fails.
fn bad_bucket(name: &str, bucket: usize, reason: &str) -> ArchiveError {
    ArchiveError::Invalid(format!("bucket {bucket:02x} of segment {name} {reason}"))
}

/// Checks that a bucket of `bytes` bytes is whole entries.
fn check_length(name: &str, bucket: usize, bytes: u64) -> Result<(), ArchiveError> {
    if !bytes.is_multiple_of(ENTRY_BYTES as u64) {
        return Err(bad_bucket(
            name,
            bucket,
            &format!("is {bytes} bytes, not whole entries"),
        ));
    }
    Ok(())
}

/// Checks that `entries`, the next entries of a bucket, are each after the
/// one before them, `last` being the entry before the first.
fn check_order(
    name: &str,
    bucket: usize,
    last: &mut Option<[u8; ENTRY_BYTES]>,
    entries: &[u8],
    visit: &mut impl FnMut(u64),
) -> Result<(), ArchiveError> {
    for entry in entries.as_chunks::<ENTRY_BYTES>().0 {
        if last.is_some_and(|last| last >= *entry) {
            return Err(bad_bucket(
                name,
                bucket,
                "has entries out of order or repeated",
            ));
        }
        if entry[14..] == BLOCK.to_le_bytes() {
            visit(block_of(entry));
        }
        *last = Some(*entry);
    }
    Ok(())
}

/// Whether the bytes of `file` at `at` are `expected`.
fn same_at(file: &mut File, at: u64, expected: &[u8]) -> std::io::Result<bool> {
    file.seek(SeekFrom::Start(at))?;
    let mut held = vec![0; expected.len()];
    file.read_exact(&mut held)?;
    Ok(held == expected)
}

/// The value of an entry's key, in the order entries are sorted by.
fn key_value(entry: &[u8]) -> u64 {
    u64::from_be_bytes(entry[..8].try_into().unwrap_or_default())
}

/// Where a bucket is read from, which says what a read of it costs.
#[derive(Clone, Copy)]
enum Kept {
    OnDisk,
    /// Over the network and in whole chunks, which have hashes.
    Published,
}

/// The entries of `file`, a bucket of `entries` sorted entries, whose key is
/// `key`; an error past [`MAX_CANDIDATES`] of them.
fn matching(
    file: &dyn RangeRead,
    entries: u64,
    key: [u8; 8],
    kept: Kept,
) -> std::io::Result<Vec<[u8; ENTRY_BYTES]>> {
    let chunk_entries = match kept {
        Kept::OnDisk => PAGE_ENTRIES,
        Kept::Published => CHUNK_ENTRIES,
    };
    // Grows with each miss, so keys that do not spread evenly take few reads.
    let mut near = PAGE_ENTRIES / 2;
    let wanted = u128::from(u64::from_be_bytes(key));
    // Only entries `low..high` may hold the key; theirs lie in
    // `low_key..=high_key`.
    let (mut low, mut high) = (0, entries);
    let (mut low_key, mut high_key) = (0_u128, u128::from(u64::MAX));
    let crowded = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "a locator bucket holds more entries of one key than hashes share",
        )
    };
    while low < high {
        Stop::check_current().map_err(std::io::Error::other)?;
        let span = high - low;
        let ahead = (wanted.saturating_sub(low_key) * u128::from(span))
            .checked_div(high_key - low_key + 1)
            .unwrap_or(0);
        let estimate = low + u64::try_from(ahead).unwrap_or(span).min(span - 1);
        let reach = match kept {
            Kept::OnDisk => near,
            Kept::Published => 2 * span.isqrt() + WINDOW_ENTRIES,
        }
        .min(MAX_WINDOW_ENTRIES / 2);
        near = (near * 2).min(MAX_WINDOW_ENTRIES);
        let start = estimate.saturating_sub(reach).max(low) / chunk_entries * chunk_entries;
        let end = ((estimate + reach)
            .min(high)
            .max(start + 1)
            .div_ceil(chunk_entries)
            * chunk_entries)
            .min(entries);
        let window = read_entries(file, start, end)?;
        let (first, last) = (key_value(&window[0]), key_value(&window[window.len() - 1]));
        if wanted < u128::from(first) {
            (high, high_key) = (start, u128::from(first));
        } else if wanted > u128::from(last) {
            (low, low_key) = (end, u128::from(last));
        } else {
            let from = window.partition_point(|entry| u128::from(key_value(entry)) < wanted);
            let to = window.partition_point(|entry| u128::from(key_value(entry)) <= wanted);
            let mut found = window[from..to].to_vec();
            let same = |entry: &&[u8; ENTRY_BYTES]| key_value(*entry) == u64::from_be_bytes(key);
            // Entries of one key may run on past the window, a chunk at a
            // time: eight bytes of two hashes can match.
            let mut before = if from == 0 { start } else { low };
            while before > low && found.len() <= MAX_CANDIDATES {
                let chunk = read_entries(file, before.saturating_sub(chunk_entries), before)?;
                let held = chunk.iter().rev().take_while(same).count();
                found.splice(0..0, chunk[chunk.len() - held..].iter().copied());
                if held < chunk.len() {
                    break;
                }
                before -= held as u64;
            }
            let mut after = if to == window.len() { end } else { high };
            while after < high && found.len() <= MAX_CANDIDATES {
                let chunk = read_entries(file, after, (after + chunk_entries).min(entries))?;
                let held = chunk.iter().take_while(same).count();
                found.extend(&chunk[..held]);
                if held < chunk.len() {
                    break;
                }
                after += held as u64;
            }
            if found.len() > MAX_CANDIDATES {
                return Err(crowded());
            }
            return Ok(found);
        }
    }
    Ok(Vec::new())
}

/// Entries `start..end` of `file`, in one read.
fn read_entries(
    file: &dyn RangeRead,
    start: u64,
    end: u64,
) -> std::io::Result<Vec<[u8; ENTRY_BYTES]>> {
    let count = usize::try_from(end - start).map_err(std::io::Error::other)?;
    let mut bytes = vec![0; count * ENTRY_BYTES];
    file.read_exact_at(&mut bytes, start * ENTRY_BYTES as u64)?;
    Ok(bytes.as_chunks::<ENTRY_BYTES>().0.to_vec())
}

/// Hashes on their way into a locator: gathered in memory and, past their
/// budget, left in sorted runs, which [`Self::finish`] merges into the
/// segments they reach, on the threads of the pool it runs in.
#[derive(Debug)]
pub struct Adding<'a> {
    directory: &'a Path,
    run_bytes: usize,
    buckets: Vec<Vec<[u8; ENTRY_BYTES]>>,
    buffered: usize,
    runs: usize,
    /// The first and last era of the blocks added.
    eras: Option<(u64, u64)>,
    /// Held locked until the addition is finished or dropped.
    _lock: File,
}

impl Locator {
    /// Start adding hashes, holding at most `run_bytes` of them in memory.
    /// One addition writes to a locator at a time, holding a lock on a file
    /// in its directory. An addition stopped while it merged its runs into
    /// the segments is finished first; the runs of one stopped before are
    /// dropped, leaving the segments as they were.
    ///
    /// # Errors
    ///
    /// Returns an error when the locator's directory cannot be written, or
    /// another addition writes to it.
    pub fn adding(&self, run_bytes: usize) -> Result<Adding<'_>, ArchiveError> {
        let directory = self.directory()?;
        fs::create_dir_all(directory).map_err(|error| io(directory, error))?;
        let path = directory.join(ADDING);
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|error| io(&path, error))?;
        lock.try_lock().map_err(|_| {
            ArchiveError::Invalid(format!(
                "another addition writes to the locator in {}",
                directory.display()
            ))
        })?;
        let runs = directory.join(RUNS);
        let sealed = match fs::read(runs.join(SEALED)) {
            Ok(sealed) => Some(sealed),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(io(&runs, error)),
        };
        if let Some(sealed) = sealed {
            let malformed = || ArchiveError::Invalid(format!("{} is malformed", runs.display()));
            let field = |at: usize| {
                sealed
                    .get(at..at + 8)
                    .and_then(|bytes| bytes.try_into().ok())
                    .map(u64::from_le_bytes)
                    .ok_or_else(malformed)
            };
            if sealed.len() != 24 {
                return Err(malformed());
            }
            let (count, first, last) = (field(0)?, field(8)?, field(16)?);
            settle(
                directory,
                &runs,
                usize::try_from(count).unwrap_or(usize::MAX),
                (first <= last).then_some((first, last)),
            )?;
        }
        match fs::remove_dir_all(&runs) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(io(&runs, error));
            }
            _ => {}
        }
        fs::create_dir_all(&runs).map_err(|error| io(&runs, error))?;
        Ok(Adding {
            directory,
            run_bytes: run_bytes.max(ENTRY_BYTES),
            buckets: vec![Vec::new(); BUCKETS],
            buffered: 0,
            runs: 0,
            eras: None,
            _lock: lock,
        })
    }
}

impl Adding<'_> {
    /// Add the hashes of `blocks`, each its number, its hash and its
    /// transactions' hashes in order; returns how many.
    ///
    /// # Errors
    ///
    /// Returns an error when a run cannot be written, or a block holds more
    /// transactions than a position can name.
    pub fn add(&mut self, blocks: &[(u64, B256, Vec<B256>)]) -> Result<u64, ArchiveError> {
        let mut added = 0;
        for (number, hash, transactions) in blocks {
            self.push(hash, entry(hash, *number, 0, BLOCK)?);
            for (position, transaction) in transactions.iter().enumerate() {
                let position = u16::try_from(position).map_err(|_| {
                    ArchiveError::Invalid(format!("block {number} holds too many transactions"))
                })?;
                self.push(
                    transaction,
                    entry(transaction, *number, position, TRANSACTION)?,
                );
            }
            let era = number / BLOCKS_PER_ERA;
            self.eras = Some(
                self.eras
                    .map_or((era, era), |(first, last)| (first.min(era), last.max(era))),
            );
            added += 1 + transactions.len() as u64;
            if self.buffered >= self.run_bytes {
                self.spill()?;
            }
        }
        Ok(added)
    }

    fn push(&mut self, hash: &B256, entry: [u8; ENTRY_BYTES]) {
        self.buckets[usize::from(hash[0])].push(entry);
        self.buffered += ENTRY_BYTES;
    }

    /// Write each bucket's gathered entries, sorted, as a run of its own.
    fn spill(&mut self) -> Result<(), ArchiveError> {
        let (directory, run) = (self.directory.join(RUNS), self.runs);
        self.buckets.par_iter_mut().enumerate().try_for_each(
            |(bucket, entries)| -> Result<(), ArchiveError> {
                if entries.is_empty() {
                    return Ok(());
                }
                entries.sort_unstable();
                let path = run_path(&directory, bucket, run);
                let mut writer =
                    BufWriter::new(File::create(&path).map_err(|error| io(&path, error))?);
                for entry in entries.iter() {
                    writer.write_all(entry).map_err(|error| io(&path, error))?;
                }
                writer
                    .into_inner()
                    .map_err(|error| io(&path, error.into_error()))?
                    .sync_all()
                    .map_err(|error| io(&path, error))?;
                entries.clear();
                Ok(())
            },
        )?;
        self.runs += 1;
        self.buffered = 0;
        Ok(())
    }

    /// Merge what was added into the segments it reaches, a segment it does
    /// not reach left as it was.
    ///
    /// # Errors
    ///
    /// Returns an error when a segment or run cannot be read or written.
    pub fn finish(mut self) -> Result<(), ArchiveError> {
        self.seal()?;
        let runs = self.directory.join(RUNS);
        settle(self.directory, &runs, self.runs, self.eras)?;
        fs::remove_dir_all(&runs).map_err(|error| io(&runs, error))?;
        let lock = self.directory.join(ADDING);
        fs::remove_file(&lock).map_err(|error| io(&lock, error))
    }

    /// Write the runs so far and the file that says they are written: an
    /// addition stopped after this is finished by the next one with the
    /// hashes added before it, and without those added after.
    ///
    /// # Errors
    ///
    /// Returns an error when a run or the seal cannot be written.
    pub fn seal(&mut self) -> Result<(), ArchiveError> {
        self.spill()?;
        let path = self.directory.join(RUNS).join(SEALED);
        let (first, last) = self.eras.unwrap_or((u64::MAX, 0));
        let mut sealed = Vec::with_capacity(24);
        for field in [self.runs as u64, first, last] {
            sealed.extend_from_slice(&field.to_le_bytes());
        }
        // Replaced whole: a seal torn by a stop would refuse every later
        // addition as malformed.
        let partial = path.with_extension(PARTIAL);
        let mut file = File::create(&partial).map_err(|error| io(&partial, error))?;
        file.write_all(&sealed)
            .and_then(|()| file.sync_all())
            .map_err(|error| io(&partial, error))?;
        fs::rename(&partial, &path).map_err(|error| io(&path, error))?;
        // The runs and the seal are listed for good before the state they
        // come with commits: a seal lost to a crash would drop their hashes.
        let runs = self.directory.join(RUNS);
        File::open(&runs)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| io(&runs, error))
    }
}

/// Bring the segments of `directory` to the eras its table reaches with the
/// `count` runs in `runs`, which hold eras `added`, merged in: each segment
/// whose eras the runs reach, or whose eras changed, is written again from
/// the segments it takes in and the runs. Then remove what the segments
/// written replace.
fn settle(
    directory: &Path,
    runs: &Path,
    count: usize,
    added: Option<(u64, u64)>,
) -> Result<(), ArchiveError> {
    let current = live(&segments(directory)?);
    let head = current
        .iter()
        .map(|segment| segment.last)
        .chain(added.map(|(_, last)| last))
        .max();
    let tiers = head.map(tiers).unwrap_or_default();
    for &(first, last) in &tiers {
        let sources: Vec<&Segment> = current
            .iter()
            .filter(|segment| segment.first <= last && first <= segment.last)
            .collect();
        let reached = added.is_some_and(|(low, high)| low <= last && first <= high);
        let unchanged = matches!(sources[..], [only] if (only.first, only.last) == (first, last));
        if !reached && (sources.is_empty() || unchanged) {
            continue;
        }
        write_segment(directory, (first, last), &sources, runs, count)?;
    }
    // Each tier was written from every segment that shares an era with it,
    // so the newest segment of each tier's eras counts and every other is
    // replaced: one of more eras than its tier too, which `live` would
    // still take for the tiers written from it.
    let written = segments(directory)?;
    let counting: Vec<&Segment> = written
        .iter()
        .filter(|segment| {
            tiers.contains(&(segment.first, segment.last))
                && !written.iter().any(|other| {
                    (other.first, other.last) == (segment.first, segment.last)
                        && other.version > segment.version
                })
        })
        .collect();
    let listing = fs::read_dir(directory)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| io(directory, error))?;
    for path in listing.iter().map(fs::DirEntry::path) {
        if path
            .extension()
            .is_some_and(|extension| extension == PARTIAL)
        {
            remove_directory(&path)?;
        } else if written.iter().any(|segment| segment.path == path)
            && !counting.iter().any(|segment| segment.path == path)
        {
            // Renamed first: a removal that stopped halfway would leave a
            // segment that counts and reads its missing buckets as empty.
            let mut gone = path.clone().into_os_string();
            gone.push(format!(".{PARTIAL}"));
            let gone = PathBuf::from(gone);
            remove_directory(&gone)?;
            fs::rename(&path, &gone).map_err(|error| io(&path, error))?;
            remove_directory(&gone)?;
        }
    }
    Ok(())
}

/// Remove the directory at `path` with what it holds, if it is there.
fn remove_directory(path: &Path) -> Result<(), ArchiveError> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(io(path, error)),
        _ => Ok(()),
    }
}

/// Write the segment of eras `range` from the entries of `sources` and of
/// the `count` runs in `runs` within those eras, sorted, each entry once,
/// as the next version of the segments of those eras; it counts once it is
/// whole.
fn write_segment(
    directory: &Path,
    range: (u64, u64),
    sources: &[&Segment],
    runs: &Path,
    count: usize,
) -> Result<(), ArchiveError> {
    let version = segments(directory)?
        .iter()
        .filter(|segment| (segment.first, segment.last) == range)
        .map(|segment| segment.version + 1)
        .max()
        .unwrap_or(0);
    let name = format!("{}.{version}", segment_name(range.0, range.1));
    let partial = directory.join(format!("{name}.{PARTIAL}"));
    remove_directory(&partial)?;
    fs::create_dir_all(&partial).map_err(|error| io(&partial, error))?;
    let at_once = (FILES_AT_ONCE / (sources.len() + count + 1)).max(1);
    for buckets in (0..BUCKETS).collect::<Vec<_>>().chunks(at_once) {
        buckets.par_iter().try_for_each(|bucket| {
            let inputs: Vec<PathBuf> = sources
                .iter()
                .map(|segment| bucket_path(&segment.path, *bucket))
                .chain((0..count).map(|run| run_path(runs, *bucket, run)))
                .collect();
            merge_bucket(&inputs, range, &bucket_path(&partial, *bucket))
        })?;
    }
    let path = directory.join(&name);
    fs::rename(&partial, &path).map_err(|error| io(&path, error))
}

fn run_path(directory: &Path, bucket: usize, run: usize) -> PathBuf {
    directory.join(format!("{bucket:02x}-{run:06}"))
}

/// Write to `out` the entries of `inputs` whose block lies in the eras
/// `range`, sorted, each entry once; an input that does not exist holds
/// none. More inputs than [`FILES_AT_ONCE`] are merged in passes, each into
/// a file beside `out`.
fn merge_bucket(inputs: &[PathBuf], range: (u64, u64), out: &Path) -> Result<(), ArchiveError> {
    let mut inputs = inputs.to_vec();
    let mut passes = Vec::new();
    for pass in 0.. {
        if inputs.len() <= FILES_AT_ONCE {
            break;
        }
        inputs = inputs
            .chunks(FILES_AT_ONCE)
            .enumerate()
            .map(|(group, group_inputs)| {
                let merged = out.with_extension(format!("{pass}-{group}.{PARTIAL}"));
                merge_files(group_inputs, range, &merged).map(|()| merged)
            })
            .collect::<Result<_, _>>()?;
        passes.extend(inputs.iter().cloned());
    }
    merge_files(&inputs, range, out)?;
    for merged in &passes {
        fs::remove_file(merged).map_err(|error| io(merged, error))?;
    }
    Ok(())
}

/// [`merge_bucket`] of inputs it opens all at once.
fn merge_files(inputs: &[PathBuf], range: (u64, u64), out: &Path) -> Result<(), ArchiveError> {
    let mut readers = Vec::new();
    for input in inputs {
        match File::open(input) {
            Ok(file) => {
                let bytes = file.metadata().map_err(|error| io(input, error))?.len();
                if bytes % ENTRY_BYTES as u64 != 0 {
                    return Err(ArchiveError::Invalid(format!(
                        "{} ends inside an entry",
                        input.display()
                    )));
                }
                readers.push((input.clone(), BufReader::with_capacity(1 << 16, file)));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io(input, error)),
        }
    }
    let next = |(path, reader): &mut (PathBuf, BufReader<File>)| {
        let mut entry = [0; ENTRY_BYTES];
        loop {
            match reader.read_exact(&mut entry) {
                Ok(()) if (range.0..=range.1).contains(&era_of(&entry)) => return Ok(Some(entry)),
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(None);
                }
                Err(error) => return Err(io(path, error)),
            }
        }
    };
    let mut heap = BinaryHeap::new();
    for (input, reader) in readers.iter_mut().enumerate() {
        if let Some(entry) = next(reader)? {
            heap.push(Reverse((entry, input)));
        }
    }
    let mut writer = BufWriter::new(File::create(out).map_err(|error| io(out, error))?);
    let mut last = None;
    while let Some(Reverse((entry, input))) = heap.pop() {
        if last != Some(entry) {
            writer.write_all(&entry).map_err(|error| io(out, error))?;
            last = Some(entry);
        }
        if let Some(entry) = next(&mut readers[input])? {
            heap.push(Reverse((entry, input)));
        }
    }
    writer
        .into_inner()
        .map_err(|error| io(out, error.into_error()))?
        .sync_all()
        .map_err(|error| io(out, error))
}

fn io(path: &Path, source: std::io::Error) -> ArchiveError {
    ArchiveError::Corpus(leani_retro_bal::CorpusError::Io {
        path: path.to_owned(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every bucket's entries across the segments that count, segment after
    /// segment.
    fn table(directory: &Path) -> Vec<Vec<u8>> {
        let counting = live(&segments(directory).expect("segments"));
        (0..BUCKETS)
            .map(|bucket| {
                counting
                    .iter()
                    .flat_map(|segment| {
                        fs::read(bucket_path(&segment.path, bucket)).unwrap_or_default()
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn hashes_are_found_where_they_were_added_across_merges() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let blocks: Vec<_> = (0..40_u64)
            .map(|number| {
                (
                    number,
                    hash(number),
                    (0..number % 5)
                        .map(|tx| hash(1_000 + number * 10 + tx))
                        .collect(),
                )
            })
            .collect();
        for part in [&blocks[..20], &blocks[20..]] {
            let mut adding = locator.adding(1 << 20).expect("adding");
            adding.add(part).expect("add");
            adding.finish().expect("finish");
        }
        for (number, block, transactions) in &blocks {
            assert_eq!(
                locator.locate(block).expect("block"),
                vec![Located::Block { block: *number }]
            );
            for (position, transaction) in transactions.iter().enumerate() {
                assert_eq!(
                    locator.locate(transaction).expect("transaction"),
                    vec![Located::Transaction {
                        block: *number,
                        position: u32::try_from(position).expect("position"),
                    }]
                );
            }
        }
        assert!(locator.locate(&hash(99_999)).expect("absent").is_empty());
    }

    /// The table splits into the whole years before the head's, the whole
    /// periods of its year before its period, and the head's period. An era
    /// added in the head's period rewrites that segment alone; one that
    /// closes a period moves the period into the year's segment, and one
    /// that closes a year moves the year into the first.
    #[test]
    fn eras_fill_the_head_period_then_its_year_then_the_years_before() {
        assert_eq!(
            levels(353),
            [(0, 319), (320, 351), (352, 353)],
            "years, periods, the head's period"
        );
        assert_eq!(levels(383), [(0, 319), (320, 383)], "a whole period");
        assert_eq!(levels(639), [(0, 639)], "a whole year");
        assert_eq!(levels(0), [(0, 0)]);
        assert_eq!(
            tiers(353),
            [(0, 319), (320, 351), (352, 352), (353, 353)],
            "the head era is a segment of its own"
        );
        assert_eq!(tiers(0), [(0, 0)]);

        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let block = |era: u64| {
            let number = era * BLOCKS_PER_ERA + 7;
            (number, hash(number), vec![hash(number + 1_000_000)])
        };
        let add = |eras: &[u64]| {
            let mut adding = locator.adding(1 << 20).expect("adding");
            adding
                .add(&eras.iter().map(|era| block(*era)).collect::<Vec<_>>())
                .expect("add");
            adding.finish().expect("finish");
        };
        let counting = || {
            live(&segments(directory.path()).expect("segments"))
                .into_iter()
                .map(|segment| (segment.first, segment.last, segment.version))
                .collect::<Vec<_>>()
        };
        let on_disk = || {
            fs::read_dir(directory.path())
                .expect("listing")
                .map(|entry| {
                    entry
                        .expect("entry")
                        .file_name()
                        .into_string()
                        .expect("name")
                })
                .filter(|name| !name.starts_with('.'))
                .count()
        };

        add(&[5, 319, 320, 351, 352]);
        assert_eq!(counting(), [(0, 319, 0), (320, 351, 0), (352, 352, 0)]);
        add(&[352]);
        assert_eq!(
            counting(),
            [(0, 319, 0), (320, 351, 0), (352, 352, 1)],
            "only the head era is written again"
        );
        assert_eq!(on_disk(), 3, "what it replaces is removed");
        add(&[353, 383]);
        assert_eq!(
            counting(),
            [(0, 319, 0), (320, 351, 0), (352, 382, 0), (383, 383, 0)],
            "the eras before the head's join its period's"
        );
        add(&[384]);
        assert_eq!(
            counting(),
            [(0, 319, 0), (320, 383, 0), (384, 384, 0)],
            "a whole period joins the year's"
        );
        add(&[640]);
        assert_eq!(counting(), [(0, 639, 0), (640, 640, 0)], "a whole year");
        add(&[100]);
        assert_eq!(
            counting(),
            [(0, 639, 1), (640, 640, 0)],
            "an era added before the head's period writes its segment again"
        );
        for era in [5, 100, 319, 320, 351, 352, 353, 383, 384, 640] {
            let (number, block_hash, transactions) = block(era);
            assert_eq!(
                locator.locate(&block_hash).expect("block"),
                [Located::Block { block: number }],
                "era {era}"
            );
            assert_eq!(
                locator.locate(&transactions[0]).expect("transaction"),
                [Located::Transaction {
                    block: number,
                    position: 0
                }]
            );
        }
        assert_eq!(on_disk(), 2);
    }

    /// A segment that holds the head era with the eras before it, of a table
    /// that kept them together, is split into its tiers with no hash lost.
    #[test]
    fn a_segment_of_more_eras_than_its_tier_is_split() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let block = |era: u64| (era * BLOCKS_PER_ERA + 7, hash(era), Vec::new());
        let add = |eras: &[u64]| {
            let mut adding = locator.adding(1 << 20).expect("adding");
            adding
                .add(&eras.iter().map(|era| block(*era)).collect::<Vec<_>>())
                .expect("add");
            adding.finish().expect("finish");
        };
        let counting = || {
            live(&segments(directory.path()).expect("segments"))
                .into_iter()
                .map(|segment| (segment.first, segment.last))
                .collect::<Vec<_>>()
        };
        add(&[352, 353]);
        let held = live(&segments(directory.path()).expect("segments"));
        write_segment(
            directory.path(),
            (352, 353),
            &held.iter().collect::<Vec<_>>(),
            &directory.path().join(RUNS),
            0,
        )
        .expect("the wider segment");
        for segment in &held {
            fs::remove_dir_all(&segment.path).expect("remove");
        }
        assert_eq!(counting(), [(352, 353)]);

        add(&[353]);
        assert_eq!(counting(), [(352, 352), (353, 353)]);
        for era in [352, 353] {
            let (number, block_hash, _) = block(era);
            assert_eq!(
                locator.locate(&block_hash).expect("block"),
                [Located::Block { block: number }],
                "era {era}"
            );
        }
    }

    /// A manifest lists a segment before the last as the manifest before
    /// listed it, its buckets unread, and visits every block of its eras;
    /// the last segment it reads whatever the manifest before listed.
    #[test]
    fn a_manifest_keeps_the_segments_the_one_before_listed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding
            .add(&[
                (7, hash(7), Vec::new()),
                (BLOCKS_PER_ERA + 7, hash(8), Vec::new()),
            ])
            .expect("add");
        adding.finish().expect("finish");
        let before = locator.manifest().expect("manifest");
        let held = live(&segments(directory.path()).expect("segments"));
        assert_eq!(held.len(), 2);

        fs::remove_file(bucket_path(&held[0].path, 0)).expect("remove");
        assert!(locator.manifest().is_err(), "a bucket is missing");
        assert!(
            locator
                .manifest_with_blocks(Some((&before, BLOCKS_PER_ERA - 2)), |_| {})
                .is_err(),
            "a segment past the block the manifest before was checked through is read"
        );
        let mut visited = std::collections::BTreeSet::new();
        let kept = locator
            .manifest_with_blocks(Some((&before, BLOCKS_PER_ERA - 1)), |block| {
                visited.insert(block);
            })
            .expect("kept");
        assert_eq!(kept, before);
        assert!(
            visited
                .iter()
                .copied()
                .eq((0..BLOCKS_PER_ERA).chain([BLOCKS_PER_ERA + 7]))
        );

        fs::remove_file(bucket_path(&held[1].path, 0)).expect("remove");
        assert!(
            locator
                .manifest_with_blocks(Some((&before, 2 * BLOCKS_PER_ERA - 1)), |_| {})
                .is_err(),
            "the last segment is read"
        );
    }

    /// A seal that cannot be read is no missing seal: the runs it may
    /// commit stay.
    #[test]
    fn an_unreadable_seal_keeps_the_runs() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let sealed = directory.path().join(RUNS).join(SEALED);
        std::fs::create_dir_all(&sealed).expect("a seal that reads as an error");
        assert!(locator.adding(1 << 20).is_err());
        assert!(sealed.exists());
    }

    /// A segment written and not yet in use, a half-written one, and an
    /// older version of one count for nothing: lookups read the segment that
    /// counts, and the next addition removes the rest.
    #[test]
    fn segments_that_do_not_count_are_skipped_and_removed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = alloy_primitives::keccak256(b"block");
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding.add(&[(3, hash, Vec::new())]).expect("add");
        adding.finish().expect("finish");
        let counting = directory.path().join("00000-00000.0");
        let older = directory.path().join("00000-00000.1");
        let half = directory.path().join("00000-00000.2.partial");
        fs::create_dir_all(&half).expect("half-written");
        // A newer version of the same eras counts instead of the first.
        fs::create_dir_all(&older).expect("newer");
        for bucket in 0..BUCKETS {
            fs::copy(bucket_path(&counting, bucket), bucket_path(&older, bucket)).expect("copy");
        }
        assert_eq!(
            locator.locate(&hash).expect("located"),
            [Located::Block { block: 3 }],
            "one segment counts"
        );
        locator
            .adding(1 << 20)
            .expect("adding")
            .finish()
            .expect("finish");
        let left: Vec<_> = fs::read_dir(directory.path())
            .expect("listing")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .into_string()
                    .expect("name")
            })
            .filter(|name| !name.starts_with('.'))
            .collect();
        assert_eq!(left, ["00000-00000.1"]);
    }

    /// A stopped addition leaves the segments whole: one stopped before its
    /// runs were all written changes nothing, one stopped while merging them
    /// is finished by the next addition, and hashes added again are listed
    /// once.
    #[test]
    fn a_stopped_addition_is_finished_or_dropped_whole() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let blocks: Vec<(u64, B256, Vec<B256>)> = (0..64_u64)
            .map(|number| (number, hash(number), vec![hash(1_000 + number)]))
            .collect();
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding.add(&blocks).expect("add");
        adding.spill().expect("a run");
        drop(adding);
        locator
            .adding(1 << 20)
            .expect("adding")
            .finish()
            .expect("finish");
        assert!(
            table(directory.path()).iter().all(Vec::is_empty),
            "a run not sealed is dropped"
        );
        let mut adding = locator.adding(4 * ENTRY_BYTES).expect("adding");
        adding.add(&blocks).expect("add");
        adding.seal().expect("sealed");
        drop(adding);
        locator
            .adding(1 << 20)
            .expect("adding")
            .finish()
            .expect("finish");
        let finished = table(directory.path());
        assert!(
            finished.iter().any(|bucket| !bucket.is_empty()),
            "a sealed addition is finished"
        );
        let mut again = locator.adding(1 << 20).expect("adding");
        again.add(&blocks[32..]).expect("add");
        again.finish().expect("finish");
        assert_eq!(
            table(directory.path()),
            finished,
            "hashes added again are listed once"
        );
    }

    /// A run that ends inside an entry, as a write the system did not
    /// finish leaves it, is refused, not read to its last whole entry.
    #[test]
    fn a_torn_run_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = alloy_primitives::keccak256(b"block");
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding.add(&[(3, hash, Vec::new())]).expect("add");
        adding.seal().expect("sealed");
        drop(adding);
        let run = run_path(&directory.path().join(RUNS), usize::from(hash[0]), 0);
        File::options()
            .write(true)
            .open(&run)
            .and_then(|file| file.set_len(ENTRY_BYTES as u64 / 2))
            .expect("torn");
        assert!(locator.adding(1 << 20).is_err());
    }

    /// A finish merges more runs into a bucket than it holds open at once,
    /// in passes, each entry once.
    #[test]
    fn a_finish_merges_more_runs_than_it_holds_open() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        // Blocks whose hashes share a bucket, each in a run of its own.
        let blocks: Vec<(u64, B256, Vec<B256>)> = (0..FILES_AT_ONCE as u64 + 300)
            .map(|number| {
                let mut hash = alloy_primitives::keccak256(number.to_be_bytes());
                hash[0] = 0x2a;
                (number, hash, Vec::new())
            })
            .collect();
        let mut adding = locator.adding(1 << 20).expect("adding");
        // Written as spills write them, without their syncs, which would
        // take most of the test.
        let runs = directory.path().join(RUNS);
        for (run, (number, hash, _)) in blocks.iter().enumerate() {
            fs::write(
                run_path(&runs, usize::from(hash[0]), run),
                entry(hash, *number, 0, BLOCK).expect("entry"),
            )
            .expect("run");
        }
        (adding.runs, adding.eras) = (blocks.len(), Some((0, 0)));
        adding.add(&blocks[..10]).expect("added again");
        adding.finish().expect("finish");
        for (number, hash, _) in &blocks {
            assert_eq!(
                locator.locate(hash).expect("locate"),
                [Located::Block { block: *number }]
            );
        }
    }

    /// An addition sealed and then stopped keeps what it held at its seal,
    /// and drops what it added after.
    #[test]
    fn a_stopped_addition_keeps_what_its_last_seal_held() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let block = |number: u64| (number, hash(number), vec![hash(1_000 + number)]);
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding.add(&[block(1)]).expect("add");
        adding.seal().expect("sealed");
        adding.add(&[block(2)]).expect("add");
        adding.spill().expect("a run past the seal");
        drop(adding);
        locator
            .adding(1 << 20)
            .expect("adding")
            .finish()
            .expect("finish");
        assert_eq!(
            locator.locate(&hash(1_001)).expect("locate"),
            [Located::Transaction {
                block: 1,
                position: 0
            }]
        );
        assert!(locator.locate(&hash(2)).expect("locate").is_empty());
    }

    /// A bucket read by range, which counts its reads and the ranges it
    /// was told to forget.
    #[derive(Debug, Default)]
    struct Counted {
        bytes: Vec<u8>,
        reads: std::sync::atomic::AtomicUsize,
        forgotten: std::sync::atomic::AtomicUsize,
    }

    impl RangeRead for Counted {
        fn size(&self) -> std::io::Result<u64> {
            Ok(self.bytes.len() as u64)
        }

        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let start = usize::try_from(offset).map_err(std::io::Error::other)?;
            let held = self
                .bytes
                .get(start..start + buffer.len())
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::UnexpectedEof))?;
            buffer.copy_from_slice(held);
            Ok(())
        }

        fn forget(&self, _: u64, _: usize) {
            self.forgotten
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// A lookup finds every entry of its key: in one read, or two short ones
    /// on this machine's disk, where keys spread evenly, and in more where they cluster, as they never do among
    /// hashes, or where the entries of one key run on past what a read
    /// takes. More entries of one key than hashes share are refused after
    /// a few reads.
    #[test]
    fn a_lookup_finds_every_entry_of_its_key_in_few_reads() {
        let entry_of = |key: u64, block: u32| {
            let mut entry = [0; ENTRY_BYTES];
            entry[..8].copy_from_slice(&key.to_be_bytes());
            entry[8..12].copy_from_slice(&block.to_le_bytes());
            entry
        };
        let bucket = |entries: &[[u8; ENTRY_BYTES]]| Counted {
            bytes: entries.concat(),
            ..Counted::default()
        };
        let spread = (0..200_000_u64)
            .map(|n| {
                let hash = alloy_primitives::keccak256(n.to_be_bytes());
                entry_of(key_value(&hash[..8]), 0)
            })
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let even = bucket(&spread);
        let most_reads = |kept| {
            let taken = spread.iter().step_by(997).map(|wanted| {
                let before = even.reads.load(std::sync::atomic::Ordering::Relaxed);
                let key = wanted[..8].try_into().expect("key");
                let found = matching(&even, spread.len() as u64, key, kept).expect("read");
                assert_eq!(found, [*wanted]);
                even.reads.load(std::sync::atomic::Ordering::Relaxed) - before
            });
            taken.max()
        };
        assert_eq!(most_reads(Kept::Published), Some(1));
        assert_eq!(most_reads(Kept::OnDisk), Some(2), "of two pages or three");

        // Keys crowded at the low end, and one key held 40 times across the
        // end of a chunk.
        let mut crowded: Vec<_> = (0..53_230_u64).map(|n| entry_of(n, 0)).collect();
        crowded.extend((0..40).map(|block| entry_of(60_000, block)));
        crowded.push(entry_of(u64::MAX - 1, 7));
        let skewed = bucket(&crowded);
        let entries = crowded.len() as u64;
        let both = |file: &Counted, entries: u64, key: [u8; 8]| {
            let [published, on_disk] = [Kept::Published, Kept::OnDisk]
                .map(|kept| matching(file, entries, key, kept).expect("read"));
            assert_eq!(published, on_disk);
            published
        };
        assert!(both(&even, spread.len() as u64, [0xff; 8]).is_empty());
        assert_eq!(
            both(&skewed, entries, 12_345_u64.to_be_bytes()),
            [entry_of(12_345, 0)]
        );
        assert_eq!(
            both(&skewed, entries, 60_000_u64.to_be_bytes()),
            crowded[53_230..53_270]
        );
        assert_eq!(
            both(&skewed, entries, (u64::MAX - 1).to_be_bytes()),
            [entry_of(u64::MAX - 1, 7)]
        );
        assert!(both(&skewed, entries, 55_000_u64.to_be_bytes()).is_empty());
        assert!(both(&bucket(&[]), 0, [0; 8]).is_empty());

        // One key held 300,000 times among keys that spread evenly.
        let key = key_value(&spread[100_000]);
        let mut repeated = spread[..100_000].to_vec();
        repeated.extend((0..300_000).map(|block| entry_of(key, block)));
        repeated.extend(&spread[100_001..]);
        let endless = bucket(&repeated);
        for kept in [Kept::Published, Kept::OnDisk] {
            assert!(matching(&endless, repeated.len() as u64, key.to_be_bytes(), kept).is_err());
            let reads = &endless.reads;
            assert!(reads.swap(0, std::sync::atomic::Ordering::Relaxed) <= 2);
        }
    }

    /// A locator names the segments [`tiers`] gives for its head, four at
    /// most, so a longer one is refused before its segments are read.
    #[test]
    fn a_locator_names_no_more_segments_than_its_levels() {
        let segments = (0..=MAX_SEGMENTS as u64)
            .map(|era| LocatorSegment {
                first_era: era,
                last_era: era,
                buckets: Vec::new(),
                roots: Vec::new(),
                hashes: ReleasePart {
                    name: String::new(),
                    bytes: 0,
                    digest: B256::ZERO,
                },
            })
            .collect();
        let crowded = LocatorManifest {
            format: LOCATOR_FORMAT.to_owned(),
            segments,
        };
        let error = LocatorManifest::parse(&serde_json::to_vec(&crowded).expect("json"))
            .expect_err("five segments are refused");
        assert!(error.contains("5 segments"), "{error}");
    }

    /// A published locator lists each segment with every bucket named by
    /// the segment and its digest, a root for each bucket and the segment's
    /// hashes, which it writes beside the buckets; its manifest parses back,
    /// and is refused once a bucket is named otherwise or too large, a root
    /// is missing, the hashes are not as long as the buckets' or two
    /// segments share an era. A locator whose addition has not finished is
    /// not published.
    #[test]
    fn a_locator_is_published_with_every_bucket_named_by_its_digest() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = alloy_primitives::keccak256(b"block");
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding
            .add(&[
                (1, hash, Vec::new()),
                (400 * BLOCKS_PER_ERA, hash, Vec::new()),
            ])
            .expect("add");
        assert!(locator.manifest().is_err(), "an addition writes");
        adding.finish().expect("finish");
        let manifest = locator.manifest().expect("manifest");
        assert_eq!(
            manifest
                .segments
                .iter()
                .map(|segment| (segment.first_era, segment.last_era))
                .collect::<Vec<_>>(),
            [(0, 319), (320, 383), (384, 399), (400, 400)]
        );
        let held = usize::from(hash[0]);
        let bucket = &manifest.segments[0].buckets[held];
        assert_eq!(bucket.bytes, ENTRY_BYTES as u64);
        assert_eq!(
            bucket.name,
            format!(
                "00000-00319/{held:02x}-{}.loc",
                alloy_primitives::hex::encode(bucket.digest)
            )
        );
        assert!(
            manifest.segments[1]
                .buckets
                .iter()
                .all(|part| part.bytes == 0)
        );
        // One entry is one chunk in one group; an empty bucket has neither.
        let first = &manifest.segments[0];
        assert_eq!((first.roots.len(), first.hashes.bytes), (BUCKETS, 2 * 32));
        assert_eq!(
            first.hashes.name,
            format!(
                "00000-00319/hashes-{}.loc",
                alloy_primitives::hex::encode(first.hashes.digest)
            )
        );
        assert_eq!(
            leani_retro_bal::digest(
                &fs::read(directory.path().join("00000-00319.0").join(HASHES)).expect("hashes")
            ),
            first.hashes.digest
        );
        let bytes = serde_json::to_vec(&manifest).expect("json");
        assert_eq!(LocatorManifest::parse(&bytes), Ok(manifest.clone()));
        let refused = |change: &dyn Fn(&mut LocatorSegment)| {
            let mut changed = manifest.clone();
            change(&mut changed.segments[0]);
            LocatorManifest::parse(&serde_json::to_vec(&changed).expect("json")).is_err()
        };
        assert!(refused(
            &|segment| segment.buckets[0].name = "00.loc".to_owned()
        ));
        assert!(refused(&|segment| {
            segment.roots.pop();
        }));
        assert!(refused(&|segment| segment.hashes.bytes += 32));
        assert!(refused(
            &|segment| segment.hashes.name = "hashes.loc".to_owned()
        ));
        // A bucket past the size a node holds group hashes of, with hashes
        // as long as its own would be.
        let empty = (held + 1) % BUCKETS;
        let (chunks, groups) = hashed(MAX_BUCKET_BYTES + 16);
        assert!(refused(&|segment| {
            segment.buckets[empty].bytes = MAX_BUCKET_BYTES + 16;
            segment.hashes.bytes += (chunks + groups) * 32;
        }));
        assert!(!refused(&|segment| {
            segment.buckets[empty].bytes = MAX_BUCKET_BYTES;
            segment.hashes.bytes += (hashed(MAX_BUCKET_BYTES).0 + hashed(MAX_BUCKET_BYTES).1) * 32;
        }));
        let mut overlapping = manifest.clone();
        overlapping.segments[1].first_era = 319;
        assert!(LocatorManifest::parse(&serde_json::to_vec(&overlapping).expect("json")).is_err());
        // No era follows the last one a number can name: a segment ending
        // there is refused instead of the next one starting over at 0.
        let mut endless = manifest;
        endless.segments[1].last_era = u64::MAX;
        assert!(LocatorManifest::parse(&serde_json::to_vec(&endless).expect("json")).is_err());
        assert_eq!(
            segment_directory(directory.path(), "00320-00383"),
            Some(directory.path().join("00320-00383.0"))
        );
    }

    /// A node checks each range it reads of a published bucket: bytes other
    /// than the released ones are an error, never a hash the locator does
    /// not hold.
    #[test]
    fn a_published_locator_refuses_bytes_other_than_the_released_ones() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = alloy_primitives::keccak256(b"block");
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding.add(&[(1, hash, Vec::new())]).expect("add");
        adding.finish().expect("finish");
        let manifest = locator.manifest().expect("manifest");
        let held = segment_directory(directory.path(), "00000-00000").expect("segment");
        let segment = &manifest.segments[0];
        let served = |tampered: &str| {
            Locator::published(&manifest, |name| {
                let path = match segment.buckets.iter().position(|part| part.name == name) {
                    Some(bucket) => bucket_path(&held, bucket),
                    None => held.join(HASHES),
                };
                let mut bytes = fs::read(path).expect("file");
                if name == tampered {
                    bytes[0] ^= 1;
                }
                let file: Arc<dyn RangeRead> = Arc::new(Counted {
                    bytes,
                    ..Counted::default()
                });
                Ok(file)
            })
            .expect("published")
        };
        assert_eq!(
            served("").locate(&hash).expect("locate"),
            [Located::Block { block: 1 }]
        );
        let bucket = &segment.buckets[usize::from(hash[0])].name;
        assert!(served(bucket).locate(&hash).is_err());
        assert!(served(&segment.hashes.name).locate(&hash).is_err());
    }

    /// A read of a published bucket checks its chunks against the chunk
    /// hashes of the groups it reaches, and those against the bucket's
    /// group hashes, which it reads once; each bucket's hashes lie after
    /// those of the buckets before it. Bytes that fail are forgotten.
    #[test]
    fn a_published_bucket_is_checked_by_the_hashes_of_the_groups_a_read_reaches() {
        use std::sync::atomic::Ordering::Relaxed;

        // 5,000 entries are 2 chunks in 1 group; 300,000 are 74 in 2.
        let entries = |count: u64| -> Vec<u8> {
            (0..count)
                .flat_map(|n| {
                    let mut entry = [0; ENTRY_BYTES];
                    entry[..8].copy_from_slice(&(n * (u64::MAX / count)).to_be_bytes());
                    entry
                })
                .collect()
        };
        let buckets = [entries(5_000), entries(300_000)];
        let hashes: Vec<_> = buckets.iter().map(|bytes| bucket_hashes(bytes)).collect();
        assert_eq!(hashes[1].0.len(), 2 * 32);
        assert_eq!(hashes[1].1.len(), 74 * 32);
        let part = |name: &str, bytes: &[u8]| ReleasePart {
            name: name.to_owned(),
            bytes: bytes.len() as u64,
            digest: leani_retro_bal::digest(bytes),
        };
        let listed: Vec<u8> = hashes
            .iter()
            .flat_map(|(groups, _)| groups.clone())
            .chain(hashes.iter().flat_map(|(_, chunks)| chunks.clone()))
            .collect();
        let manifest = LocatorManifest {
            format: LOCATOR_FORMAT.to_owned(),
            segments: vec![LocatorSegment {
                first_era: 0,
                last_era: 0,
                buckets: vec![part("00", &buckets[0]), part("01", &buckets[1])],
                roots: hashes
                    .iter()
                    .map(|(groups, _)| leani_retro_bal::digest(groups))
                    .collect(),
                hashes: part("hashes", &listed),
            }],
        };
        // The second bucket and the hashes as `flipped` leaves them: the
        // byte at its place in the file of its name is another.
        let served = |flipped: Option<(&str, usize)>| {
            let file = |name: &str, bytes: &[u8]| {
                let mut bytes = bytes.to_vec();
                if let Some((_, at)) = flipped.filter(|(file, _)| *file == name) {
                    bytes[at] ^= 1;
                }
                Arc::new(Counted {
                    bytes,
                    ..Counted::default()
                })
            };
            let (bucket, hashes) = (file("01", &buckets[1]), file("hashes", &listed));
            let locator = Locator::published(&manifest, |name| {
                let file: Arc<dyn RangeRead> = match name {
                    "01" => bucket.clone(),
                    "hashes" => hashes.clone(),
                    _ => Arc::new(Counted::default()),
                };
                Ok(file)
            })
            .expect("published");
            let Buckets::Published(segments) = locator.buckets else {
                unreachable!("published")
            };
            (segments[0][1].1.clone(), bucket, hashes)
        };
        let key = |entry: u64| (entry * (u64::MAX / 300_000)).to_be_bytes();
        let find = |file: &Arc<dyn RangeRead>, entry: u64| {
            matching(&**file, 300_000, key(entry), Kept::Published)
        };

        // The chunks, their group's chunk hashes and, once, the bucket's
        // group hashes.
        let (checked, bucket, read_hashes) = served(None);
        let reads = || (bucket.reads.load(Relaxed), read_hashes.reads.load(Relaxed));
        assert_eq!(find(&checked, 280_000).expect("found").len(), 1);
        assert_eq!(reads(), (1, 2));
        assert_eq!(find(&checked, 10_000).expect("found").len(), 1);
        assert_eq!(reads(), (2, 3));
        let mut beyond = [0; ENTRY_BYTES];
        assert!(checked.read_exact_at(&mut beyond, 300_000 * 16).is_err());

        // Entry 280,000 lies in chunk 68, of the second group; the first
        // bucket's hashes take one group hash and two chunk hashes.
        let chunk_hashes = (1 + 2 + 2) * 32;
        for (file, at, bucket_forgets, hashes_forgets) in [
            ("01", 280_000 * 16, 1, 0),
            ("hashes", chunk_hashes + 68 * 32, 0, 1),
            ("hashes", chunk_hashes + 64 * 32, 0, 1),
            ("hashes", 2 * 32, 0, 1),
        ] {
            let (checked, bucket, hashes) = served(Some((file, at)));
            assert!(find(&checked, 280_000).is_err(), "{file} at {at}");
            assert_eq!(
                (
                    bucket.forgotten.load(Relaxed),
                    hashes.forgotten.load(Relaxed)
                ),
                (bucket_forgets, hashes_forgets),
                "{file} at {at}"
            );
        }
        // Hashes of the first group, or of another bucket, are not this
        // read's.
        for at in [chunk_hashes, 0, 3 * 32] {
            let (checked, _, _) = served(Some(("hashes", at)));
            assert_eq!(find(&checked, 280_000).expect("found").len(), 1, "{at}");
        }
    }

    /// One addition writes to a locator at a time: another is refused
    /// while the first is open, and starts once it is finished.
    #[test]
    fn a_second_addition_waits_for_the_first() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let first = locator.adding(1 << 20).expect("first");
        assert!(
            locator.adding(1 << 20).is_err(),
            "refused while the first writes"
        );
        first.finish().expect("finish");
        locator
            .adding(1 << 20)
            .expect("after the first")
            .finish()
            .expect("finish");
    }

    /// Hashes added past a small memory budget, in runs, onto a segment an
    /// earlier addition wrote, end as one bucket per first byte holding
    /// the sorted entries of both, byte for byte, and the runs are gone.
    #[test]
    fn additions_in_runs_merge_into_sorted_buckets() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = Locator::open(directory.path());
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let blocks: Vec<(u64, B256, Vec<B256>)> = (0..400_u64)
            .map(|number| {
                (
                    number,
                    hash(number),
                    (0..number % 7)
                        .map(|tx| hash(100_000 + number * 10 + tx))
                        .collect(),
                )
            })
            .collect();
        for (part, run_bytes) in [
            (&blocks[..150], 1 << 20),
            (&blocks[150..], 64 * ENTRY_BYTES),
        ] {
            let mut adding = locator.adding(run_bytes).expect("adding");
            for chunk in part.chunks(16) {
                adding.add(chunk).expect("add");
            }
            adding.finish().expect("finish");
        }
        let mut expected = vec![Vec::new(); BUCKETS];
        for (number, block, transactions) in &blocks {
            expected[usize::from(block[0])].push(entry(block, *number, 0, BLOCK).expect("entry"));
            for (position, transaction) in transactions.iter().enumerate() {
                let position = u16::try_from(position).expect("position");
                expected[usize::from(transaction[0])]
                    .push(entry(transaction, *number, position, TRANSACTION).expect("entry"));
            }
        }
        let written = table(directory.path());
        for (bucket, mut entries) in expected.into_iter().enumerate() {
            entries.sort_unstable();
            assert_eq!(written[bucket], entries.concat(), "bucket {bucket:02x}");
        }
        let left: Vec<_> = fs::read_dir(directory.path())
            .expect("directory")
            .map(|entry| entry.expect("entry").file_name())
            .filter(|name| name != ".adding")
            .collect();
        assert_eq!(left, ["00000-00000.1"], "the segment alone is left");
    }

    /// A locator of `count` blocks, each with a few transactions, written by
    /// one addition in `directory`.
    fn written(directory: &Path, count: u64) -> Locator {
        let locator = Locator::open(directory);
        let hash = |seed: u64| alloy_primitives::keccak256(seed.to_be_bytes());
        let blocks: Vec<_> = (0..count)
            .map(|number| {
                (
                    number,
                    hash(number),
                    (0..number % 3)
                        .map(|tx| hash(10_000 + number * 10 + tx))
                        .collect(),
                )
            })
            .collect();
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding.add(&blocks).expect("add");
        adding.finish().expect("finish");
        locator
    }

    /// The directory of the first segment `directory` holds, and a bucket
    /// of it with at least two entries.
    fn crowded_bucket(directory: &Path) -> (PathBuf, usize) {
        let segment = live(&segments(directory).expect("segments")).remove(0).path;
        let bucket = crowded_bucket_in(&segment);
        (segment, bucket)
    }

    /// The directory of the newest segment `directory` holds.
    fn newest_segment(directory: &Path) -> PathBuf {
        live(&segments(directory).expect("segments"))
            .pop()
            .expect("a segment")
            .path
    }

    /// A bucket of the segment in `segment` with at least two entries.
    fn crowded_bucket_in(segment: &Path) -> usize {
        (0..BUCKETS)
            .find(|bucket| {
                fs::metadata(bucket_path(segment, *bucket))
                    .is_ok_and(|metadata| metadata.len() >= 2 * ENTRY_BYTES as u64)
            })
            .expect("a bucket of two entries")
    }

    /// A locator a publisher may sign verifies.
    #[test]
    fn a_sound_locator_verifies() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = written(directory.path(), 600);
        locator.verify().expect("a sound locator");
        locator.manifest().expect("the hashes are written");
        locator.verify().expect("a sound locator with its hashes");
    }

    /// A bucket cut within an entry is refused, named by its bucket.
    #[test]
    fn a_truncated_bucket_fails_verification() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = written(directory.path(), 600);
        let (segment, bucket) = crowded_bucket(directory.path());
        let file = fs::OpenOptions::new()
            .write(true)
            .open(bucket_path(&segment, bucket))
            .expect("bucket");
        let length = file.metadata().expect("metadata").len();
        file.set_len(length - 5).expect("truncate");
        let error = locator
            .verify()
            .expect_err("a truncated bucket")
            .to_string();
        assert!(error.contains(&format!("bucket {bucket:02x}")), "{error}");
        assert!(error.contains("whole entries"), "{error}");
    }

    /// Two entries of a bucket in the wrong order are refused.
    #[test]
    fn a_bucket_with_entries_out_of_order_fails_verification() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = written(directory.path(), 600);
        let (segment, bucket) = crowded_bucket(directory.path());
        let path = bucket_path(&segment, bucket);
        let mut bytes = fs::read(&path).expect("bucket");
        let (first, second) = bytes.split_at_mut(ENTRY_BYTES);
        first.swap_with_slice(&mut second[..ENTRY_BYTES]);
        fs::write(&path, &bytes).expect("write");
        let error = locator
            .verify()
            .expect_err("entries out of order")
            .to_string();
        assert!(error.contains(&format!("bucket {bucket:02x}")), "{error}");
        assert!(error.contains("out of order"), "{error}");
    }

    /// A segment's hashes file that does not hold its buckets' hashes is
    /// refused.
    #[test]
    fn a_hashes_file_that_does_not_match_fails_verification() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = written(directory.path(), 600);
        locator.manifest().expect("the hashes are written");
        let (segment, _) = crowded_bucket(directory.path());
        let path = segment.join(HASHES);
        let mut bytes = fs::read(&path).expect("hashes");
        bytes[0] ^= 1;
        fs::write(&path, &bytes).expect("write");
        let error = locator
            .verify()
            .expect_err("hashes that do not match")
            .to_string();
        assert!(error.contains("does not match"), "{error}");
    }

    /// A manifest refuses a newest segment whose bucket is cut within an
    /// entry, named by its bucket, and writes no hashes file for any segment.
    #[test]
    fn a_truncated_bucket_of_the_newest_segment_fails_the_manifest() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = written(directory.path(), 600);
        let segment = newest_segment(directory.path());
        let bucket = crowded_bucket_in(&segment);
        let file = fs::OpenOptions::new()
            .write(true)
            .open(bucket_path(&segment, bucket))
            .expect("bucket");
        let length = file.metadata().expect("metadata").len();
        file.set_len(length - 5).expect("truncate");
        let error = locator
            .manifest()
            .expect_err("a truncated bucket")
            .to_string();
        assert!(
            error.contains(&format!("bucket {bucket:02x} of segment")),
            "{error}"
        );
        assert!(error.contains("whole entries"), "{error}");
        for segment in live(&segments(directory.path()).expect("segments")) {
            assert!(
                !segment.path.join(HASHES).exists(),
                "no hashes were written"
            );
        }
    }

    /// A manifest refuses a newest segment with two entries of a bucket in
    /// the wrong order, named by its bucket.
    #[test]
    fn a_bucket_of_the_newest_segment_out_of_order_fails_the_manifest() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = written(directory.path(), 600);
        let segment = newest_segment(directory.path());
        let bucket = crowded_bucket_in(&segment);
        let path = bucket_path(&segment, bucket);
        let mut bytes = fs::read(&path).expect("bucket");
        let (first, second) = bytes.split_at_mut(ENTRY_BYTES);
        first.swap_with_slice(&mut second[..ENTRY_BYTES]);
        fs::write(&path, &bytes).expect("write");
        let error = locator
            .manifest()
            .expect_err("entries out of order")
            .to_string();
        assert!(
            error.contains(&format!("bucket {bucket:02x} of segment")),
            "{error}"
        );
        assert!(error.contains("out of order"), "{error}");
    }
}
