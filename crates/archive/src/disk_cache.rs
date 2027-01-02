//! A directory that keeps the byte ranges a node read from a remote archive,
//! within a size, so a restart or a later read takes them from disk instead
//! of the network. A range is a file named by its archive file's root and
//! its offset and length, which never change for that root. Reads check
//! what they take from here against the file's root as they check what the
//! server sends, and a range that fails is dropped and fetched again. Values
//! the node keeps whole under keys of its own, such as the blocks a history
//! source sent, share the size. Once the directory passes its size, the
//! least recently used ranges go first.
//!
//! A file a node keeps asking ranges of is fetched whole on a thread of its
//! own and its ranges then read from that copy: a filter file that many
//! keys' reads cross costs a request per read otherwise. Whole files are
//! checked, counted and dropped as ranges are.
//!
//! The ranges of a pack are far smaller, so those of each [`PART_BYTES`] of
//! it share a file, a [`Part`], which is counted and dropped as one range.

mod part;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::Write as _,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
};

use alloy_primitives::B256;
use leani_retro_bal::RangeRead;

use self::part::{HEADER_BYTES, PART_BYTES, Part};
use crate::STOP_CHECK;

/// The bytes of a file fetched in ranges before it is fetched whole: about
/// what 250 keys' reads take of one era's filters, so a wallet's reads leave
/// a file in ranges and an indexer's fetch it.
const WHOLE_AFTER_BYTES: u64 = 1 << 20;
/// The largest file fetched whole: an era's filters are, a period's are not.
const WHOLE_MAX_BYTES: u64 = 64 << 20;
/// The bytes of a whole file asked at once, each within a request's timeout
/// on a slow line.
const WHOLE_PART_BYTES: u64 = 4 << 20;
/// The name of a file's whole copy in the directory of its ranges.
const WHOLE: &str = "whole";
/// What the name of a pack's part starts with, before its number.
const PART: &str = "part-";
/// The ranges of parts listed in memory at once, some forty bytes each: past
/// them the parts no read is at are listed again when a read needs them.
const LISTED_RANGES: usize = 1 << 20;

/// The ranges kept on disk, and which to drop first.
#[derive(Debug)]
pub struct DiskCache {
    directory: PathBuf,
    max_bytes: u64,
    index: Mutex<Index>,
    /// Whether a file is being fetched whole.
    fetching_whole: std::sync::atomic::AtomicBool,
    /// Where ranges asked for ahead go to be written, once one was.
    writer: std::sync::OnceLock<std::sync::mpsc::SyncSender<Keep>>,
}

#[derive(Debug, Default)]
struct Index {
    /// Each range's size and when it was last used.
    ranges: HashMap<PathBuf, (u64, u64)>,
    /// Unpinned ranges by when they were last used, the least recent first.
    order: BTreeMap<u64, PathBuf>,
    /// Pinned ranges, protected from eviction while unpinned ranges exist.
    pinned: HashSet<PathBuf>,
    /// Pinned ranges by when they were last used, only evicted if pinned
    /// ranges alone exceed `max_bytes`.
    pinned_order: BTreeMap<u64, PathBuf>,
    /// Dropped ranges whose files could not be removed: they still take
    /// their bytes on disk, counted until a later trim removes them.
    stuck: Vec<(PathBuf, u64)>,
    /// The bytes of the kept ranges, those being written and the stuck
    /// ones: what the cache takes on disk at most.
    bytes: u64,
    /// The bytes of the kept pinned ranges.
    pinned_bytes: u64,
    /// The bytes of the files kept whole, which take at most half the size.
    whole_bytes: u64,
    /// The bytes fetched in ranges of each file not kept whole, by the
    /// directory of its ranges.
    fetched: HashMap<PathBuf, u64>,
    clock: u64,
    /// The kept parts of packs whose ranges are listed in memory.
    parts: HashMap<PathBuf, Arc<Mutex<Part>>>,
    /// The ranges listed there, or more.
    listed: usize,
}

/// Whether `path` names a file's whole copy.
fn is_whole(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name == WHOLE)
}

impl Index {
    fn touch(&mut self, path: &Path, size: u64, pin: bool) {
        self.clock += 1;
        let clock = self.clock;
        let was_pinned = self.pinned.contains(path);
        let is_pinned = pin || was_pinned;
        if let Some((old_size, used)) = self.ranges.insert(path.to_owned(), (size, clock)) {
            if was_pinned {
                self.pinned_order.remove(&used);
                self.pinned_bytes -= old_size;
            } else {
                self.order.remove(&used);
            }
            self.uncount(path, old_size);
        }
        if is_pinned {
            self.pinned.insert(path.to_owned());
            self.pinned_order.insert(clock, path.to_owned());
            self.pinned_bytes += size;
        } else {
            self.order.insert(clock, path.to_owned());
        }
        self.bytes += size;
        if is_whole(path) {
            self.whole_bytes += size;
        }
    }

    /// Stop counting the range at `path`; its size, if it was kept.
    fn remove(&mut self, path: &Path) -> Option<u64> {
        let (size, used) = self.ranges.remove(path)?;
        self.parts.remove(path);
        if self.pinned.remove(path) {
            self.pinned_order.remove(&used);
            self.pinned_bytes -= size;
        } else {
            self.order.remove(&used);
        }
        self.uncount(path, size);
        Some(size)
    }

    /// Leave the range at `path` to eviction as an unpinned one is.
    fn unpin(&mut self, path: &Path) {
        if self.pinned.remove(path)
            && let Some(&(size, used)) = self.ranges.get(path)
        {
            self.pinned_order.remove(&used);
            self.pinned_bytes -= size;
            self.order.insert(used, path.to_owned());
        }
    }

    fn uncount(&mut self, path: &Path, size: u64) {
        self.bytes -= size;
        if is_whole(path) {
            self.whole_bytes -= size;
        }
    }

    /// Count `ranges` more listed in memory, making room for them first.
    fn list(&mut self, ranges: usize) {
        if self.listed + ranges > LISTED_RANGES {
            // A part in use may have a write on its way that its file does
            // not tell of yet.
            self.parts.retain(|_, part| Arc::strong_count(part) > 1);
            self.listed = 0;
        }
        self.listed += ranges;
    }

    /// Remove the file of a dropped range of `size` bytes, or keep it
    /// counted as stuck while it stays on disk. Its directory goes with its
    /// last range, so the cache holds no more directories than ranges.
    fn unlink(&mut self, path: PathBuf, size: u64) {
        match fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                self.bytes += size;
                self.stuck.push((path, size));
            }
            _ => {
                if let Some(directory) = path.parent() {
                    // Fails while the directory holds another range.
                    if fs::remove_dir(directory).is_ok() {
                        self.fetched.remove(directory);
                    }
                }
            }
        }
    }
}

impl DiskCache {
    /// The cache in `directory`, created if missing, keeping at most
    /// `max_bytes` of ranges. Ranges a former run kept count against the
    /// size, the oldest written first to go.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory cannot be created or read.
    pub fn open(directory: &Path, max_bytes: u64) -> std::io::Result<Arc<Self>> {
        fs::create_dir_all(directory)?;
        let mut kept = Vec::new();
        // Only what a cache writes is the cache's: a directory per root, in
        // hex, of ranges named by offset and length; anything else stays.
        for file in fs::read_dir(directory)? {
            let file = file?;
            let root = file.file_name();
            if !file.file_type()?.is_dir()
                || !root.to_str().is_some_and(|root| {
                    root.len() == 64 && root.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
            {
                continue;
            }
            for range in fs::read_dir(file.path())? {
                let range = range?;
                let name = range.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                let (stem, partial) = match name.strip_suffix(".partial") {
                    Some(stem) => (stem, true),
                    None => (name, false),
                };
                let is_number =
                    |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
                let ours = stem == WHOLE
                    || stem.strip_prefix(PART).is_some_and(is_number)
                    || stem
                        .split_once('-')
                        .is_some_and(|(offset, length)| is_number(offset) && is_number(length));
                let metadata = range.metadata()?;
                if !ours || !metadata.is_file() {
                    continue;
                }
                if partial {
                    // A write that a stop interrupted.
                    let _ = fs::remove_file(range.path());
                    continue;
                }
                kept.push((metadata.modified()?, range.path(), metadata.len()));
            }
            // Fails unless a former run left the directory empty.
            let _ = fs::remove_dir(file.path());
        }
        kept.sort();
        let mut index = Index::default();
        for (_, path, size) in kept {
            index.touch(&path, size, false);
        }
        let cache = Arc::new(Self {
            directory: directory.to_owned(),
            max_bytes,
            index: Mutex::new(index),
            fetching_whole: std::sync::atomic::AtomicBool::new(false),
            writer: std::sync::OnceLock::new(),
        });
        cache.trim();
        Ok(cache)
    }

    /// `file`, the archive file whose root is `root`, read through the cache.
    #[must_use]
    pub fn wrap(self: &Arc<Self>, root: B256, file: Arc<dyn RangeRead>) -> Arc<dyn RangeRead> {
        Arc::new(self.cached(root, file, false))
    }

    /// `file`, the pack whose root is `root`, read through the cache, which
    /// keeps its ranges in parts.
    #[must_use]
    pub fn wrap_pack(self: &Arc<Self>, root: B256, file: Arc<dyn RangeRead>) -> Arc<dyn RangeRead> {
        Arc::new(self.cached(root, file, true))
    }

    fn cached(self: &Arc<Self>, root: B256, file: Arc<dyn RangeRead>, in_parts: bool) -> Cached {
        let directory = self.directory.join(format!("{root:x}"));
        Cached {
            file,
            disk: Some(Arc::new(Copies {
                whole: directory.join(WHOLE),
                whole_file: std::sync::RwLock::new(None),
                directory,
                in_parts,
                cache: self.clone(),
            })),
            asked: Arc::default(),
        }
    }

    /// Whether the range at `path` is kept, which counts as a use of it.
    fn used(&self, path: &Path) -> bool {
        let mut index = self.lock();
        let Some((size, _)) = index.ranges.get(path).copied() else {
            return false;
        };
        index.touch(path, size, crate::is_pinning());
        true
    }

    /// Count `bytes` of `file` fetched as a range into `directory`, and
    /// fetch the file whole on a thread of its own once it was read much in
    /// ranges, is small enough, and leaves whole files within half the
    /// cache: one file at a time, so the fetches leave the line to the reads
    /// that wait on it. A file that is not fetched now is tried again on a
    /// later read of a range of it.
    fn fetched(self: &Arc<Self>, directory: &Path, file: &Arc<dyn RangeRead>, bytes: usize) {
        use std::sync::atomic::Ordering;

        let Ok(size) = file.size() else {
            return;
        };
        if size > WHOLE_MAX_BYTES {
            return;
        }
        {
            let mut index = self.lock();
            let fetched = index.fetched.entry(directory.to_owned()).or_default();
            *fetched += bytes as u64;
            if *fetched < WHOLE_AFTER_BYTES || index.whole_bytes + size > self.max_bytes / 2 {
                return;
            }
        }
        if self.fetching_whole.swap(true, Ordering::AcqRel) {
            return;
        }
        let (cache, directory, file) = (self.clone(), directory.to_owned(), file.clone());
        let spawned = std::thread::Builder::new()
            .name("archive-whole-file".to_owned())
            .spawn(move || {
                let kept = cache.fetch_whole(&directory, file.as_ref(), size);
                let mut index = cache.lock();
                if kept.is_ok() {
                    index.fetched.remove(&directory);
                } else {
                    // As much is read in ranges again before the next try.
                    index.fetched.insert(directory, 0);
                }
                drop(index);
                cache.fetching_whole.store(false, Ordering::Release);
            });
        if spawned.is_err() {
            self.fetching_whole.store(false, Ordering::Release);
        }
    }

    /// Fetch the `size` bytes of `file` into the whole copy in `directory`,
    /// counted before they are written as a range is, and drop the ranges
    /// it replaces.
    fn fetch_whole(
        &self,
        directory: &Path,
        file: &dyn RangeRead,
        size: u64,
    ) -> std::io::Result<()> {
        let path = directory.join(WHOLE);
        let partial = path.with_extension("partial");
        self.lock().touch(&partial, size, false);
        self.trim();
        let written = (|| {
            fs::create_dir_all(directory)?;
            let mut copy = fs::File::create(&partial)?;
            let mut part = vec![0; usize::try_from(WHOLE_PART_BYTES.min(size)).unwrap_or(0)];
            let mut at = 0;
            while at < size {
                let take = usize::try_from(WHOLE_PART_BYTES.min(size - at)).unwrap_or(0);
                file.read_exact_at(&mut part[..take], at)?;
                copy.write_all(&part[..take])?;
                at += take as u64;
            }
            drop(copy);
            fs::rename(&partial, &path)
        })();
        let mut index = self.lock();
        // A trim that dropped the count made room with the file.
        let counted = index.remove(&partial).is_some();
        if written.is_err() || !counted {
            let _ = fs::remove_file(&partial);
            if written.is_ok() {
                let _ = fs::remove_file(&path);
            }
            return written.and(Err(std::io::Error::other("the cache has no room")));
        }
        index.touch(&path, size, false);
        drop(index);
        for entry in fs::read_dir(directory).into_iter().flatten().flatten() {
            if entry.path() != path {
                self.forget(&entry.path());
            }
        }
        Ok(())
    }

    /// The value [`Self::keep_whole`] kept under `key`; `None` when none is.
    #[must_use]
    pub fn whole(&self, key: B256) -> Option<Vec<u8>> {
        let (path, length) = fs::read_dir(self.directory.join(format!("{key:x}")))
            .ok()?
            .filter_map(Result::ok)
            .find_map(|entry| {
                let length = entry
                    .file_name()
                    .to_str()?
                    .strip_prefix("0-")?
                    .parse()
                    .ok()?;
                Some((entry.path(), length))
            })?;
        self.get(&path, length)
    }

    /// Keep `bytes` whole under `key`, in place of the value kept there
    /// before: a value of the node's own, such as a block a history source
    /// sent, which counts against the size and goes least recently used
    /// first, as the ranges do.
    pub fn keep_whole(&self, key: B256, bytes: &[u8]) {
        let directory = self.directory.join(format!("{key:x}"));
        let path = directory.join(format!("0-{}", bytes.len()));
        for entry in fs::read_dir(&directory).into_iter().flatten().flatten() {
            if entry.path() != path {
                self.forget(&entry.path());
            }
        }
        self.put(&path, bytes, crate::is_pinning(), None);
    }

    /// The bytes kept at `path`, when they are kept and `length` long.
    fn get(&self, path: &Path, length: usize) -> Option<Vec<u8>> {
        let bytes = fs::read(path).ok()?;
        let mut index = self.lock();
        if bytes.len() != length || !index.ranges.contains_key(path) {
            return None;
        }
        index.touch(path, length as u64, crate::is_pinning());
        Some(bytes)
    }

    /// Keep `bytes` at `path`, its size counted before it is written and
    /// room made for it by dropping the least recently used ranges, so the
    /// cache stays within its size on disk while writes go on. A range that
    /// cannot be written is not kept, and one another writer is at is left
    /// to that writer, which writes the same bytes.
    fn put(&self, path: &Path, bytes: &[u8], pin: bool, answer: Option<&Answer>) {
        let size = bytes.len() as u64;
        if size > self.max_bytes {
            return;
        }
        {
            let mut index = self.lock();
            if answer.is_some_and(|answer| !answer.holds()) {
                return;
            }
            index.touch(path, size, pin);
        }
        self.trim();
        let partial = path.with_extension("partial");
        let created = path
            .parent()
            .map_or(Ok(()), fs::create_dir_all)
            .and_then(|()| fs::File::create_new(&partial));
        if matches!(&created, Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists) {
            return;
        }
        let written = created
            .and_then(|mut file| file.write_all(bytes))
            .and_then(|()| {
                // A waiter may reject the bytes during the write. Serialize
                // just the rename with invalidation of this answer.
                let state = answer.map(Answer::come);
                if matches!(state.as_deref(), Some(Come::Forgotten)) {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                fs::rename(&partial, path)
            });
        let mut index = self.lock();
        if written.is_err() {
            let _ = fs::remove_file(&partial);
            // A replacement may have finished before we got the partial file.
            if answer.is_none_or(Answer::holds) || !path.is_file() {
                let _ = index.remove(path);
            }
        } else if !index.ranges.contains_key(path) {
            // A trim dropped it to make room while it was written.
            index.unlink(path.to_owned(), size);
        }
    }

    /// The part kept at `path`, if any, its ranges listed from its file
    /// unless they are in memory.
    fn part(&self, path: &Path) -> Option<Arc<Mutex<Part>>> {
        {
            let index = self.lock();
            if !index.ranges.contains_key(path) {
                return None;
            }
            if let Some(part) = index.parts.get(path) {
                return Some(part.clone());
            }
        }
        let read = Part::read(path);
        let mut index = self.lock();
        if !index.ranges.contains_key(path) {
            return None;
        }
        index.list(read.len());
        let part = index.parts.entry(path.to_owned());
        Some(part.or_insert_with(|| Arc::new(Mutex::new(read))).clone())
    }

    /// Keep `bytes`, those at `at` of a pack's part, in the part at `path`,
    /// counted and given room as [`Self::put`] does.
    fn put_in_part(&self, path: &Path, at: u32, bytes: &[u8], pin: bool, answer: Option<&Answer>) {
        let size = (HEADER_BYTES + bytes.len()) as u64;
        let Ok(length) = u32::try_from(bytes.len()) else {
            return;
        };
        if size > self.max_bytes {
            return;
        }
        let part = self.part(path).unwrap_or_else(|| {
            let mut index = self.lock();
            index.touch(path, 0, pin);
            index.parts.entry(path.to_owned()).or_default().clone()
        });
        let mut part = part.lock().unwrap_or_else(PoisonError::into_inner);
        if part.find(at, length).is_some() || answer.is_some_and(|answer| !answer.holds()) {
            return;
        }
        {
            let mut index = self.lock();
            index.touch(path, part.bytes() + size, pin);
            index.list(1);
        }
        self.trim();
        let written = path
            .parent()
            .map_or(Ok(()), fs::create_dir_all)
            .and_then(|()| part.keep(path, at, bytes));
        let mut index = self.lock();
        if written.is_err() {
            if let Some(size) = index.remove(path) {
                index.unlink(path.to_owned(), size);
            }
        } else if !index.ranges.contains_key(path) {
            // A trim dropped it to make room while it was written.
            index.unlink(path.to_owned(), part.bytes());
        }
    }

    /// Drop the range kept at `path`, if any.
    fn forget(&self, path: &Path) {
        let mut index = self.lock();
        if let Some(size) = index.remove(path) {
            index.unlink(path.to_owned(), size);
        }
    }

    /// Leave what the cache keeps pinned of the files with `roots` to
    /// eviction, the least recently used first, as it leaves what was read
    /// without a pin.
    pub(crate) fn unpin(&self, roots: &HashSet<B256>) {
        let directories: HashSet<PathBuf> = roots
            .iter()
            .map(|root| self.directory.join(format!("{root:x}")))
            .collect();
        let mut index = self.lock();
        let ranges: Vec<PathBuf> = index
            .pinned
            .iter()
            .filter(|range| {
                range
                    .parent()
                    .is_some_and(|directory| directories.contains(directory))
            })
            .cloned()
            .collect();
        for range in ranges {
            index.unpin(&range);
        }
    }

    /// Drop the least recently used ranges until the cache fits its size,
    /// first trying again to remove the files a trim could not.
    fn trim(&self) {
        let mut index = self.lock();
        let stuck = std::mem::take(&mut index.stuck);
        for (path, size) in stuck {
            index.bytes -= size;
            index.unlink(path, size);
        }
        while index.bytes > self.max_bytes {
            // Always evict unpinned ranges first; only evict pinned ranges if
            // pinned data alone exceeds the hard `max_bytes` disk budget.
            let next = index
                .order
                .pop_first()
                .or_else(|| index.pinned_order.pop_first());
            let Some((_, path)) = next else {
                break;
            };
            if let Some(size) = index.remove(&path) {
                index.unlink(path, size);
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Index> {
        self.index.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Where the bytes of ranges asked for ahead go to be kept: a thread
    /// of the cache's writes them, so the thread an answer comes on waits
    /// for no disk. The thread ends with the cache.
    fn writer(&self) -> std::sync::mpsc::SyncSender<Keep> {
        self.writer
            .get_or_init(|| {
                let (writer, kept) = std::sync::mpsc::sync_channel::<Keep>(KEEP_LATER);
                // Without the thread nothing takes the bytes, and the
                // ranges are asked for again.
                let _ = std::thread::Builder::new()
                    .name("archive-cache-writer".to_owned())
                    .spawn(move || {
                        for keep in kept {
                            let answer = &keep.answering.answer;
                            if answer.holds() {
                                let (offset, bytes) = (keep.offset, &keep.bytes);
                                keep.disk.keep(offset, bytes, keep.pin, answer);
                                keep.disk.fetched(&keep.file, bytes.len());
                            }
                        }
                    });
                writer
            })
            .clone()
    }

    /// The bytes the cache keeps.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }

    /// Maximum bytes the cache may hold on disk.
    #[must_use]
    pub const fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// The bytes currently protected by contract pins.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.lock().pinned_bytes
    }

    /// Number of cached ranges currently marked pinned.
    #[cfg(test)]
    fn pinned_count(&self) -> usize {
        self.lock().pinned.len()
    }
}

/// Concurrent reads of the same range share a request, even on a node
/// that keeps no copies on disk.
#[derive(Debug)]
pub(super) struct Cached {
    file: Arc<dyn RangeRead>,
    disk: Option<Arc<Copies>>,
    asked: Arc<Mutex<Asked>>,
}

#[derive(Debug)]
struct Copies {
    /// The directory of the file's ranges, named by its root.
    directory: PathBuf,
    /// Where the file's whole copy is kept, once it is.
    whole: PathBuf,
    /// The whole copy, open while it is kept.
    whole_file: std::sync::RwLock<Option<Arc<fs::File>>>,
    /// Whether the ranges are kept in parts, and the file never whole: a
    /// pack's.
    in_parts: bool,
    cache: Arc<DiskCache>,
}

type Asked = HashMap<(u64, usize), Arc<Answer>>;

/// Ranges asked for ahead that wait to be written to disk at most. One past
/// them is not kept, and a later read asks for it again.
const KEEP_LATER: usize = 1_024;

/// The answer to a range asked for ahead, for the reads that wait for it.
#[derive(Debug, Default)]
struct Answer {
    come: Mutex<Come>,
    told: std::sync::Condvar,
}

/// What came of a range asked for ahead.
#[derive(Debug, Default)]
enum Come {
    #[default]
    NotYet,
    Bytes(Arc<Vec<u8>>),
    Failed(Arc<std::io::Error>),
    /// The request ended without a result. A waiter may take it over.
    Abandoned,
    /// A read invalidated the bytes. The old request may still complete.
    Forgotten,
}

impl Answer {
    fn come(&self) -> std::sync::MutexGuard<'_, Come> {
        self.come.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Tell the waiting reads what `come`, unless they were told before.
    fn tell(&self, come: Come) {
        let mut told = self.come();
        if matches!(*told, Come::NotYet) {
            *told = come;
        }
        drop(told);
        self.told.notify_all();
    }

    fn wait(&self) -> std::io::Result<Option<Arc<Vec<u8>>>> {
        let mut come = self.come();
        loop {
            crate::Stop::check_current().map_err(std::io::Error::other)?;
            match &*come {
                Come::Bytes(bytes) => return Ok(Some(bytes.clone())),
                Come::Failed(error) => {
                    return Err(std::io::Error::new(error.kind(), error.clone()));
                }
                Come::Abandoned | Come::Forgotten => return Ok(None),
                Come::NotYet => {}
            }
            come = self
                .told
                .wait_timeout(come, STOP_CHECK)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Whether the bytes came and no read forgot them since.
    fn holds(&self) -> bool {
        matches!(&*self.come(), Come::Bytes(_))
    }

    fn receive(&self, buffer: &mut [u8]) -> std::io::Result<bool> {
        let Some(bytes) = self.wait()? else {
            return Ok(false);
        };
        if bytes.len() != buffer.len() {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        buffer.copy_from_slice(&bytes);
        Ok(true)
    }
}

/// Lists a range as asked for ahead until dropped, which tells the reads
/// that still wait that no bytes will come: once the bytes are kept, or
/// the request failed or was given up.
struct Answering {
    asked: Option<Arc<Mutex<Asked>>>,
    range: (u64, usize),
    answer: Arc<Answer>,
}

impl Answering {
    fn fail(&mut self, error: Arc<std::io::Error>) {
        self.unlist();
        self.answer.tell(Come::Failed(error));
    }

    fn unlist(&mut self) {
        let Some(list) = self.asked.take() else {
            return;
        };
        let mut asked = list.lock().unwrap_or_else(PoisonError::into_inner);
        // A read that forgot the range may have asked for it again since.
        if asked
            .get(&self.range)
            .is_some_and(|answer| Arc::ptr_eq(answer, &self.answer))
        {
            asked.remove(&self.range);
        }
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        self.unlist();
        self.answer.tell(Come::Abandoned);
    }
}

/// The bytes of a range asked for ahead, on their way to disk. The range
/// stays listed, and its reads take these bytes, until they are kept.
struct Keep {
    disk: Arc<Copies>,
    file: Arc<dyn RangeRead>,
    offset: u64,
    bytes: Arc<Vec<u8>>,
    pin: bool,
    answering: Answering,
}

impl Copies {
    fn range(&self, offset: u64, length: usize) -> PathBuf {
        self.directory.join(format!("{offset}-{length}"))
    }

    /// The parts that may hold what is at `offset`, and where in each it
    /// would be: the part it is in, and the one before, whose last range may
    /// go on past its end.
    fn parts(&self, offset: u64) -> impl Iterator<Item = (PathBuf, u32)> {
        let own = offset / PART_BYTES;
        [Some(own), own.checked_sub(1)]
            .into_iter()
            .flatten()
            .filter_map(move |part| {
                let at = u32::try_from(offset - part * PART_BYTES).ok()?;
                Some((self.directory.join(format!("{PART}{part}")), at))
            })
    }

    /// The part that keeps the range, and where in its file; its use is
    /// counted.
    fn in_part(&self, offset: u64, length: usize) -> Option<(PathBuf, u64)> {
        let length = u32::try_from(length).ok()?;
        self.parts(offset).find_map(|(path, at)| {
            let part = self.cache.part(&path)?;
            let part = part.lock().unwrap_or_else(PoisonError::into_inner);
            let position = part.find(at, length)?;
            drop(part);
            self.cache.used(&path).then_some((path, position))
        })
    }

    /// Whether the range is kept, which counts as a use of it.
    fn holds(&self, offset: u64, length: usize) -> bool {
        if self.in_parts {
            return self.in_part(offset, length).is_some();
        }
        self.cache.used(&self.range(offset, length))
    }

    /// The bytes kept of the range, which counts as a use of it.
    fn get(&self, offset: u64, length: usize) -> Option<Vec<u8>> {
        if !self.in_parts {
            return self.cache.get(&self.range(offset, length), length);
        }
        let (path, position) = self.in_part(offset, length)?;
        let mut bytes = vec![0; length];
        let file = fs::File::open(path).ok()?;
        file.read_exact_at(&mut bytes, position).ok()?;
        Some(bytes)
    }

    /// Keep `bytes`, those at `offset`, unless `answer`, which brought them,
    /// holds no more.
    fn keep(&self, offset: u64, bytes: &[u8], pin: bool, answer: &Answer) {
        if !self.in_parts {
            let path = self.range(offset, bytes.len());
            self.cache.put(&path, bytes, pin, Some(answer));
        } else if let Some((path, at)) = self.parts(offset).next() {
            self.cache.put_in_part(&path, at, bytes, pin, Some(answer));
        }
    }

    /// Count `bytes` of `file` as fetched, as [`DiskCache::fetched`] does.
    fn fetched(&self, file: &Arc<dyn RangeRead>, bytes: usize) {
        if !self.in_parts {
            self.cache.fetched(&self.directory, file, bytes);
        }
    }

    /// Drop what may hold the range.
    fn forget(&self, offset: u64, length: usize) {
        if self.in_parts {
            for (path, _) in self.parts(offset) {
                self.cache.forget(&path);
            }
            return;
        }
        self.cache.forget(&self.range(offset, length));
        // The whole copy may be where the bytes came from.
        self.cache.forget(&self.whole);
        self.drop_whole();
    }

    /// Fill `buffer` from the file's whole copy; `false` when none is kept.
    /// A copy that does not read is dropped.
    fn read_whole(&self, buffer: &mut [u8], offset: u64) -> bool {
        if self.in_parts {
            return false;
        }
        if !self.cache.used(&self.whole) {
            self.drop_whole();
            return false;
        }
        let open = self
            .whole_file
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let copy = open.or_else(|| {
            let copy = fs::File::open(&self.whole).map(Arc::new).ok()?;
            *self
                .whole_file
                .write()
                .unwrap_or_else(PoisonError::into_inner) = Some(copy.clone());
            Some(copy)
        });
        let read = copy.is_some_and(|copy| copy.read_exact_at(buffer, offset).is_ok());
        if !read {
            self.cache.forget(&self.whole);
            self.drop_whole();
        }
        read
    }

    /// Close the whole copy, which the cache dropped.
    fn drop_whole(&self) {
        let open = self
            .whole_file
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some();
        if open {
            *self
                .whole_file
                .write()
                .unwrap_or_else(PoisonError::into_inner) = None;
        }
    }
}

impl Cached {
    pub(super) fn transient(file: Arc<dyn RangeRead>) -> Self {
        Self {
            file,
            disk: None,
            asked: Arc::default(),
        }
    }

    fn start(&self, range: (u64, usize)) -> Result<Answering, Arc<Answer>> {
        self.claim(range, None)
    }

    fn claim(
        &self,
        range: (u64, usize),
        previous: Option<&Arc<Answer>>,
    ) -> Result<Answering, Arc<Answer>> {
        use std::collections::hash_map::Entry;

        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = asked.entry(range);
        let mut reuse = None;
        if let Some(previous) = previous {
            let mut last = previous.come();
            match *last {
                // Reuse the same waiters across cancellations without keeping
                // a chain of abandoned requests alive for a slow reader.
                Come::Abandoned if matches!(entry, Entry::Vacant(_)) => {
                    *last = Come::NotYet;
                    reuse = Some(previous.clone());
                }
                Come::Abandoned | Come::Forgotten => {}
                // Another waiter took over or even finished before this one.
                _ => return Err(previous.clone()),
            }
        }
        match entry {
            Entry::Occupied(entry) => Err(entry.get().clone()),
            Entry::Vacant(entry) => Ok(Answering {
                asked: Some(self.asked.clone()),
                range,
                answer: entry.insert(reuse.unwrap_or_default()).clone(),
            }),
        }
    }

    fn publish(&self, answering: &mut Answering, buffer: &[u8]) {
        // A disk write stays listed so readers can join until it finishes.
        // Only an unlisted answer can no longer gain a waiter.
        if self.disk.is_none() {
            answering.unlist();
            if Arc::strong_count(&answering.answer) == 1 {
                return;
            }
        }
        answering
            .answer
            .tell(Come::Bytes(Arc::new(buffer.to_vec())));
    }

    /// Fill `buffer` from the read of the range at `offset` that answers
    /// `pending`. When that one gave up, the read is the caller's to do.
    fn join(
        &self,
        mut pending: Arc<Answer>,
        buffer: &mut [u8],
        offset: u64,
    ) -> std::io::Result<Option<Answering>> {
        while !pending.receive(buffer)? {
            match self.claim((offset, buffer.len()), Some(&pending)) {
                Ok(answering) => return Ok(Some(answering)),
                Err(next) => pending = next,
            }
        }
        Ok(None)
    }

    /// Fill `buffer`, the range `answering` answers, from the disk's copy of
    /// it; `false` when the disk keeps none.
    fn copied(&self, answering: &Answering, buffer: &mut [u8]) -> bool {
        let kept = (self.disk.as_ref()).and_then(|disk| disk.get(answering.range.0, buffer.len()));
        let Some(bytes) = kept else {
            return false;
        };
        buffer.copy_from_slice(&bytes);
        answering.answer.tell(Come::Bytes(Arc::new(bytes)));
        true
    }

    /// Fill `buffer`, the bytes at `offset`, with one request, answer each
    /// of `records`, the ranges that make it up, and keep each of them.
    fn fetch(
        &self,
        buffer: &mut [u8],
        offset: u64,
        records: impl Iterator<Item = Answering>,
    ) -> std::io::Result<()> {
        if let Err(error) = self.file.read_exact_at(buffer, offset) {
            if crate::Stop::check_current().is_err() {
                return Err(error);
            }
            let error = Arc::new(error);
            for mut answering in records {
                answering.fail(error.clone());
            }
            return Err(std::io::Error::new(error.kind(), error));
        }
        let mut left = &*buffer;
        let records: Vec<_> = records
            .map(|mut answering| {
                let bytes;
                (bytes, left) = left.split_at(answering.range.1);
                self.publish(&mut answering, bytes);
                (answering, bytes)
            })
            .collect();
        if let Some(disk) = &self.disk {
            for (answering, bytes) in records {
                let pin = crate::is_pinning();
                disk.keep(answering.range.0, bytes, pin, &answering.answer);
            }
            disk.fetched(&self.file, buffer.len());
        }
        Ok(())
    }
}

impl RangeRead for Cached {
    fn size(&self) -> std::io::Result<u64> {
        self.file.size()
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        self.read_records(buffer, offset, &[buffer.len()])
    }

    fn read_records(
        &self,
        buffer: &mut [u8],
        offset: u64,
        lengths: &[usize],
    ) -> std::io::Result<()> {
        if !crate::waits() {
            return Err(crate::would_wait());
        }
        if self
            .disk
            .as_ref()
            .is_some_and(|disk| disk.read_whole(buffer, offset))
        {
            return Ok(());
        }
        let at = |start: usize| offset + start as u64;
        let (mut absent, mut asked) = (Vec::new(), Vec::new());
        let mut end = 0;
        for length in lengths {
            let record = end..end + length;
            end = record.end;
            // Register before looking on disk so two concurrent misses cannot
            // both start a request.
            match self.start((at(record.start), *length)) {
                Ok(answering) => {
                    if !self.copied(&answering, &mut buffer[record.clone()]) {
                        absent.push((record, answering));
                    }
                }
                Err(pending) => asked.push((record, pending)),
            }
        }
        // This read's own requests end before it waits for another's, which
        // may be waiting for one of them.
        let mut absent = absent.into_iter().peekable();
        while let Some((first, answering)) = absent.next() {
            let mut run = first.clone();
            let mut records = vec![answering];
            while let Some((next, answering)) = absent.next_if(|(next, _)| next.start == run.end) {
                run.end = next.end;
                records.push(answering);
            }
            let start = at(run.start);
            self.fetch(&mut buffer[run], start, records.into_iter())?;
        }
        for (record, pending) in asked {
            let start = at(record.start);
            let bytes = &mut buffer[record];
            if let Some(answering) = self.join(pending, bytes, start)?
                && !self.copied(&answering, bytes)
            {
                self.fetch(bytes, start, std::iter::once(answering))?;
            }
        }
        Ok(())
    }

    fn read_later(
        &self,
        offset: u64,
        length: usize,
        done: Box<dyn FnOnce(std::io::Result<Vec<u8>>) + Send>,
    ) -> bool {
        self.file.read_later(offset, length, done)
    }

    fn read_ahead(&self, offset: u64, length: usize) -> bool {
        let range = (offset, length);
        let asked = || self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(disk) = &self.disk else {
            return false;
        };
        // Bytes the cache cannot keep would be asked for by every read.
        if length as u64 > disk.cache.max_bytes {
            return false;
        }
        if asked().contains_key(&range) {
            return true;
        }
        if disk.cache.used(&disk.whole) || disk.holds(offset, length) {
            return true;
        }
        let Ok(answering) = self.start(range) else {
            return true;
        };
        let (disk, file) = (disk.clone(), self.file.clone());
        let writer = disk.cache.writer();
        let pin = crate::is_pinning();
        // The answer comes on a thread that must not wait: the waiting
        // reads take the bytes from it, and the disk gets them later.
        self.file.read_later(
            offset,
            length,
            Box::new(move |read| {
                let Ok(bytes) = read else {
                    return;
                };
                let bytes = Arc::new(bytes);
                answering.answer.tell(Come::Bytes(bytes.clone()));
                let _ = writer.try_send(Keep {
                    disk,
                    file,
                    offset,
                    bytes,
                    pin,
                    answering,
                });
            }),
        )
    }

    fn forget(&self, offset: u64, length: usize) {
        // An answer on its way holds the same bytes: it is neither read nor
        // kept.
        {
            let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(answer) = asked.remove(&(offset, length)) {
                *answer.come() = Come::Forgotten;
                answer.told.notify_all();
            }
        }
        if let Some(disk) = &self.disk {
            disk.forget(offset, length);
        }
        self.file.forget(offset, length);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A file of `bytes` that counts its reads.
    #[derive(Debug)]
    struct Counted {
        bytes: Vec<u8>,
        reads: AtomicUsize,
    }

    impl RangeRead for Counted {
        fn size(&self) -> std::io::Result<u64> {
            Ok(self.bytes.len() as u64)
        }

        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let start = usize::try_from(offset).map_err(std::io::Error::other)?;
            buffer.copy_from_slice(&self.bytes[start..start + buffer.len()]);
            Ok(())
        }
    }

    /// A value kept whole replaces the one kept before under its key, and a
    /// cache opened again, as after a restart, holds it and counts its bytes.
    #[test]
    fn a_value_kept_whole_replaces_the_last_and_outlives_a_restart() {
        let directory = tempfile::tempdir().expect("tempdir");
        let key = B256::repeat_byte(7);
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        assert_eq!(cache.whole(key), None);

        cache.keep_whole(key, b"one");
        cache.keep_whole(key, b"three");

        assert_eq!(cache.whole(key).as_deref(), Some(&b"three"[..]));
        assert_eq!(cache.bytes(), 5);
        let reopened = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        assert_eq!(reopened.whole(key).as_deref(), Some(&b"three"[..]));
        assert_eq!(reopened.bytes(), 5);
    }

    /// A dropped value's directory goes with it, and one a former run left
    /// empty goes when the cache opens: distinct keys leave no more
    /// directories than the cache keeps values.
    #[test]
    fn a_directory_goes_with_its_last_value() {
        let directory = tempfile::tempdir().expect("tempdir");
        fs::create_dir(directory.path().join("ab".repeat(32))).expect("empty directory");
        let cache = DiskCache::open(directory.path(), 8).expect("cache");
        for key in 0..4 {
            cache.keep_whole(B256::repeat_byte(key), b"12345678");
        }

        let kept: Vec<_> = fs::read_dir(directory.path())
            .expect("list")
            .map(|entry| entry.expect("entry").file_name())
            .collect();
        assert_eq!(kept, [format!("{:x}", B256::repeat_byte(3)).as_str()]);
    }

    /// Records read together are kept one by one, and those kept before are
    /// not asked for again.
    #[test]
    fn records_read_together_share_their_copies_with_reads_of_each() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = Arc::new(DiskCache::open(directory.path(), 1 << 20).expect("cache"));
        let bytes: Vec<u8> = (0..100).collect();
        let file = Arc::new(Counted {
            bytes: bytes.clone(),
            reads: AtomicUsize::new(0),
        });
        let cached = cache.cached(B256::repeat_byte(1), file.clone(), false);
        let reads = || file.reads.load(Ordering::Relaxed);
        let mut one = [0; 20];
        cached.read_exact_at(&mut one, 40).expect("the third");
        assert_eq!(reads(), 1);

        let mut all = [0; 90];
        let lengths = [30, 10, 20, 5, 25];
        cached.read_records(&mut all, 0, &lengths).expect("all");
        assert_eq!(all[..], bytes[..90]);
        assert_eq!(reads(), 3, "a request for those on either side of it");

        cached.read_records(&mut all, 0, &lengths).expect("again");
        cached
            .read_exact_at(&mut one[..10], 30)
            .expect("the second");
        assert_eq!((one[..10].to_vec(), reads()), (bytes[30..40].to_vec(), 3));
    }

    /// A file of the bytes 0 to 255 that counts its reads and keeps what it
    /// is asked to read later until a test answers it.
    #[derive(Default)]
    struct Later {
        reads: AtomicUsize,
        asked: Mutex<Vec<(u64, usize, Done)>>,
        /// Whether it refuses to read later.
        refuses: bool,
    }

    type Done = Box<dyn FnOnce(std::io::Result<Vec<u8>>) + Send>;

    impl std::fmt::Debug for Later {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("Later")
        }
    }

    impl Later {
        fn bytes(offset: u64, length: usize) -> Vec<u8> {
            (offset..offset + length as u64)
                .map(|at| u8::try_from(at).expect("within the file"))
                .collect()
        }

        fn asked(&self) -> Vec<(u64, usize, Done)> {
            std::mem::take(&mut *self.asked.lock().expect("asked"))
        }

        /// Answer each range asked for later with its bytes.
        fn answer(&self) {
            for (offset, length, done) in self.asked() {
                done(Ok(Self::bytes(offset, length)));
            }
        }
    }

    impl RangeRead for Later {
        fn size(&self) -> std::io::Result<u64> {
            Ok(256)
        }

        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            buffer.copy_from_slice(&Self::bytes(offset, buffer.len()));
            Ok(())
        }

        fn read_later(&self, offset: u64, length: usize, done: Done) -> bool {
            if !self.refuses {
                self.asked
                    .lock()
                    .expect("asked")
                    .push((offset, length, done));
            }
            !self.refuses
        }
    }

    fn read(file: &Arc<dyn RangeRead>, offset: u64) -> Vec<u8> {
        let mut bytes = vec![0; 8];
        file.read_exact_at(&mut bytes, offset).expect("read");
        bytes
    }

    /// A range asked for ahead is asked of the file once, kept when its
    /// bytes come, and read from there: by this cache and by one opened
    /// after it.
    #[test]
    fn a_range_asked_for_ahead_is_kept_and_read_without_a_request() {
        let directory = tempfile::tempdir().expect("tempdir");
        let root = B256::repeat_byte(1);
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(root, file.clone());

        assert!(cached.read_ahead(16, 8));
        assert!(cached.read_ahead(16, 8), "a range on its way");
        let asked = file.asked.lock().expect("asked").len();
        assert_eq!(asked, 1, "asked once while it is on its way");
        file.answer();

        assert_eq!(read(&cached, 16), Later::bytes(16, 8));
        // The cache's writer keeps the bytes after the answer came.
        let kept = directory.path().join(format!("{root:x}")).join("16-8");
        while !kept.exists() {
            std::thread::yield_now();
        }
        assert!(cached.read_ahead(16, 8), "a kept range");
        assert!(file.asked().is_empty(), "a kept range is not asked for");
        let reopened = DiskCache::open(directory.path(), 1 << 20)
            .expect("cache")
            .wrap(root, file.clone());
        assert_eq!(read(&reopened, 16), Later::bytes(16, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 0);
    }

    /// A read of a range asked for ahead waits for its bytes instead of
    /// asking for them once more.
    #[test]
    fn a_read_waits_for_a_range_asked_for_ahead() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        assert!(cached.read_ahead(32, 8));

        // The answer comes from a thread started as the read goes to wait.
        let bytes = std::thread::scope(|scope| {
            scope.spawn(|| file.answer());
            read(&cached, 32)
        });

        assert_eq!(bytes, Later::bytes(32, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 0);
    }

    /// A read that may not wait takes nothing from the cache: not a range
    /// still on its way, nor a kept one, which is a read of the disk.
    #[test]
    fn a_read_that_may_not_wait_takes_nothing_from_the_cache() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        let kept = || {
            let mut bytes = [0; 8];
            crate::without_waiting(|| cached.read_exact_at(&mut bytes, 0)).map(|()| bytes)
        };
        assert!(cached.read_ahead(0, 8));

        let error = kept().expect_err("on its way");
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        file.answer();

        let error = kept().expect_err("come, or on disk");
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(read(&cached, 0), Later::bytes(0, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 0);
    }

    /// A range forgotten while it is on its way is neither read from its
    /// answer nor kept: its bytes are what a read found spoiled.
    #[test]
    fn a_range_forgotten_on_its_way_is_asked_for_again() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        assert!(cached.read_ahead(0, 8));

        cached.forget(0, 8);
        file.answer();

        assert_eq!(read(&cached, 0), Later::bytes(0, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 1);
    }

    /// A read that waits for a range asked for ahead stops with its job,
    /// and asks for nothing itself then.
    #[test]
    fn a_read_waiting_for_a_range_stops_with_its_job() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        assert!(cached.read_ahead(0, 8));
        let stop = crate::Stop::at(None);
        stop.stop();

        let mut bytes = [0; 8];
        assert!(stop.enter(|| cached.read_exact_at(&mut bytes, 0)).is_err());
        assert_eq!(file.reads.load(Ordering::Relaxed), 0);
    }

    /// A range past what the cache keeps is not asked for ahead: every
    /// read would ask for it again.
    #[test]
    fn a_range_the_cache_cannot_keep_is_not_asked_for_ahead() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 4).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());

        assert!(!cached.read_ahead(0, 8));
        assert!(file.asked().is_empty());
    }

    /// A file whose reads wait until they are let go.
    #[derive(Debug, Default)]
    struct Held {
        reads: AtomicUsize,
        go: (Mutex<bool>, std::sync::Condvar),
    }

    impl RangeRead for Held {
        fn size(&self) -> std::io::Result<u64> {
            Ok(256)
        }

        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let mut go = self.go.0.lock().expect("go");
            while !*go {
                go = self.go.1.wait(go).expect("go");
            }
            buffer.copy_from_slice(&Later::bytes(offset, buffer.len()));
            Ok(())
        }
    }

    /// Reads of one range at once share a request: a read that comes while
    /// another asks the file waits for that read's bytes.
    #[test]
    fn reads_of_one_range_at_once_share_its_request() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Held::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.cached(B256::repeat_byte(1), file.clone(), false);
        assert_shared(&file, &cached, &cached.asked);
    }

    #[test]
    fn a_forgotten_demand_read_cannot_repopulate_the_disk_cache() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Held::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        std::thread::scope(|scope| {
            let first = scope.spawn(|| read(&cached, 32));
            let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while file.reads.load(Ordering::Relaxed) == 0 && std::time::Instant::now() < until {
                std::thread::yield_now();
            }
            cached.forget(32, 8);
            *file.go.0.lock().expect("go") = true;
            file.go.1.notify_all();
            assert_eq!(first.join().expect("first"), Later::bytes(32, 8));
        });

        assert_eq!(cache.bytes(), 0);
        assert_eq!(read(&cached, 32), Later::bytes(32, 8));
        assert_eq!(read(&cached, 32), Later::bytes(32, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 2);
        assert_eq!(cache.bytes(), 8);
    }

    #[test]
    fn waiters_share_a_retry_when_the_first_range_read_is_abandoned() {
        let file = Arc::new(Later::default());
        let shared = Cached::transient(file.clone());
        let first = shared.start((32, 8)).expect("first caller");
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let mut bytes = [0; 8];
                    shared.read_exact_at(&mut bytes, 32).expect("retry");
                    assert_eq!(bytes.as_slice(), Later::bytes(32, 8));
                });
            }
            eventually("eight waiters", || Arc::strong_count(&first.answer) == 10);
            drop(first);
        });
        assert_eq!(file.reads.load(Ordering::Relaxed), 1);
        assert!(shared.asked.lock().expect("pending reads").is_empty());
    }

    #[test]
    fn a_reader_arriving_during_the_disk_write_gets_the_completed_answer() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.cached(B256::repeat_byte(1), Arc::new(Later::default()), false);
        let mut leader = cached.start((32, 8)).expect("first caller");
        let bytes = Later::bytes(32, 8);
        cached.publish(&mut leader, &bytes);
        let waiter = cached.start((32, 8)).err().expect("read still listed");
        drop(leader);
        let mut received = [0; 8];
        assert!(waiter.receive(&mut received).expect("shared read"));
        assert_eq!(received.as_slice(), bytes);
    }

    #[test]
    fn two_abandoned_requests_do_not_cancel_a_third_reader() {
        check_surviving_readers(None, 1, 1);
    }

    #[test]
    fn readers_share_and_cache_a_range_after_two_abandoned_leaders() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        check_surviving_readers(Some(&cache), 1, 6);
    }

    #[test]
    fn surviving_readers_share_the_range_after_three_abandonments() {
        check_surviving_readers(None, 2, 6);
    }

    fn check_surviving_readers(
        cache: Option<&Arc<DiskCache>>,
        cancellations: usize,
        readers: usize,
    ) {
        #[derive(Debug)]
        struct CancelFirst {
            attempts: AtomicUsize,
            cancellations: usize,
        }
        impl RangeRead for CancelFirst {
            fn size(&self) -> std::io::Result<u64> {
                Ok(256)
            }
            fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
                if self.attempts.fetch_add(1, Ordering::Relaxed) < self.cancellations {
                    crate::Stop::current().expect("leader").stop();
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                buffer.copy_from_slice(&Later::bytes(offset, buffer.len()));
                Ok(())
            }
        }
        let file = Arc::new(CancelFirst {
            attempts: AtomicUsize::new(0),
            cancellations,
        });
        let shared = cache.map_or_else(
            || Cached::transient(file.clone()),
            |cache| cache.cached(B256::repeat_byte(1), file.clone(), false),
        );
        let first = shared.start((32, 8)).expect("prefetch");
        let completed = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let waiting = cancellations + readers;
            for _ in 0..waiting {
                scope.spawn(|| {
                    let stop = crate::Stop::default();
                    let mut bytes = [0; 8];
                    let result = stop.enter(|| shared.read_exact_at(&mut bytes, 32));
                    if stop.check().is_err() {
                        assert_eq!(
                            result.expect_err("cancelled").kind(),
                            std::io::ErrorKind::Interrupted
                        );
                    } else {
                        result.expect("surviving reader");
                        assert_eq!(bytes.as_slice(), Later::bytes(32, 8));
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
            eventually("all waiters", || {
                Arc::strong_count(&first.answer) == 2 + waiting
            });
            drop(first);
        });
        assert_eq!(completed.load(Ordering::Relaxed), readers);
        assert_eq!(file.attempts.load(Ordering::Relaxed), cancellations + 1);
        if cache.is_some() {
            let mut bytes = [0; 8];
            shared.read_exact_at(&mut bytes, 32).expect("disk hit");
            assert_eq!(bytes.as_slice(), Later::bytes(32, 8));
            assert_eq!(
                file.attempts.load(Ordering::Relaxed),
                cancellations + 1,
                "disk hit"
            );
        }
        assert!(shared.asked.lock().expect("pending reads").is_empty());
    }

    #[test]
    fn a_forgotten_leader_cannot_publish_into_its_replacement() {
        let shared = Cached::transient(Arc::new(Later::default()));
        let mut old = shared.start((32, 8)).expect("leader");
        let waiter = old.answer.clone();
        shared.forget(32, 8);
        let mut fresh = shared.claim((32, 8), Some(&waiter)).expect("replacement");
        let next = fresh.answer.clone();
        shared.publish(&mut old, &[1; 8]);
        drop(old);
        shared.publish(&mut fresh, &[2; 8]);
        let mut bytes = [0; 8];
        assert!(!waiter.receive(&mut bytes).expect("forgotten"));
        assert!(next.receive(&mut bytes).expect("replacement"));
        assert_eq!(bytes, [2; 8]);
    }

    #[test]
    fn a_reader_can_retry_as_soon_as_it_receives_the_origin_error() {
        let file = Arc::new(Later::default());
        let shared = Cached::transient(file.clone());
        let mut leader = shared.start((32, 8)).expect("leader");
        let waiter = shared.start((32, 8)).err().expect("joined");
        leader.fail(Arc::new(std::io::ErrorKind::ConnectionReset.into()));
        let mut bytes = [0; 8];
        let error = waiter.receive(&mut bytes).expect_err("first attempt");
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        shared.read_exact_at(&mut bytes, 32).expect("fresh read");
        drop(leader);
        assert_eq!(bytes.as_slice(), Later::bytes(32, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_failed_demand_does_not_send_every_waiter_to_the_origin() {
        #[derive(Debug)]
        struct Offline(AtomicUsize);
        impl RangeRead for Offline {
            fn size(&self) -> std::io::Result<u64> {
                Ok(256)
            }
            fn read_exact_at(&self, _: &mut [u8], _: u64) -> std::io::Result<()> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(std::io::ErrorKind::ConnectionReset.into())
            }
        }
        let file = Arc::new(Offline(AtomicUsize::new(0)));
        let cached = Cached::transient(file.clone());
        let first = cached.start((32, 8)).expect("first caller");
        let read = || {
            let error = cached.read_exact_at(&mut [0; 8], 32).expect_err("offline");
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        };
        std::thread::scope(|scope| {
            for _ in 0..6 {
                scope.spawn(read);
            }
            eventually("six waiters", || Arc::strong_count(&first.answer) == 8);
            drop(first);
        });
        assert_eq!(file.0.load(Ordering::Relaxed), 1, "one demand");
        read();
        assert_eq!(file.0.load(Ordering::Relaxed), 2, "fresh attempt");
    }

    #[test]
    fn simultaneous_reads_share_even_without_a_disk_directory() {
        let file = Arc::new(Held::default());
        let shared = Cached::transient(file.clone());
        assert_shared(&file, &shared, &shared.asked);
        shared.read_exact_at(&mut [0; 8], 32).expect("next read");
        assert_eq!(file.reads.load(Ordering::Relaxed), 2, "no retained copy");
    }

    fn assert_shared(file: &Held, cached: &dyn RangeRead, pending: &Mutex<Asked>) {
        let read = || {
            let mut bytes = vec![0; 8];
            cached.read_exact_at(&mut bytes, 32).expect("read");
            bytes
        };
        let reads = || file.reads.load(Ordering::Relaxed);
        // Who holds the range's answer: the list, the read that asked the
        // file, and each read that waits.
        let holders = || {
            let asked = pending.lock().expect("asked");
            asked.get(&(32, 8)).map_or(0, Arc::strong_count)
        };

        let (first, second) = std::thread::scope(|scope| {
            let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let first = scope.spawn(read);
            while reads() < 1 && std::time::Instant::now() < until {
                std::thread::yield_now();
            }
            let second = scope.spawn(read);
            // A second read that asked the file shows there.
            while reads() < 2 && holders() < 3 && std::time::Instant::now() < until {
                std::thread::yield_now();
            }
            *file.go.0.lock().expect("go") = true;
            file.go.1.notify_all();
            (first.join().expect("first"), second.join().expect("second"))
        });

        assert_eq!(first, Later::bytes(32, 8));
        assert_eq!(second, Later::bytes(32, 8));
        assert_eq!(reads(), 1);
        assert!(crate::without_waiting(|| cached.read_exact_at(&mut [0; 8], 32)).is_err());
        assert!(pending.lock().expect("pending").is_empty());
    }

    /// A range whose request ahead failed, or whose answer never came, is
    /// asked for by its read, and ahead once more after.
    #[test]
    fn a_range_that_did_not_come_is_asked_for_by_its_read() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later::default());
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());

        assert!(cached.read_ahead(0, 8));
        for (_, _, done) in file.asked() {
            done(Err(std::io::Error::other("refused")));
        }
        assert!(cached.read_ahead(8, 8));
        drop(file.asked());

        assert!(cached.read_ahead(0, 8), "asked ahead again");
        assert_eq!(file.asked().len(), 1);
        assert_eq!(read(&cached, 0), Later::bytes(0, 8));
        assert_eq!(read(&cached, 8), Later::bytes(8, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 2);
    }

    /// A file that reads only while its caller waits is asked for nothing
    /// ahead, and its reads ask as before.
    #[test]
    fn a_file_that_reads_nothing_later_is_not_asked_ahead() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = Arc::new(Later {
            refuses: true,
            ..Later::default()
        });
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());

        assert!(!cached.read_ahead(0, 8));

        assert_eq!(read(&cached, 0), Later::bytes(0, 8));
        assert_eq!(file.reads.load(Ordering::Relaxed), 1);
    }

    fn counted() -> Arc<Counted> {
        Arc::new(Counted {
            bytes: (0..=255).collect(),
            reads: AtomicUsize::new(0),
        })
    }

    const MIB: usize = 1 << 20;
    /// A range of the size the tests below read at once.
    const RANGE: usize = MIB / 4;

    /// A file of `bytes` bytes that counts its reads, each byte its offset
    /// modulo 251. Reads of more than a range wait while `gate` is shut.
    #[derive(Debug)]
    struct Patterned {
        bytes: u64,
        reads: AtomicUsize,
        gate: (Mutex<bool>, std::sync::Condvar),
    }

    fn patterned(bytes: usize) -> Arc<Patterned> {
        Arc::new(Patterned {
            bytes: bytes as u64,
            reads: AtomicUsize::new(0),
            gate: (Mutex::new(true), std::sync::Condvar::new()),
        })
    }

    impl Patterned {
        fn open(&self, open: bool) {
            *self.gate.0.lock().expect("gate") = open;
            self.gate.1.notify_all();
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::Relaxed)
        }
    }

    impl RangeRead for Patterned {
        fn size(&self) -> std::io::Result<u64> {
            Ok(self.bytes)
        }

        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            if buffer.len() > RANGE {
                let open = self.gate.0.lock().expect("gate");
                drop(self.gate.1.wait_while(open, |open| !*open).expect("gate"));
            }
            self.reads.fetch_add(1, Ordering::Relaxed);
            for (at, byte) in (offset..).zip(buffer) {
                *byte = pattern(at);
            }
            Ok(())
        }
    }

    /// Read `ranges` ranges of `file` from its start, each for the first time.
    fn read_ranges(file: &Arc<dyn RangeRead>, ranges: usize) {
        let mut buffer = vec![0; RANGE];
        for range in 0..ranges {
            file.read_exact_at(&mut buffer, (range * RANGE) as u64)
                .expect("read");
        }
    }

    /// Waits for what a fetch on another thread brings about.
    fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "never: {what}");
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    /// A file a node read a megabyte of in ranges is fetched whole, behind
    /// the read that got there: a range of it never read before then comes
    /// from disk, the ranges it replaces are dropped, and a cache opened
    /// again, as after a restart, reads from it too.
    #[test]
    fn a_file_read_much_in_ranges_is_fetched_whole() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(2 * MIB);
        let root = B256::repeat_byte(1);
        let cache = DiskCache::open(directory.path(), 64 << 20).expect("cache");
        let cached = cache.wrap(root, file.clone());

        read_ranges(&cached, 4);
        eventually("the whole file alone is kept", || {
            cache.bytes() == 2 * MIB as u64
        });

        let reads = file.reads();
        let mut buffer = [0; 16];
        cached.read_exact_at(&mut buffer, 1_500_000).expect("read");
        assert_eq!(buffer[0], (1_500_000 % 251) as u8);
        assert_eq!(file.reads(), reads, "read from disk");
        let reopened = DiskCache::open(directory.path(), 64 << 20).expect("cache");
        assert_eq!(reopened.bytes(), 2 * MIB as u64);
        reopened
            .wrap(root, file.clone())
            .read_exact_at(&mut buffer, 1_700_000)
            .expect("read");
        assert_eq!(buffer[0], (1_700_000 % 251) as u8);
        assert_eq!(file.reads(), reads, "kept across opens");
    }

    /// A reader that finds bytes of a whole file do not hash as the file
    /// says forgets them: the whole file goes, and the read is fetched again.
    #[test]
    fn a_whole_file_goes_with_a_range_of_it_that_fails_its_hash() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(2 * MIB);
        let cache = DiskCache::open(directory.path(), 64 << 20).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        read_ranges(&cached, 4);
        eventually("the whole file alone is kept", || {
            cache.bytes() == 2 * MIB as u64
        });
        let reads = file.reads();

        cached.forget(1_500_000, 16);
        let mut buffer = [0; 16];
        cached.read_exact_at(&mut buffer, 1_500_000).expect("read");

        assert_eq!(file.reads(), reads + 1, "fetched again");
        assert_eq!(cache.bytes(), 16, "the range alone is kept");
    }

    /// A whole copy that no longer reads, as one cut short on disk, is
    /// dropped with its count, and the read is fetched as a range.
    #[test]
    fn a_whole_copy_that_does_not_read_is_dropped() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(2 * MIB);
        let root = B256::repeat_byte(1);
        let cache = DiskCache::open(directory.path(), 64 << 20).expect("cache");
        let cached = cache.wrap(root, file.clone());
        read_ranges(&cached, 4);
        eventually("the whole file alone is kept", || {
            cache.bytes() == 2 * MIB as u64
        });
        let copy = directory.path().join(format!("{root:x}")).join(WHOLE);
        fs::OpenOptions::new()
            .write(true)
            .open(copy)
            .and_then(|copy| copy.set_len(MIB as u64))
            .expect("cut short");

        let mut buffer = [0; 16];
        cached.read_exact_at(&mut buffer, 1_500_000).expect("read");

        assert_eq!(buffer[0], (1_500_000 % 251) as u8);
        assert_eq!(cache.bytes(), 16, "the range alone is kept");
    }

    /// Whole files take at most half of the cache: a file larger than that
    /// stays read in ranges, however much of it is read.
    #[test]
    fn a_file_of_more_than_half_the_cache_is_not_fetched_whole() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(2 * MIB);
        let cache = DiskCache::open(directory.path(), 3 * MIB as u64).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());

        read_ranges(&cached, 6);

        assert!(!cache.fetching_whole.load(Ordering::Acquire));
        assert_eq!(file.reads(), 6, "the ranges alone were read");
    }

    /// A file above the size fetched whole stays read in ranges.
    #[test]
    fn a_large_file_is_not_fetched_whole() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(usize::try_from(WHOLE_MAX_BYTES).expect("size") + 1);
        let cache = DiskCache::open(directory.path(), 1 << 30).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());

        read_ranges(&cached, 6);

        assert!(!cache.fetching_whole.load(Ordering::Acquire));
        assert_eq!(file.reads(), 6, "the ranges alone were read");
    }

    /// One file is fetched whole at a time, so the fetches leave the line to
    /// the reads that wait on it: a second file is fetched once the first is
    /// kept and a read misses it again.
    #[test]
    fn files_are_fetched_whole_one_at_a_time() {
        let directory = tempfile::tempdir().expect("tempdir");
        let (first, second) = (patterned(2 * MIB), patterned(2 * MIB));
        let cache = DiskCache::open(directory.path(), 64 << 20).expect("cache");
        let cached_first = cache.wrap(B256::repeat_byte(1), first.clone());
        let cached_second = cache.wrap(B256::repeat_byte(2), second.clone());
        first.open(false);

        read_ranges(&cached_first, 4);
        read_ranges(&cached_second, 4);
        assert_eq!(second.reads(), 4, "the second file waits for the first");

        first.open(true);
        // The first whole and the second's four ranges.
        eventually("the first file is kept whole", || {
            cache.bytes() == 3 * MIB as u64
        });
        read_ranges(&cached_second, 5);
        eventually("the second file is kept whole", || {
            cache.bytes() == 4 * MIB as u64
        });
    }

    /// A range read once is read from disk after, also by a cache opened
    /// again on the same directory; a forgotten range is fetched again.
    #[test]
    fn ranges_read_once_come_from_disk_after_a_restart_too() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = counted();
        let root = B256::repeat_byte(1);
        let cached = DiskCache::open(directory.path(), 1 << 20)
            .expect("cache")
            .wrap(root, file.clone());
        let mut buffer = [0; 16];
        for _ in 0..2 {
            cached.read_exact_at(&mut buffer, 32).expect("read");
            assert_eq!(buffer[0], 32);
        }
        assert_eq!(file.reads.load(Ordering::Relaxed), 1);
        let reopened = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        assert_eq!(reopened.bytes(), 16);
        let cached = reopened.wrap(root, file.clone());
        cached.read_exact_at(&mut buffer, 32).expect("read");
        assert_eq!(file.reads.load(Ordering::Relaxed), 1, "kept across opens");
        cached.forget(32, 16);
        cached.read_exact_at(&mut buffer, 32).expect("read");
        assert_eq!(file.reads.load(Ordering::Relaxed), 2, "a forgotten range");
        let other = reopened.wrap(B256::repeat_byte(2), file.clone());
        other.read_exact_at(&mut buffer, 32).expect("read");
        assert_eq!(
            file.reads.load(Ordering::Relaxed),
            3,
            "another root's file is another file"
        );
    }

    /// A range kept on disk that no longer hashes as its file says is
    /// dropped and read again from the file, and the read answers as if it
    /// had never been kept.
    #[test]
    fn a_kept_range_that_fails_its_hash_is_read_again() {
        use leani_primitives::{
            BlockHash, StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
        };
        use leani_retro_bal::{CorpusWriter, EraFile, Field, RecordCache, RetroBlock};

        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash =
            |number: u64| BlockHash::new(B256::from(alloy_primitives::U256::from(number + 1)).0);
        let payer = alloy_primitives::Address::repeat_byte(0xaa);
        for number in 0..=9_u64 {
            let mut changes = AccountChanges::new(payer);
            changes.balance_changes = vec![BalanceChange::new(
                BlockAccessIndex(1),
                alloy_primitives::U256::from(100 - number),
            )];
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs: vec![StateDiff::retro_account(changes, &[])],
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let listed = writer.manifest().files[0].clone();
        let path = corpus.join(&listed.name);
        let cache = DiskCache::open(&directory.path().join("cache"), 1 << 20).expect("cache");
        let open = || {
            let file: Arc<dyn RangeRead> = Arc::new(fs::File::open(&path).expect("open"));
            EraFile::open_range(cache.wrap(listed.root, file), &path, &listed.root).expect("era")
        };
        let account = leani_primitives::Address::new(payer.into_array());
        let read = || {
            open()
                .changes(&account, Field::Balance, &RecordCache::new(0))
                .expect("changes")
        };
        let changes = read();
        assert_eq!(changes.len(), 10);
        let kept = fs::read_dir(
            directory
                .path()
                .join("cache")
                .join(format!("{:x}", listed.root)),
        )
        .expect("kept ranges")
        .map(|range| range.expect("range").path())
        .collect::<Vec<_>>();
        assert!(!kept.is_empty());
        for range in &kept {
            let mut bytes = fs::read(range).expect("range");
            if let Some(last) = bytes.last_mut() {
                *last ^= 0xff;
            }
            fs::write(range, bytes).expect("spoil");
        }
        assert_eq!(read(), changes);
    }

    /// A cache in a directory that holds other files leaves them be, even
    /// past its size, and drops writes a stop interrupted.
    #[test]
    fn a_cache_keeps_its_hands_off_other_files() {
        let directory = tempfile::tempdir().expect("tempdir");
        let root = format!("{:x}", B256::repeat_byte(1));
        let foreign = [
            directory.path().join("db").join("CURRENT"),
            directory.path().join(&root).join("notes"),
            directory.path().join("LOCK"),
        ];
        for path in &foreign {
            fs::create_dir_all(path.parent().expect("parent")).expect("directory");
            fs::write(path, [0; 64]).expect("foreign file");
        }
        let partial = directory.path().join(&root).join("0-16.partial");
        fs::write(&partial, [0; 16]).expect("partial");
        let cache = DiskCache::open(directory.path(), 8).expect("cache");
        assert_eq!(cache.bytes(), 0);
        assert!(foreign.iter().all(|path| path.is_file()));
        assert!(!partial.exists());
    }

    /// Two writers of one range write the same bytes, so the second leaves
    /// the first one's unfinished file alone instead of writing through it,
    /// and reads the range once the first is done.
    #[test]
    fn a_range_another_writer_holds_is_left_to_it() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let key = B256::repeat_byte(1);
        let held = directory
            .path()
            .join(format!("{key:x}"))
            .join("0-4.partial");
        fs::create_dir_all(held.parent().expect("parent")).expect("directory");
        fs::write(&held, b"he").expect("the first writer's file");
        cache.keep_whole(key, b"held");
        assert_eq!(fs::read(&held).expect("left alone"), b"he");
        assert_eq!(cache.whole(key), None);
        fs::write(&held, b"held").expect("the first writer goes on");
        fs::rename(&held, held.with_extension("")).expect("and finishes");
        assert_eq!(cache.whole(key).as_deref(), Some(&b"held"[..]));
    }

    /// A dropped range whose file cannot be removed stays counted, so the
    /// cache keeps within its size on disk, until a later trim removes it.
    #[test]
    fn a_range_that_cannot_be_removed_stays_counted() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 32).expect("cache");
        let root = B256::repeat_byte(1);
        let cached = cache.wrap(root, counted());
        let mut buffer = [0; 16];
        for offset in [0, 16] {
            cached.read_exact_at(&mut buffer, offset).expect("read");
        }
        let ranges = directory.path().join(format!("{root:x}"));
        let mode = |mode| fs::set_permissions(&ranges, fs::Permissions::from_mode(mode));
        mode(0o555).expect("read-only");
        cached
            .read_exact_at(&mut buffer, 32)
            .expect("read past the size");
        let kept = [ranges.join("0-16"), ranges.join("16-16")];
        assert!(
            kept.iter().all(|path| path.is_file()),
            "their removal failed"
        );
        assert_eq!(cache.bytes(), 32, "what stays on disk counts");
        mode(0o755).expect("writable");
        cached.read_exact_at(&mut buffer, 48).expect("read again");
        assert!(kept.iter().all(|path| !path.exists()), "removed at last");
        assert_eq!(cache.bytes(), 16);
    }

    /// Past its size the cache drops the least recently used ranges.
    #[test]
    fn the_least_recently_used_ranges_go_first() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = counted();
        let cache = DiskCache::open(directory.path(), 48).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(1), file.clone());
        let mut buffer = [0; 16];
        for offset in [0, 16, 32] {
            cached.read_exact_at(&mut buffer, offset).expect("read");
        }
        cached.read_exact_at(&mut buffer, 0).expect("used again");
        cached
            .read_exact_at(&mut buffer, 48)
            .expect("past the size");
        assert_eq!(cache.bytes(), 48);
        let reads = file.reads.load(Ordering::Relaxed);
        cached.read_exact_at(&mut buffer, 0).expect("kept");
        assert_eq!(file.reads.load(Ordering::Relaxed), reads);
        cached.read_exact_at(&mut buffer, 16).expect("dropped");
        assert_eq!(file.reads.load(Ordering::Relaxed), reads + 1);
    }

    /// The count of the bytes fetched of a file goes with its last range.
    #[test]
    fn a_files_count_of_fetched_bytes_goes_with_its_last_range() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 16).expect("cache");
        let mut buffer = [0; 16];
        for root in [1, 2] {
            cache
                .wrap(B256::repeat_byte(root), counted())
                .read_exact_at(&mut buffer, 0)
                .expect("read");
        }
        assert_eq!(
            cache.lock().fetched.len(),
            1,
            "the file whose range is kept"
        );
    }

    /// Ranges written or touched inside [`crate::pinning`] stay in the cache
    /// even when heavy unpinned traffic triggers LRU eviction.
    #[test]
    fn pinned_ranges_survive_unpinned_lru_eviction() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = counted();
        let cache = DiskCache::open(directory.path(), 48).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(2), file.clone());
        let mut buffer = [0; 16];

        // Pin offset 0, then upgrade an already-cached range at offset 16 to pinned.
        crate::pinning(|| cached.read_exact_at(&mut buffer, 0)).expect("pinned read");
        cached
            .read_exact_at(&mut buffer, 16)
            .expect("unpinned read");
        assert_eq!(cache.pinned_bytes(), 16);
        assert_eq!(cache.pinned_count(), 1);
        let reads_before_upgrade = file.reads.load(Ordering::Relaxed);
        crate::pinning(|| cached.read_exact_at(&mut buffer, 16)).expect("upgrade to pinned");
        assert_eq!(
            file.reads.load(Ordering::Relaxed),
            reads_before_upgrade,
            "upgrading an existing cached range must not re-fetch"
        );
        assert_eq!(cache.pinned_bytes(), 32);
        assert_eq!(cache.pinned_count(), 2);

        // Flood with unpinned ranges well past `max_bytes` (48).
        for offset in [32, 48, 64, 80, 96] {
            cached
                .read_exact_at(&mut buffer, offset)
                .expect("unpinned flood");
        }
        assert_eq!(cache.bytes(), 48);
        assert_eq!(cache.pinned_bytes(), 32);

        // Both pinned ranges still answer from disk with zero upstream reads.
        let reads = file.reads.load(Ordering::Relaxed);
        cached.read_exact_at(&mut buffer, 0).expect("pinned 0 kept");
        cached
            .read_exact_at(&mut buffer, 16)
            .expect("pinned 16 kept");
        assert_eq!(file.reads.load(Ordering::Relaxed), reads);
    }

    /// Even when pinned ranges alone exceed `max_bytes`, the cache still
    /// respects its hard disk budget.
    #[test]
    fn pinned_ranges_still_respect_max_bytes_budget() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = counted();
        let cache = DiskCache::open(directory.path(), 32).expect("cache");
        let cached = cache.wrap(B256::repeat_byte(3), file);
        let mut buffer = [0; 16];
        crate::pinning(|| {
            for offset in [0, 16, 32, 48] {
                cached.read_exact_at(&mut buffer, offset).expect("pinned");
            }
        });
        assert!(cache.bytes() <= cache.max_bytes());
        assert!(cache.pinned_bytes() <= cache.max_bytes());
    }

    /// The byte at `at` of a [`Patterned`] file.
    fn pattern(at: u64) -> u8 {
        (at % 251) as u8
    }

    /// `file` as a pack that `cache` reads.
    fn pack(cache: &Arc<DiskCache>, file: &Arc<Patterned>) -> Arc<dyn RangeRead> {
        cache.wrap_pack(B256::repeat_byte(4), file.clone())
    }

    /// The names of the files kept of the pack [`pack`] reads.
    fn kept_parts(directory: &Path) -> Vec<String> {
        let directory = directory.join(format!("{:x}", B256::repeat_byte(4)));
        let mut names: Vec<_> = fs::read_dir(directory)
            .into_iter()
            .flatten()
            .map(|entry| entry.expect("entry").file_name().into_string())
            .map(|name| name.expect("a name"))
            .collect();
        names.sort();
        names
    }

    /// The ranges of a pack that start in one part of it share a file, from
    /// which they are read after a restart too; a range within one that was
    /// read is none of its own, wherever the part ends.
    #[test]
    fn ranges_of_a_pack_share_the_file_of_their_part() {
        const LENGTH: usize = 1_000;
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(3 * usize::try_from(PART_BYTES).expect("length"));
        let cache = DiskCache::open(directory.path(), 1 << 30).expect("cache");
        let read = |file: &Arc<dyn RangeRead>, offset: u64, length: usize| {
            let mut buffer = vec![0; length];
            file.read_exact_at(&mut buffer, offset).expect("read");
            let expected: Vec<_> = (offset..).take(length).map(pattern).collect();
            assert!(buffer == expected, "{length} bytes at {offset}");
        };
        let ranges = [
            (5_000, LENGTH),
            (0, LENGTH),
            (9_000, LENGTH),
            // Holds the third, and goes on into the next part.
            (8_000, 4 * LENGTH),
            (PART_BYTES - 1_500, 4 * LENGTH),
            (2 * PART_BYTES + 7, LENGTH),
        ];
        let within = [
            (9_000, LENGTH),
            (11_000, LENGTH),
            (PART_BYTES - 1_500, LENGTH),
            (PART_BYTES - 500, LENGTH),
            (PART_BYTES + 1_500, LENGTH),
        ];
        let cached = pack(&cache, &file);
        for (offset, length) in ranges {
            read(&cached, offset, length);
        }
        assert_eq!(file.reads(), ranges.len());
        let bytes: usize = ranges.iter().map(|(_, length)| length + HEADER_BYTES).sum();
        assert_eq!(cache.bytes(), bytes as u64);
        assert_eq!(kept_parts(directory.path()), ["part-0", "part-2"]);
        let reopened = DiskCache::open(directory.path(), 1 << 30).expect("cache");
        assert_eq!(reopened.bytes(), bytes as u64);
        for cached in [cached, pack(&reopened, &file)] {
            for (offset, length) in ranges.into_iter().chain(within) {
                read(&cached, offset, length);
            }
        }
        assert_eq!(file.reads(), ranges.len(), "every range was kept");
        read(&pack(&reopened, &file), PART_BYTES + 5_000, LENGTH);
        assert_eq!(file.reads(), ranges.len() + 1, "one no range holds");
        read(&pack(&reopened, &file), 5_500, LENGTH);
        assert_eq!(file.reads(), ranges.len() + 2, "one held in part");
    }

    /// Past the ranges it lists at once a cache forgets the parts nobody
    /// uses: a write on its way to another is not in its file yet.
    #[test]
    fn a_part_in_use_stays_listed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let used = Arc::default();
        let mut index = cache.lock();
        index.parts.insert("used".into(), Arc::clone(&used));
        index.parts.insert("idle".into(), Arc::default());
        index.list(LISTED_RANGES + 1);
        assert!(index.parts.keys().eq([Path::new("used")]));
    }

    /// A part whose last write a stop interrupted holds the ranges before
    /// it, and takes others in its place.
    #[test]
    fn a_part_cut_short_keeps_its_whole_ranges() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(usize::try_from(PART_BYTES).expect("length"));
        let read = |cached: &Arc<dyn RangeRead>, offset| {
            let mut buffer = [0; 100];
            cached.read_exact_at(&mut buffer, offset).expect("read");
            let expected: Vec<_> = (offset..).take(100).map(pattern).collect();
            assert_eq!(buffer[..], expected);
        };
        let open = || DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let cached = pack(&open(), &file);
        for offset in [0, 200, 400] {
            read(&cached, offset);
        }
        let path = directory
            .path()
            .join(format!("{:x}", B256::repeat_byte(4)))
            .join("part-0");
        let part = fs::File::options().write(true).open(path).expect("part");
        part.set_len(3 * 108 - 50).expect("cut");
        let cached = pack(&open(), &file);
        for offset in [0, 200] {
            read(&cached, offset);
        }
        assert_eq!(file.reads(), 3);
        for offset in [400, 600] {
            read(&cached, offset);
        }
        assert_eq!(file.reads(), 5);
        let cached = pack(&open(), &file);
        for offset in [0, 200, 400, 600] {
            read(&cached, offset);
        }
        assert_eq!(file.reads(), 5, "all kept");
    }

    /// Past its size the cache drops whole parts, the least recently used
    /// first and pinned ones last; one whose bytes failed their check goes
    /// too.
    #[test]
    fn parts_go_as_ranges_do() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = patterned(3 * usize::try_from(PART_BYTES).expect("length"));
        let entry = 100 + HEADER_BYTES as u64;
        let cache = DiskCache::open(directory.path(), 4 * entry).expect("cache");
        let cached = pack(&cache, &file);
        let mut buffer = [0; 100];
        let mut read = |offset| cached.read_exact_at(&mut buffer, offset).expect("read");
        crate::pinning(|| read(0));
        read(PART_BYTES);
        read(PART_BYTES + 500);
        read(2 * PART_BYTES);
        assert_eq!((cache.bytes(), cache.pinned_bytes()), (4 * entry, entry));
        read(PART_BYTES);
        read(2 * PART_BYTES + 500);
        assert_eq!(kept_parts(directory.path()), ["part-0", "part-2"]);
        assert_eq!(cache.bytes(), 3 * entry);
        let reads = file.reads();
        for offset in [0, 2 * PART_BYTES, 2 * PART_BYTES + 500] {
            read(offset);
        }
        assert_eq!(file.reads(), reads);
        cached.forget(0, 100);
        assert_eq!(kept_parts(directory.path()), ["part-2"]);
        read(0);
        read(0);
        assert_eq!(file.reads(), reads + 1, "kept again");
    }
}
