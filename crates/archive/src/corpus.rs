//! The corpus side of a read: era files newest first, back to a floor.

use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, OnceLock, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
};

use alloy_primitives::{Address, B256};
use leani_retro_bal::{
    AddressIndex, BLOCKS_PER_ERA, ChangeValue, CorpusError, EraFile, FORMAT, Field, KeyIndex,
    Listing, Manifest, ManifestFile, RangeRead, RecordCache, Slots, StorageUnit,
};
use serde::{Deserialize, Serialize};

use leani_retro_bal::Lru;

use crate::{ArchiveError, At};

/// Era files held open at once, each with a file descriptor: every era of
/// Mainnet, as a file closed and opened again reads its footer, index top
/// and filter chunk hashes again.
const OPEN_FILES: usize = 4_096;
/// Bytes of decoded index pages, key units and filter chunks kept across
/// reads.
const CACHE_BYTES: u64 = 512 << 20;

/// Threads the archive's reads run at once beside their callers', across
/// the process: reads side by side, each walk checking its filters at once,
/// would otherwise ask the system for thousands.
static SPARE_THREADS: AtomicUsize = AtomicUsize::new(512);
/// What a storage read whole may take: slots at most `span` children of one
/// level of a file's key index apart, in units of `file_bytes` a file and
/// `bytes` over all files.
pub(crate) struct WholeStorage {
    span: usize,
    file_bytes: u64,
    bytes: u64,
}

impl WholeStorage {
    /// For a call that walks a list, of unknown length: a registry of two
    /// thousand slots lies in under 100 KiB of units over all its files.
    pub(crate) const LIST: Self = Self {
        span: 4,
        file_bytes: 1 << 20,
        bytes: u64::MAX,
    };

    /// For a reader that wants `slots` of the storage's slots: each read
    /// alone is a walk over the files of several requests, so the storage
    /// may take 32 KiB of units a wanted slot, and lie the wider in an
    /// index the more are wanted.
    pub(crate) fn wanted(slots: usize) -> Self {
        let bytes = (slots as u64).saturating_mul(32 << 10);
        Self {
            span: (slots / 16).clamp(4, 64),
            file_bytes: bytes,
            bytes,
        }
    }
}

/// Files a whole storage is planned from at once.
const WHOLE_STORAGE_READS: usize = 16;
/// Units of a whole storage read at once.
const WHOLE_STORAGE_UNITS: usize = 64;

/// Some of the spare threads, given back when dropped.
#[derive(Debug)]
pub struct SpareThreads(usize);

impl SpareThreads {
    /// Up to `wanted` of the spare threads: as many as are spare, maybe none.
    #[must_use]
    pub fn take(wanted: usize) -> Self {
        let mut taken = 0;
        let _ = SPARE_THREADS.try_update(Ordering::AcqRel, Ordering::Acquire, |spare| {
            taken = spare.min(wanted);
            Some(spare - taken)
        });
        Self(taken)
    }

    #[must_use]
    pub const fn count(&self) -> usize {
        self.0
    }
}

impl Drop for SpareThreads {
    fn drop(&mut self) {
        SPARE_THREADS.fetch_add(self.0, Ordering::AcqRel);
    }
}

/// `work` of each of `items`, in order, on up to `threads` threads at once,
/// the caller's among them, each under the caller's [`crate::Stop`]. The
/// caller does a share of the work, so one item takes no thread: a thread
/// made for work that waits on nothing costs more than the work. A caller
/// that may not wait does all of it: its threads would wait.
pub(crate) fn on_threads<T: Sync, R: Send>(
    items: &[T],
    threads: &SpareThreads,
    work: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    let spawned = threads.count().min(items.len()).saturating_sub(1);
    if spawned == 0 || !crate::waits() {
        return items.iter().map(&work).collect();
    }
    let next = AtomicUsize::new(0);
    let stop = crate::Stop::current().unwrap_or_default();
    let pin = crate::is_pinning();
    let share = || {
        let mut done = Vec::new();
        loop {
            let index = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(index) else {
                break done;
            };
            done.push((index, work(item)));
        }
    };
    let mut done: Vec<(usize, R)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..spawned)
            .map(|_| {
                scope.spawn(|| stop.enter(|| if pin { crate::pinning(share) } else { share() }))
            })
            .collect();
        let mut done = share();
        for worker in workers {
            done.extend(
                worker
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            );
        }
        done
    });
    done.sort_by_key(|(index, _)| *index);
    done.into_iter().map(|(_, result)| result).collect()
}

#[cfg(test)]
mod thread_tests {
    use std::{
        sync::{
            Arc, Condvar, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use super::{Opened, SpareThreads, on_threads};

    /// A thread that may not wait makes none that would: it does the work
    /// itself.
    #[test]
    fn a_thread_that_may_not_wait_does_the_work_itself() {
        let here = std::thread::current().id();
        let threads = SpareThreads::take(4);
        let readers = crate::without_waiting(|| {
            on_threads(&[(); 4], &threads, |()| std::thread::current().id())
        });
        assert_eq!(readers, [here; 4]);
    }

    /// A read that may not wait takes a file a read opened, and opens none.
    #[test]
    fn a_read_that_may_not_wait_opens_no_file() {
        let opened = Opened::default();
        let unwaited = || crate::without_waiting(|| opened.get_or(|| unreachable!("an open")));
        assert!(unwaited().is_err());
        opened.get_or(|| Ok(7_u8)).expect("opened");
        assert_eq!(**unwaited().expect("opened before"), 7);
    }

    /// A file two reads need at once is opened by one of them: the other
    /// waits for that open and takes its file.
    #[test]
    fn a_file_two_reads_need_at_once_is_opened_once() {
        let opened = Opened::default();
        let opens = AtomicUsize::new(0);
        let gate = (Mutex::new(false), Condvar::new());
        let open = || {
            opens.fetch_add(1, Ordering::Relaxed);
            let open = gate.0.lock().expect("gate");
            drop(gate.1.wait_while(open, |open| !*open).expect("gate"));
            Ok(7_u8)
        };
        std::thread::scope(|scope| {
            let readers = [(); 2].map(|()| scope.spawn(|| opened.get_or(open)));
            // No event tells that the second read waits: it gets the time
            // in which it would have started an open of its own.
            let waited = Instant::now() + Duration::from_millis(200);
            while opens.load(Ordering::Relaxed) < 2 && Instant::now() < waited {
                std::thread::sleep(Duration::from_millis(2));
            }
            *gate.0.lock().expect("gate") = true;
            gate.1.notify_all();
            let [first, second] = readers.map(|reader| reader.join().expect("reader"));
            assert!(Arc::ptr_eq(first.expect("first"), second.expect("second")));
        });
        assert_eq!(opens.load(Ordering::Relaxed), 1);
    }

    /// Work on spare threads, or on the caller's without any, comes back in
    /// the items' order.
    /// The caller does a share of the work: one item takes no thread, and
    /// of four that wait for each other three threads and the caller read
    /// one each.
    #[test]
    fn the_caller_does_a_share_of_the_work() {
        let here = std::thread::current().id();
        let threads = SpareThreads::take(4);
        assert_eq!(threads.count(), 4, "the readers below wait for four");
        let reader = |()| std::thread::current().id();
        assert_eq!(on_threads(&[()], &threads, |()| reader(())), [here]);
        let together = std::sync::Barrier::new(4);
        let readers = on_threads(&[(); 4], &threads, |()| {
            together.wait();
            reader(())
        });
        assert!(readers.contains(&here), "{readers:?}");
    }

    #[test]
    fn work_on_spare_threads_or_none_comes_back_in_order() {
        let items: Vec<u64> = (0..100).collect();
        for wanted in [0, 4] {
            let threads = SpareThreads::take(wanted);
            assert!(threads.count() <= wanted);
            assert_eq!(
                on_threads(&items, &threads, |item| item * 2),
                items.iter().map(|item| item * 2).collect::<Vec<_>>()
            );
        }
    }

    /// Work on spare threads stops with the stop of the thread that asked
    /// for it, as work on that thread does.
    #[test]
    fn work_on_spare_threads_stops_with_its_callers_stop() {
        let items: Vec<u64> = (0..8).collect();
        let stop = crate::Stop::default();
        stop.stop();
        let threads = SpareThreads::take(4);
        assert!(threads.count() > 0, "spare threads");
        let checked =
            stop.enter(|| on_threads(&items, &threads, |_| crate::Stop::check_current().is_err()));
        assert!(checked.into_iter().all(|stopped| stopped));
    }
}

/// Opens the file a corpus lists under `name`, to read by range.
pub type Opener = dyn Fn(&str) -> std::io::Result<Arc<dyn RangeRead>> + Send + Sync;

/// [`Periods::format`].
pub const PERIODS_FORMAT: &str = "leani.retro-bal.periods.v1";
/// The manifest's file name in a periods directory.
pub const PERIODS_MANIFEST: &str = "periods.json";

/// Period files of a corpus: each holds the last change of every key over
/// consecutive era files, so a read crosses it with one lookup. One that
/// starts at genesis is a base: the state after its last block.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Periods {
    pub format: String,
    /// The chain of the corpus the periods were compacted from; a corpus
    /// of another chain refuses them.
    pub chain_id: u64,
    /// Orders the manifest's generations, as [`leani_retro_bal::Manifest::sequence`]
    /// does a corpus's.
    #[serde(default)]
    pub sequence: u64,
    /// As [`leani_retro_bal::Manifest::piece_bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub piece_bytes: Option<u64>,
    /// In block order; each starts and ends where a corpus file does.
    pub files: Vec<ManifestFile>,
    /// The address index of the corpus's era files from its first on, which
    /// an address's activity reads instead of every era's address filter, in
    /// segments that follow each other: each new era changes the last one
    /// alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub address_indexes: Vec<ManifestFile>,
    /// Key indexes, each of consecutive era files of the corpus and none of
    /// an era another covers: a key's read inside the eras one covers opens
    /// the eras it lists for the key instead of asking each era's key filter.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keys: Vec<ManifestFile>,
    /// The bases whose state root, recomputed from their keys, matched their
    /// last header when built. Only a Mainnet base before block 14,049,881
    /// is listed without that check, and a replay starts from no such base.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checked: Vec<String>,
}

impl Periods {
    /// Read `directory`'s periods manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest cannot be read or is of another
    /// format.
    pub fn read(directory: &Path) -> Result<Self, ArchiveError> {
        let path = directory.join(PERIODS_MANIFEST);
        let bytes = std::fs::read(&path).map_err(|source| CorpusError::Io {
            path: path.clone(),
            source,
        })?;
        Self::parse(&bytes)
            .map_err(|error| ArchiveError::Invalid(format!("{}: {error}", path.display())))
    }

    /// The periods manifest `bytes` hold.
    ///
    /// # Errors
    ///
    /// Returns an error for bytes that are no periods manifest of this
    /// format.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        use leani_retro_bal::is_rooted;

        let periods: Self = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if periods.format != PERIODS_FORMAT {
            return Err(format!("format {} is not {PERIODS_FORMAT}", periods.format));
        }
        let misnamed = periods.files.iter().find(|file| {
            !is_rooted(&file.name, &file.root, "erarb")
                || file
                    .sidecar
                    .as_ref()
                    .is_some_and(|sidecar| !is_rooted(&sidecar.name, &sidecar.root, "erarbs"))
                || file
                    .reads
                    .as_ref()
                    .is_some_and(|reads| !is_rooted(&reads.name, &reads.root, "erarbr"))
        });
        if let Some(file) = misnamed {
            return Err(format!("{} is not named by its root", file.name));
        }
        // An index is one file: a sidecar or reads file listed with it would
        // be a name nothing checks.
        if let Some(index) = periods
            .address_indexes
            .iter()
            .chain(&periods.keys)
            .find(|index| {
                !is_rooted(&index.name, &index.root, "index")
                    || index.sidecar.is_some()
                    || index.reads.is_some()
            })
        {
            return Err(format!("{} is not an index named by its root", index.name));
        }
        Ok(periods)
    }
}

/// What a read that may not wait fails with at a file no read opened yet.
fn unopened() -> ArchiveError {
    CorpusError::Io {
        path: PathBuf::new(),
        source: crate::would_wait(),
    }
    .into()
}

/// A file opened by the first read that needs it. Reads that need it
/// meanwhile wait for that open: over a network an open reads the file's
/// end, megabytes of a period's, which each would fetch again.
#[derive(Debug)]
pub(crate) struct Opened<T> {
    file: OnceLock<Arc<T>>,
    opening: Mutex<bool>,
    changed: Condvar,
}

struct Opening<'a, T>(&'a Opened<T>);

impl<T> Drop for Opening<'_, T> {
    fn drop(&mut self) {
        *self
            .0
            .opening
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = false;
        self.0.changed.notify_all();
    }
}

impl<T> Default for Opened<T> {
    fn default() -> Self {
        Self {
            file: OnceLock::new(),
            opening: Mutex::new(false),
            changed: Condvar::new(),
        }
    }
}

impl<T> Opened<T> {
    /// Whether a read opened the file.
    pub(crate) fn is_open(&self) -> bool {
        self.file.get().is_some()
    }

    /// The file, which `open` opens unless a read did before. A failed
    /// open leaves it to the next read.
    pub(crate) fn get_or(
        &self,
        open: impl FnOnce() -> Result<T, ArchiveError>,
    ) -> Result<&Arc<T>, ArchiveError> {
        if let Some(file) = self.file.get() {
            return Ok(file);
        }
        if !crate::waits() {
            return Err(unopened());
        }
        let mut opening = self.opening.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            crate::Stop::check_current()?;
            if let Some(file) = self.file.get() {
                return Ok(file);
            }
            if !*opening {
                *opening = true;
                break;
            }
            // A short RPC deadline must not inherit another reader's timeout.
            opening = self
                .changed
                .wait_timeout(opening, crate::STOP_CHECK)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        drop(opening);
        let _opening = Opening(self);
        let file = open()?;
        Ok(self.file.get_or_init(|| Arc::new(file)))
    }
}

/// A segment of the address index listed for a corpus, opened when a read
/// first needs it.
struct Indexed {
    listed: ManifestFile,
    /// The positions of the first and last file it covers.
    files: (usize, usize),
    opened: Opened<AddressIndex>,
}

/// A key index listed for a corpus, opened when a read first needs it.
struct Keyed {
    listed: ManifestFile,
    /// The positions of the first and last file it covers.
    files: (usize, usize),
    opened: Opened<KeyIndex>,
}

/// A period file listed for a corpus, opened when a read first needs it.
struct Period {
    listed: ManifestFile,
    opened: Opened<EraFile>,
}

impl Period {
    /// The period file, opened by `opener` as a period or base of chain
    /// `chain_id`, checked against the root its manifest lists and by
    /// `check`.
    fn file(
        &self,
        opener: &Opener,
        location: &Path,
        chain_id: u64,
        check: impl FnOnce(&ManifestFile, &EraFile) -> Result<(), ArchiveError>,
    ) -> Result<Arc<EraFile>, ArchiveError> {
        let file = self.opened.get_or(|| {
            let era =
                EraFile::open_listed(opener, location, &self.listed, Listing::Periods, chain_id)?;
            check(&self.listed, &era)?;
            Ok(era)
        });
        file.cloned()
    }
}

type OpenEras = Lru<usize, Arc<Opened<EraFile>>>;

/// A corpus's manifest and its era files, each opened when a read first
/// needs it.
pub struct Corpus {
    location: PathBuf,
    chain_id: u64,
    files: Vec<ManifestFile>,
    /// The base the corpus continues, which its periods must list.
    base: Option<leani_retro_bal::ManifestBase>,
    opener: Box<Opener>,
    opened: Mutex<OpenEras>,
    /// By the last block of each; of two that end together, the longer.
    periods: BTreeMap<u64, Period>,
    /// The bases whose state root matched their last header, which alone
    /// may end a read.
    checked: std::collections::BTreeSet<String>,
    /// Kept with the periods, and opened as they are: the address index's
    /// segments in era order, from the corpus's first file on.
    addresses: Vec<Indexed>,
    /// Kept as the address index is, by the last block of each.
    keys: BTreeMap<u64, Keyed>,
    /// Where the periods are, with what opens them.
    period_files: Option<(PathBuf, Box<Opener>)>,
    cache: RecordCache,
    /// Files whose key filters a read checks at once, ahead of its walk: a
    /// remote file's filter chunk costs a round trip.
    prefetch: usize,
}

impl std::fmt::Debug for Corpus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Corpus")
            .field("location", &self.location)
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl Corpus {
    /// The corpus in `directory`.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory holds no valid manifest of a
    /// corpus that keeps every account.
    pub fn open(directory: &Path) -> Result<Self, ArchiveError> {
        let manifest = Manifest::read(directory)?.ok_or_else(|| {
            ArchiveError::Invalid(format!("{} holds no corpus manifest", directory.display()))
        })?;
        let base = directory.to_owned();
        Self::with_manifest(
            manifest,
            directory.to_owned(),
            Box::new(move |name| {
                let file: Arc<dyn RangeRead> = Arc::new(std::fs::File::open(base.join(name))?);
                Ok(file)
            }),
        )
    }

    /// The corpus `manifest` lists, its files opened by `opener`; `location`
    /// names it in errors.
    ///
    /// # Errors
    ///
    /// Returns an error for a manifest of another format or of a corpus that
    /// keeps only some accounts, whose reads would miss the others.
    pub fn with_manifest(
        manifest: Manifest,
        location: PathBuf,
        opener: Box<Opener>,
    ) -> Result<Self, ArchiveError> {
        if manifest.format != FORMAT {
            return Err(ArchiveError::Invalid(format!(
                "the corpus has format {}, not {FORMAT}",
                manifest.format
            )));
        }
        if !manifest.owners.is_empty() || !manifest.contracts.is_empty() {
            return Err(ArchiveError::Invalid(
                "the corpus keeps only some accounts; an archive needs every one".to_owned(),
            ));
        }
        let first = manifest.base.as_ref().map_or(0, |base| base.last_block + 1);
        if manifest
            .files
            .first()
            .is_none_or(|file| file.first_block != first)
        {
            return Err(ArchiveError::Invalid(
                if manifest.base.is_some() {
                    "the corpus does not start after the base it continues"
                } else {
                    "the corpus does not start at genesis"
                }
                .to_owned(),
            ));
        }
        Ok(Self {
            location,
            chain_id: manifest.chain_id,
            files: manifest.files,
            base: manifest.base,
            opener,
            opened: Mutex::new(Lru::new(OPEN_FILES)),
            periods: BTreeMap::new(),
            checked: std::collections::BTreeSet::new(),
            addresses: Vec::new(),
            keys: BTreeMap::new(),
            period_files: None,
            cache: RecordCache::new(CACHE_BYTES),
            prefetch: 1,
        })
    }

    /// Read across the period files `periods` lists in `directory`.
    ///
    /// # Errors
    ///
    /// Returns an error for a period that does not start and end where the
    /// corpus's files do, and for an address index that does not start at
    /// genesis or end where a corpus file does.
    pub fn with_periods(self, directory: &Path, periods: Periods) -> Result<Self, ArchiveError> {
        let base = directory.to_owned();
        self.with_period_files(
            periods,
            directory.to_owned(),
            Box::new(move |name| {
                let file: Arc<dyn RangeRead> = Arc::new(std::fs::File::open(base.join(name))?);
                Ok(file)
            }),
        )
    }

    /// Read across the period files `periods` lists, opened by `opener`;
    /// `location` names them in errors.
    ///
    /// # Errors
    ///
    /// As [`Self::with_periods`].
    pub fn with_period_files(
        mut self,
        periods: Periods,
        location: PathBuf,
        opener: Box<Opener>,
    ) -> Result<Self, ArchiveError> {
        if periods.chain_id != self.chain_id {
            return Err(ArchiveError::Invalid(format!(
                "the periods are of chain {}, the corpus of chain {}",
                periods.chain_id, self.chain_id
            )));
        }
        self.checked = periods.checked.into_iter().collect();
        for listed in periods.files {
            if let Some(base) = self.base.as_ref().filter(|base| base.name == listed.name) {
                if listed.first_block != 0
                    || listed.last_block != base.last_block
                    || listed.last_hash != base.last_hash
                    || listed.content_root != Some(base.content_root)
                {
                    return Err(ArchiveError::Invalid(format!(
                        "{} is not the base the corpus continues",
                        listed.name
                    )));
                }
                self.periods.insert(
                    listed.last_block,
                    Period {
                        listed,
                        opened: Opened::default(),
                    },
                );
                continue;
            }
            // A corpus continuing a base lists the bases of the years after
            // it too, each from genesis.
            let later_base = self
                .base
                .as_ref()
                .is_some_and(|base| listed.first_block == 0 && listed.last_block > base.last_block);
            let starts = later_base
                || self
                    .files
                    .iter()
                    .any(|file| file.first_block == listed.first_block);
            let ends = self
                .files
                .iter()
                .any(|file| file.last_block == listed.last_block);
            if !starts || !ends || listed.first_block >= listed.last_block {
                return Err(ArchiveError::Invalid(format!(
                    "period {} does not span whole corpus files",
                    listed.name
                )));
            }
            let longer = self
                .periods
                .get(&listed.last_block)
                .is_none_or(|kept| listed.first_block < kept.listed.first_block);
            if longer {
                self.periods.insert(
                    listed.last_block,
                    Period {
                        listed,
                        opened: Opened::default(),
                    },
                );
            }
        }
        self.list_addresses(periods.address_indexes)?;
        self.list_keys(periods.keys)?;
        self.period_files = Some((location, opener));
        Ok(self)
    }

    /// Candidate files in ascending order, and the first position without
    /// index coverage. From there each file needs its own filter check.
    pub(crate) fn address_files(
        &self,
        account: &leani_primitives::Address,
        first: usize,
        last: usize,
    ) -> Result<(Vec<usize>, usize), ArchiveError> {
        if first > last {
            return Ok((Vec::new(), 0));
        }
        let (mut files, covered) = self
            .indexed_files(account, first, last)?
            .unwrap_or_default();
        files.extend(first.max(covered)..=last);
        Ok((files, covered))
    }

    /// The files the index lists in the requested interval and the first
    /// position past its coverage. A segment a newer release removed
    /// makes the walk fall back to file filters.
    pub(crate) fn indexed_files(
        &self,
        account: &leani_primitives::Address,
        first: usize,
        last: usize,
    ) -> Result<Option<(Vec<usize>, usize)>, ArchiveError> {
        let Some(end) = self.addresses.last() else {
            return Ok(None);
        };
        let read = || {
            let mut files = Vec::new();
            let start = self
                .addresses
                .partition_point(|index| index.files.1 < first);
            for indexed in &self.addresses[start..] {
                if indexed.files.0 > last {
                    break;
                }
                crate::Stop::check_current()?;
                let index = self.address_index(indexed)?;
                files.extend(
                    index
                        .eras(account, &self.cache)?
                        .into_iter()
                        .filter_map(|era| self.file_of(era * BLOCKS_PER_ERA))
                        .filter(|position| (first..=last).contains(position)),
                );
            }
            Ok((files, end.files.1 + 1))
        };
        unless_gone(read())
    }

    /// The segment `indexed` of the address index, opened and checked
    /// against the corpus files it is listed for.
    fn address_index(&self, indexed: &Indexed) -> Result<Arc<AddressIndex>, ArchiveError> {
        let opened = indexed.opened.get_or(|| {
            let (location, opener) = self.period_files.as_ref().ok_or_else(|| {
                ArchiveError::Invalid("an address index without its files".to_owned())
            })?;
            let path = location.join(&indexed.listed.name);
            let reader = opener(&indexed.listed.name).map_err(|source| CorpusError::Io {
                path: path.clone(),
                source,
            })?;
            let index = AddressIndex::open(reader, &path, &indexed.listed.root)?;
            let (first, last) = indexed.files;
            let roots: Vec<_> = self.files[first..=last]
                .iter()
                .map(|file| file.content_root.unwrap_or(file.root))
                .collect();
            if index.first_era() != self.files[first].first_block / BLOCKS_PER_ERA
                || !index.covers(&roots)
            {
                return Err(ArchiveError::Invalid(format!(
                    "address index {} describes other era files than the corpus's",
                    indexed.listed.name
                )));
            }
            Ok(index)
        });
        opened.cloned()
    }

    /// Take `segments`, the address index a periods manifest lists.
    ///
    /// # Errors
    ///
    /// Returns an error for segments that do not follow each other over
    /// whole corpus files from the corpus's first.
    fn list_addresses(&mut self, segments: Vec<ManifestFile>) -> Result<(), ArchiveError> {
        let mut next = 0;
        for listed in segments {
            let starts = self
                .files
                .get(next)
                .is_some_and(|file| file.first_block == listed.first_block);
            let last = self
                .files
                .iter()
                .position(|file| file.last_block == listed.last_block)
                .filter(|last| starts && *last >= next);
            let Some(last) = last else {
                return Err(ArchiveError::Invalid(format!(
                    "address index {} and the segments before it do not follow each other over \
                     whole corpus files from the corpus's first",
                    listed.name
                )));
            };
            self.addresses.push(Indexed {
                listed,
                files: (next, last),
                opened: Opened::default(),
            });
            next = last + 1;
        }
        Ok(())
    }

    /// Take `keys`, the key indexes a periods manifest lists.
    ///
    /// # Errors
    ///
    /// Returns an error for one that does not start and end where corpus
    /// files do, or covers a file another covers.
    fn list_keys(&mut self, keys: Vec<ManifestFile>) -> Result<(), ArchiveError> {
        for listed in keys {
            let position = |starts: bool| {
                self.files.iter().position(|file| {
                    if starts {
                        file.first_block == listed.first_block
                    } else {
                        file.last_block == listed.last_block
                    }
                })
            };
            let files = position(true).zip(position(false));
            let Some(files) = files.filter(|(first, last)| {
                first <= last
                    && self
                        .keys
                        .values()
                        .all(|other| other.files.1 < *first || *last < other.files.0)
            }) else {
                return Err(ArchiveError::Invalid(format!(
                    "key index {} does not span whole corpus files no other covers",
                    listed.name
                )));
            };
            self.keys.insert(
                listed.last_block,
                Keyed {
                    listed,
                    files,
                    opened: Opened::default(),
                },
            );
        }
        Ok(())
    }

    /// The key index a walk reads in place of `step` at `position`: the one
    /// that covers the file the step reads, none for a period.
    fn keyed(&self, step: &Step<'_>, position: usize) -> Option<&Keyed> {
        if !matches!(step, Step::File(_)) {
            return None;
        }
        self.keys
            .range(self.files[position].last_block..)
            .next()
            .map(|(_, keyed)| keyed)
            .filter(|keyed| keyed.files.0 <= position)
    }

    /// The positions of the files `keyed` lists for `account`'s `field`, in
    /// order: each one that changes it, and rarely one more. `None` for an
    /// index whose file is gone, as one a newer release replaced: a read
    /// then asks the filters of the eras it covered.
    ///
    /// # Errors
    ///
    /// Returns an error when the index cannot be read, or describes other
    /// era files than the corpus's.
    fn keyed_files(
        &self,
        keyed: &Keyed,
        account: &leani_primitives::Address,
        field: Field,
    ) -> Result<Option<Vec<usize>>, ArchiveError> {
        unless_gone(self.listed_files(keyed, account, field))
    }

    fn listed_files(
        &self,
        keyed: &Keyed,
        account: &leani_primitives::Address,
        field: Field,
    ) -> Result<Vec<usize>, ArchiveError> {
        let (first, last) = keyed.files;
        let index = keyed.opened.get_or(|| {
            crate::Stop::check_current()?;
            let (location, opener) = self
                .period_files
                .as_ref()
                .ok_or_else(|| ArchiveError::Invalid("a key index without its files".to_owned()))?;
            let path = location.join(&keyed.listed.name);
            let reader = opener(&keyed.listed.name).map_err(|source| CorpusError::Io {
                path: path.clone(),
                source,
            })?;
            let index = KeyIndex::open(reader, &path, &keyed.listed.root)?;
            let roots: Vec<_> = self.files[first..=last]
                .iter()
                .map(|file| file.content_root.unwrap_or(file.root))
                .collect();
            if index.first_era() != self.files[first].first_block / BLOCKS_PER_ERA
                || !index.covers(&roots)
            {
                return Err(ArchiveError::Invalid(format!(
                    "key index {} describes other era files than the corpus's",
                    keyed.listed.name
                )));
            }
            Ok(index)
        })?;
        let first_era = index.first_era();
        Ok(index
            .eras(account, field, &self.cache)?
            .into_iter()
            .filter_map(|era| usize::try_from(era - first_era).ok())
            .map(|era| first + era)
            .collect())
    }

    /// The chain the corpus's manifest names.
    #[must_use]
    pub const fn chain_id(&self) -> u64 {
        self.chain_id
    }

    /// The last block the corpus holds.
    #[must_use]
    pub fn head(&self) -> u64 {
        self.files.last().map_or(0, |file| file.last_block)
    }

    /// The first block the corpus answers at: genesis, or the last block of
    /// the base it continues.
    #[must_use]
    pub fn first_block(&self) -> u64 {
        self.base.as_ref().map_or(0, |base| base.last_block)
    }

    /// Refuse a history read from `block`, before the corpus's first file:
    /// a base it continues holds no history.
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::BeforeStart`] for a block before the first file.
    pub fn check_history(&self, block: u64) -> Result<(), ArchiveError> {
        let first = self.files.first().map_or(0, |file| file.first_block);
        if block < first {
            return Err(ArchiveError::BeforeStart { block, first });
        }
        Ok(())
    }

    /// The base the corpus continues.
    pub(crate) fn base(&self) -> Option<&leani_retro_bal::ManifestBase> {
        self.base.as_ref()
    }

    /// The files of the corpus, in block order.
    #[must_use]
    pub fn files(&self) -> &[ManifestFile] {
        &self.files
    }

    /// The root of every file the corpus reads: its files with their
    /// sidecars and reads files, its periods and its indexes. A disk cache
    /// keeps a file's ranges under its root.
    #[must_use]
    pub fn roots(&self) -> HashSet<B256> {
        let periods = self.periods.values().map(|period| &period.listed);
        let addresses = self.addresses.iter().map(|index| &index.listed);
        let keys = self.keys.values().map(|index| &index.listed);
        self.files
            .iter()
            .chain(periods)
            .chain(addresses)
            .chain(keys)
            .flat_map(|file| {
                let beside = [&file.sidecar, &file.reads].map(|beside| Some(beside.as_ref()?.root));
                [Some(file.root)].into_iter().chain(beside)
            })
            .flatten()
            .collect()
    }

    /// The cache of decoded records the corpus's reads share.
    #[must_use]
    pub const fn cache(&self) -> &RecordCache {
        &self.cache
    }

    /// The position of the file holding `block`.
    #[must_use]
    pub fn file_of(&self, block: u64) -> Option<usize> {
        let position = self.files.partition_point(|file| file.last_block < block);
        self.files
            .get(position)
            .filter(|file| file.first_block <= block)
            .map(|_| position)
    }

    /// The newest base the corpus reads across, the whole state after its last
    /// block: `None` when no base is listed.
    ///
    /// # Errors
    ///
    /// Returns an error when the base cannot be opened, or is not one of this
    /// corpus with a checked state root.
    pub fn whole_state(&self) -> Result<Option<Arc<EraFile>>, ArchiveError> {
        self.newest_base(At::block(u64::MAX))
            .map(|base| self.open_step(&Step::Period(base)))
            .transpose()
    }

    /// The hash of `block` from an already decoded era header. A miss or
    /// a block outside the immutable eras returns `None` without I/O.
    #[must_use]
    pub fn cached_block_hash(&self, block: u64) -> Option<leani_primitives::BlockHash> {
        let era = self.opened(&Step::File(self.file_of(block)?))?;
        era.cached_block_hash(block, &self.cache)
    }

    /// Files a read takes at once: one where files are read from disk, more
    /// where each read waits on the network, as for a remote corpus.
    #[must_use]
    pub const fn prefetch(&self) -> usize {
        self.prefetch
    }

    /// Fetch up to `files` filters at once ahead of a read's walk.
    #[must_use]
    pub const fn with_prefetch(mut self, files: usize) -> Self {
        self.prefetch = files;
        self
    }

    /// What a walk at `position` reads next for the state at `at`: a period
    /// that ends there and lies wholly within that state, or the position's
    /// own file; and the position after it.
    fn step(&self, position: usize, at: At) -> (Step<'_>, Option<usize>) {
        let last_block = self.files[position].last_block;
        if let Some(period) = self
            .periods
            .get(&last_block)
            .filter(|period| at.includes(period.listed.last_block, u64::MAX))
        {
            let next = self
                .file_of(period.listed.first_block)
                .and_then(|first| first.checked_sub(1));
            return (Step::Period(period), next);
        }
        (Step::File(position), position.checked_sub(1))
    }

    /// The file `step` reads, if a read opened it and none opens it now.
    fn opened(&self, step: &Step<'_>) -> Option<Arc<EraFile>> {
        match step {
            Step::File(position) => self.lock().get(position)?.file.get().cloned(),
            Step::Period(period) => period.opened.file.get().cloned(),
        }
    }

    fn open_step(&self, step: &Step<'_>) -> Result<Arc<EraFile>, ArchiveError> {
        match step {
            Step::File(position) => self.file(*position),
            Step::Period(period) => {
                crate::Stop::check_current()?;
                let (location, opener) = self.period_files.as_ref().ok_or_else(|| {
                    ArchiveError::Invalid("a period without its files".to_owned())
                })?;
                period.file(opener, location, self.chain_id, |listed, era| {
                    self.check_period(listed, era)
                })
            }
        }
    }

    /// Open every period and base the corpus reads across but those
    /// `gone` names, as a read that reaches it opens it, so each passes
    /// what such a read checks of it.
    ///
    /// # Errors
    ///
    /// The first refusal: a file that does not open as its listing names
    /// it, a period or base compacted from other eras than the corpus's, or
    /// a base its listing does not name checked.
    pub fn open_periods(
        &self,
        gone: &std::collections::BTreeSet<String>,
    ) -> Result<(), ArchiveError> {
        for period in self.periods.values() {
            if !gone.contains(&period.listed.name) {
                self.open_step(&Step::Period(period))?;
            }
        }
        Ok(())
    }

    /// Refuse a period or base that is not of this corpus: compacted from
    /// other eras than the corpus files it spans, or a base `checked` does
    /// not name. The base a corpus continues spans no file of it: its
    /// content root, which the manifest names, binds it; a later base names
    /// the eras before the corpus as that base does.
    fn check_period(&self, listed: &ManifestFile, era: &EraFile) -> Result<(), ArchiveError> {
        if era.is_base() && !self.checked.contains(&listed.name) {
            return Err(ArchiveError::Invalid(format!(
                "{} is a base whose state root its listing does not name checked",
                listed.name
            )));
        }
        if self
            .base
            .as_ref()
            .is_some_and(|base| base.name == listed.name)
        {
            return Ok(());
        }
        let before = match self
            .base
            .as_ref()
            .filter(|_| era.is_base() && listed.first_block == 0)
        {
            Some(base) => {
                let continued = self.periods.get(&base.last_block).ok_or_else(|| {
                    ArchiveError::Invalid(format!(
                        "the periods do not list {}, the base the corpus continues",
                        base.name
                    ))
                })?;
                match self.open_step(&Step::Period(continued))?.sources()? {
                    Some((0, roots)) => roots,
                    _ => {
                        return Err(ArchiveError::Invalid(format!(
                            "{}, the base the corpus continues, names no eras from genesis",
                            base.name
                        )));
                    }
                }
            }
            None => Vec::new(),
        };
        let spanned: Vec<alloy_primitives::B256> = before
            .into_iter()
            .chain(
                self.files
                    .iter()
                    .filter(|file| {
                        file.first_block >= listed.first_block
                            && file.last_block <= listed.last_block
                    })
                    .map(|file| file.content_root.unwrap_or_default()),
            )
            .collect();
        match era.sources()? {
            Some((first, roots))
                if first == listed.first_block / leani_retro_bal::BLOCKS_PER_ERA
                    && roots == spanned =>
            {
                Ok(())
            }
            _ => Err(ArchiveError::Invalid(format!(
                "{} was compacted from other eras than the corpus's",
                listed.name
            ))),
        }
    }

    /// Block `number`'s hash from the window of the base the corpus
    /// continues, for a block before its first file: `None` when it
    /// continues none or the window does not reach the block.
    ///
    /// # Errors
    ///
    /// Returns an error when the base cannot be read.
    pub fn base_hash(&self, number: u64) -> Result<Option<alloy_primitives::B256>, ArchiveError> {
        let Some(continued) = &self.base else {
            return Ok(None);
        };
        let Some(base) = self
            .periods
            .values()
            .find(|period| period.listed.name == continued.name)
        else {
            return Ok(None);
        };
        Ok(self
            .open_step(&Step::Period(base))?
            .window_hash(number)?
            .map(|hash| alloy_primitives::B256::from(hash.0)))
    }

    /// Check the key filters of up to [`Self::prefetch`] steps from
    /// `position` on, down to `floor`, at once: their chunks land in the
    /// cache the walk reads them from. The files a key index covers are one
    /// step, the index's lookup. A step whose file is open and whose chunk
    /// is kept or asked for ahead takes no thread: the walk reads it.
    fn prefetch_filters(
        &self,
        mut position: Option<usize>,
        at: At,
        floor: Option<u64>,
        account: &leani_primitives::Address,
        field: Field,
    ) {
        // A read that may not wait starts no request either, nor does one
        // whose job stopped.
        if !crate::waits() || crate::Stop::check_current().is_err() {
            return;
        }
        let mut steps = Vec::new();
        while let Some(at_file) = position
            && steps.len() < self.prefetch
            && floor.is_none_or(|floor| self.files[at_file].last_block > floor)
        {
            let (step, next) = self.step(at_file, at);
            if let Some(keyed) = self.keyed(&step, at_file) {
                steps.push(Ahead::Keys(keyed));
                position = keyed.files.0.checked_sub(1);
            } else {
                steps.push(Ahead::Step(step));
                position = next;
            }
        }
        let (mut seen, mut next_is_left) = (0, false);
        steps.retain(|step| {
            let left = match step {
                Ahead::Keys(_) => true,
                Ahead::Step(step) => !self
                    .opened(step)
                    .is_some_and(|era| era.change_ahead(account, field, &self.cache)),
            };
            next_is_left |= seen == 0 && left;
            seen += 1;
            left
        });
        // A failure shows again when the walk reads the file.
        let read = |step: &Ahead<'_>| match step {
            Ahead::Keys(keyed) => {
                let _ = self.keyed_files(keyed, account, field);
            }
            Ahead::Step(step) => {
                if let Ok(era) = self.open_step(step) {
                    let _ = era.may_change(account, field, &self.cache);
                }
            }
        };
        match &steps[..] {
            [] => {}
            // The step the walk reads next is its own to read. Another is
            // read here, beside the requests ahead of it.
            [step] => {
                if !next_is_left {
                    read(step);
                }
            }
            steps => {
                // Without spare threads the walk reads each filter itself.
                let threads = SpareThreads::take(steps.len());
                if threads.count() > 1 {
                    on_threads(steps, &threads, read);
                }
            }
        }
    }

    /// The file at `position`, opened by the root its manifest lists.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be opened or its footer does
    /// not hash to its root.
    pub fn file(&self, position: usize) -> Result<Arc<EraFile>, ArchiveError> {
        crate::Stop::check_current()?;
        let listed = self
            .files
            .get(position)
            .ok_or_else(|| ArchiveError::Invalid(format!("the corpus lists no file {position}")))?;
        let slot = {
            let mut opened = self.lock();
            if let Some(slot) = opened.get(&position) {
                slot
            } else {
                if !crate::waits() {
                    return Err(unopened());
                }
                let slot = Arc::new(Opened::default());
                opened.insert(position, slot.clone());
                slot
            }
        };
        let opened = slot.get_or(|| {
            Ok(EraFile::open_listed(
                self.opener.as_ref(),
                &self.location,
                listed,
                Listing::Corpus,
                self.chain_id,
            )?)
        });
        opened.cloned()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, OpenEras> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `read` of each of `positions`, in order: on [`Self::prefetch`] threads
    /// at once for a corpus read over the network, one at a time otherwise.
    pub(crate) fn each_file<T: Send>(
        &self,
        positions: &[usize],
        read: impl Fn(usize) -> Result<T, ArchiveError> + Sync,
    ) -> Result<Vec<T>, ArchiveError> {
        if self.prefetch <= 1 {
            return positions.iter().map(|position| read(*position)).collect();
        }
        let mut results = Vec::with_capacity(positions.len());
        for batch in positions.chunks(self.prefetch) {
            let threads = SpareThreads::take(batch.len());
            let reads = on_threads(batch, &threads, |position| {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| read(*position)))
                    .unwrap_or_else(|_| {
                        Err(ArchiveError::Invalid("a file read panicked".to_owned()))
                    })
            });
            for result in reads {
                results.push(result?);
            }
        }
        Ok(results)
    }

    /// Whether the file at `position` may hold `account`'s changes or slots
    /// attributed to it, by its address filter.
    pub(crate) fn may_contain(
        &self,
        position: usize,
        account: leani_primitives::Address,
    ) -> Result<bool, ArchiveError> {
        Ok(self.file(position)?.may_contain(&account, &self.cache)?)
    }

    /// Every slot of `address` written by the block `at` names, with its
    /// value after that block, zero for one written last to zero; `None`
    /// for a storage not read whole, one too large by `limits`. A call that
    /// walks a list a contract keeps as links reads the list's slots one
    /// after another, each a walk over the files since the base, and a
    /// small contract's slots lie side by side in each file.
    ///
    /// The base is asked first: it holds every slot that was not zero at
    /// its last block, so a contract too large for a file is so there, and
    /// is refused before another file is opened for it. Which units hold
    /// the storage comes from index pages; the units are read only once
    /// they are known to be within the limits, all files' at once.
    pub(crate) fn whole_storage(
        &self,
        address: Address,
        at: At,
        limits: &WholeStorage,
    ) -> Result<Option<Slots>, ArchiveError> {
        let account = leani_primitives::Address::new(address.into_array());
        let base = self.periods.range(..=at.block).rev();
        let base = base.map(|(_, period)| period).find(|period| {
            period.listed.first_block == 0 && at.includes(period.listed.last_block, u64::MAX)
        });
        if self.base.is_some() && base.is_none() {
            return Ok(None);
        }
        // The units of a step that hold the storage, from index pages alone.
        let plan = |step: &Step<'_>| {
            let era = self.open_step(step)?;
            let units = era.storage_units(&account, at.block, limits.span, &self.cache)?;
            let units = units.filter(|units| {
                units.iter().map(StorageUnit::bytes).sum::<u64>() <= limits.file_bytes
            });
            Ok::<_, ArchiveError>(units.map(|units| (era, units)))
        };
        let in_base = match base {
            Some(base) => match plan(&Step::Period(base))? {
                Some(units) => Some(units),
                None => return Ok(None),
            },
            None => None,
        };
        let mut steps = Vec::new();
        let mut position = self.file_of(at.block);
        if let Some(last) = position {
            let first = base.map_or(0, |base| {
                self.files
                    .partition_point(|file| file.last_block <= base.listed.last_block)
            });
            let (mut files, _) = self.address_files(&account, first, last)?;
            while let Some(at_file) = position
                && !files.is_empty()
            {
                let (step, next) = self.step(at_file, at);
                // A period can be skipped only if the index rules out
                // every one of its eras since the base.
                let older = next.map_or(0, |end| files.partition_point(|&file| file <= end));
                if older < files.len() {
                    steps.push(step);
                    files.truncate(older);
                }
                position = next;
            }
        }
        let threads = SpareThreads::take(steps.len().min(WHOLE_STORAGE_READS));
        let planned = on_threads(&steps, &threads, plan);
        drop(threads);
        // Newest first, the base last.
        let mut files = Vec::with_capacity(planned.len() + 1);
        for planned in planned {
            let Some(planned) = planned? else {
                return Ok(None);
            };
            files.push(planned);
        }
        files.extend(in_base);
        let units: Vec<(usize, &EraFile, &StorageUnit)> = files
            .iter()
            .enumerate()
            .flat_map(|(file, (era, units))| units.iter().map(move |unit| (file, &**era, unit)))
            .collect();
        if units.iter().map(|(_, _, unit)| unit.bytes()).sum::<u64>() > limits.bytes {
            return Ok(None);
        }
        let threads = SpareThreads::take(units.len().min(WHOLE_STORAGE_UNITS));
        let read = on_threads(&units, &threads, |(_, era, unit)| {
            era.storage_in(&account, at.block, unit, &self.cache)
        });
        let mut slots = Slots::new();
        let mut of_file = (0, Slots::new());
        // A slot's value is the one of the newest file that holds it, and
        // within a file of the last unit that does.
        let newest = |slots: &mut Slots, of_file: Slots| {
            for (slot, value) in of_file {
                slots.entry(slot).or_insert(value);
            }
        };
        for ((file, _, _), read) in units.iter().zip(read) {
            if *file != of_file.0 {
                newest(&mut slots, std::mem::take(&mut of_file.1));
                of_file.0 = *file;
            }
            of_file.1.extend(read?);
        }
        newest(&mut slots, of_file.1);
        Ok(Some(slots))
    }

    pub(crate) fn block_end_changes(
        &self,
        position: usize,
        address: Address,
        field: Field,
        blocks: std::ops::RangeInclusive<u64>,
    ) -> Result<Option<Vec<leani_retro_bal::Change>>, ArchiveError> {
        let account = leani_primitives::Address::new(address.into_array());
        // A point lookup can bypass the era entirely when the key index
        // excludes it. The same proof covers every block left in the era.
        if let Some(keyed) = self.keyed(&Step::File(position), position)
            && let Some(files) = self.keyed_files(keyed, &account, field)?
            && files.binary_search(&position).is_err()
        {
            return Ok(Some(Vec::new()));
        }
        Ok(self
            .file(position)?
            .block_end_changes(&account, field, blocks, &self.cache)?)
    }

    /// The newest base `at` includes.
    fn newest_base(&self, at: At) -> Option<&Period> {
        self.periods
            .range(..=at.block)
            .rev()
            .find_map(|(_, period)| {
                (period.listed.first_block == 0 && at.includes(period.listed.last_block, u64::MAX))
                    .then_some(period)
            })
    }

    /// The last block of the newest base `at` includes: a read there ends at
    /// the base, which leaves out what is zero.
    pub(crate) fn based_at(&self, at: At) -> Option<u64> {
        self.newest_base(at).map(|base| base.listed.last_block)
    }

    /// The last change of `address`'s `field` at or before `at`, with its
    /// block and block access index: from the files after the newest base
    /// `at` includes, newest first, else from the base. With `after`, the
    /// last one past that block, where a file ends, and no base is read.
    pub(crate) fn last_change(
        &self,
        address: Address,
        field: Field,
        at: At,
        after: Option<u64>,
        order: crate::FilterOrder,
    ) -> Result<Option<(u64, u64, ChangeValue)>, ArchiveError> {
        let account = leani_primitives::Address::new(address.into_array());
        // A base mostly ends inside a period, which the walk crosses whole:
        // the walk stops at the files the base holds instead of landing on it.
        let base = self.newest_base(at).filter(|_| after.is_none());
        if let Some(continued) = &self.base
            && base.is_none()
            && after.is_none()
        {
            return Err(ArchiveError::Invalid(format!(
                "the corpus continues the base {}, which no periods list",
                continued.name
            )));
        }
        let Some(start) = self.file_of(at.block) else {
            // Before its first file, a corpus that continues a base answers
            // from the base alone.
            return match base.filter(|_| self.base.is_some()) {
                Some(base) => Ok(self
                    .open_step(&Step::Period(base))?
                    .last_change(&account, field, at.block, at.index, &self.cache)?
                    .map(|change| (change.block, change.index, change.value))),
                None => Ok(None),
            };
        };
        let floor = after.or(base.map(|base| base.listed.last_block));
        let mut position = Some(start);
        // Count the first step as covered when it gets a chance to
        // answer before a group of older filters is requested.
        let mut prefetched = usize::from(matches!(order, crate::FilterOrder::NewestFirst));
        let mut gone = None;
        while let Some(at_file) = position {
            if floor.is_some_and(|floor| self.files[at_file].last_block <= floor) {
                break;
            }
            if self.prefetch > 1 {
                if prefetched == 0 {
                    self.prefetch_filters(position, at, floor, &account, field);
                    prefetched = self.prefetch;
                }
                prefetched -= 1;
            }
            let (step, next) = self.step(at_file, at);
            // Inside a key index's eras the walk reads the files the index
            // lists for the key, then goes on before the index's first.
            let listed = match self
                .keyed(&step, at_file)
                .filter(|keyed| gone != Some(keyed.files))
            {
                Some(keyed) => {
                    let listed = self.keyed_files(keyed, &account, field)?;
                    // Asked once a read, not at each of its eras.
                    gone = listed.is_none().then_some(keyed.files);
                    listed.map(|listed| (keyed, listed))
                }
                None => None,
            };
            let Some((keyed, listed)) = listed else {
                position = next;
                let era = self.open_step(&step)?;
                if let Some(change) =
                    era.last_change(&account, field, at.block, at.index, &self.cache)?
                {
                    return Ok(Some((change.block, change.index, change.value)));
                }
                continue;
            };
            position = keyed.files.0.checked_sub(1);
            for file in listed.into_iter().rev().filter(|file| *file <= at_file) {
                if floor.is_some_and(|floor| self.files[file].last_block <= floor) {
                    break;
                }
                if let Some(change) = self.file(file)?.last_change(
                    &account,
                    field,
                    at.block,
                    at.index,
                    &self.cache,
                )? {
                    return Ok(Some((change.block, change.index, change.value)));
                }
            }
        }
        let Some(base) = base else {
            return Ok(None);
        };
        Ok(self
            .open_step(&Step::Period(base))?
            .last_change(&account, field, at.block, at.index, &self.cache)?
            .map(|change| (change.block, change.index, change.value)))
    }

    /// Pre-fetch every key unit of `address` (account fields, storage slots,
    /// and bytecode) across the corpus's base, covering periods, and era files
    /// at or after `since` (or full history from the newest base when `None`),
    /// of the files whose root is not in `pinned`.
    ///
    /// The base is the newest one at or before `since.unwrap_or(head)`: with
    /// it and the period files after it `eth_call` and latest-state reads hit
    /// local disk even when `since` restricts historical era warming to a
    /// recent timeframe. Those up to `packed`, the last block that packs
    /// answer for, are left out: no read takes them.
    ///
    /// When `warm_owned` is `true`, also warms storage slots in other
    /// contracts attributed to `address` by each era's owner sidecar.
    pub(crate) fn warm_address(
        &self,
        address: Address,
        since: Option<u64>,
        packed: Option<u64>,
        pinned: &HashSet<B256>,
        warm_owned: bool,
        stop: &crate::Stop,
    ) -> Result<crate::PinReport, ArchiveError> {
        let account = leani_primitives::Address::new(address.into_array());
        let head = self.head();
        let mut report = crate::PinReport {
            head_block: head,
            ..crate::PinReport::default()
        };
        let missing = |period: &Period| {
            packed.is_none_or(|packed| period.listed.last_block > packed)
                && !pinned.contains(&period.listed.root)
        };
        let bases = self.bases_for_window(since, head);
        let base_last = bases.first().map(|base| base.listed.last_block);

        for base in bases.into_iter().filter(|base| missing(base)) {
            stop.check()?;
            report.files_scanned += 1;
            let warmed = self
                .open_step(&Step::Period(base))?
                .warm_address(&account, &self.cache)?;
            if warmed > 0 {
                report.files_matched += 1;
                report.units_warmed += warmed;
            }
        }

        // Warm covering period files after the base so latest-state walks
        // across `[base..head]` never miss local disk.
        for period in self.periods.values().filter(|period| missing(period)) {
            if period.listed.first_block == 0 {
                continue;
            }
            if base_last.is_some_and(|floor| period.listed.last_block <= floor) {
                continue;
            }
            stop.check()?;
            report.files_scanned += 1;
            let era = self.open_step(&Step::Period(period))?;
            let warmed = era.warm_address(&account, &self.cache)?;
            let owned = if warm_owned {
                era.warm_owned_slots(&account, &self.cache)?
            } else {
                0
            };
            if warmed > 0 || owned > 0 {
                report.files_matched += 1;
                report.units_warmed += warmed;
                report.owned_slots_warmed += owned;
            }
        }

        // Warm matching era files at or after `since`. When an address
        // index covers earlier eras, skip every era it does not list.
        let mut positions = self.files_of(&account, since)?;
        positions.retain(|position| !pinned.contains(&self.files[*position].root));
        let batch_size = self.prefetch.max(1);
        for batch in positions.chunks(batch_size) {
            stop.check()?;
            let results = self.each_file(batch, |position| {
                stop.check()?;
                let era = self.file(position)?;
                let warmed = era.warm_address(&account, &self.cache)?;
                let owned = if warm_owned {
                    era.warm_owned_slots(&account, &self.cache)?
                } else {
                    0
                };
                Ok((warmed, owned))
            })?;
            report.files_scanned += results.len();
            for (warmed, owned) in results {
                if warmed > 0 || owned > 0 {
                    report.files_matched += 1;
                    report.units_warmed += warmed;
                    report.owned_slots_warmed += owned;
                }
            }
        }
        Ok(report)
    }

    /// The files that may change `account` at or after `since`, by position.
    fn files_of(
        &self,
        account: &leani_primitives::Address,
        since: Option<u64>,
    ) -> Result<Vec<usize>, ArchiveError> {
        let since = since.unwrap_or(0);
        let first = self.files.partition_point(|file| file.last_block < since);
        match self.files.len().checked_sub(1) {
            Some(last) if first <= last => Ok(self.address_files(account, first, last)?.0),
            _ => Ok(Vec::new()),
        }
    }

    /// The storage slots of contracts that the era files at or after `since`
    /// attribute to `owner`.
    pub(crate) fn owned_slots(
        &self,
        owner: Address,
        since: Option<u64>,
    ) -> Result<Vec<(Address, Field)>, ArchiveError> {
        let owner = leani_primitives::Address::new(owner.into_array());
        let positions = self.files_of(&owner, since)?;
        let mut slots = HashSet::new();
        for batch in positions.chunks(self.prefetch.max(1)) {
            let held = self.each_file(batch, |position| {
                crate::Stop::check_current()?;
                Ok(self.file(position)?.owned_slots(&owner)?)
            })?;
            slots.extend(held.into_iter().flatten());
        }
        Ok(slots
            .into_iter()
            .map(|(contract, slot)| (Address::new(contract.0), Field::Storage(slot)))
            .collect())
    }

    /// Estimate compressed archive bytes for `address` across `window` using
    /// only the address index, the base snapshot's key index, and up to
    /// `max_samples` evenly spaced era key indexes (zero data units fetched).
    /// A base up to `packed` is left out as [`Self::warm_address`] does.
    pub(crate) fn estimate_address_bytes(
        &self,
        address: Address,
        window: crate::PinWindow,
        slot_seconds: u64,
        packed: Option<u64>,
        max_samples: usize,
        stop: &crate::Stop,
    ) -> Result<crate::PinEstimate, ArchiveError> {
        let account = leani_primitives::Address::new(address.into_array());
        let head = self.head();
        let from_block = window.from_block(head, slot_seconds);
        let mut base_bytes = 0_u64;
        for base in self.bases_for_window(from_block, head) {
            if packed.is_some_and(|packed| base.listed.last_block <= packed) {
                continue;
            }
            stop.check()?;
            base_bytes = base_bytes.saturating_add(
                self.open_step(&Step::Period(base))?
                    .estimate_address_bytes(&account, &self.cache)?
                    .1,
            );
        }

        let positions = self.files_of(&account, from_block)?;
        let active_eras = positions.len();
        let first_active_block = positions.first().map(|&pos| self.files[pos].first_block);
        let sample_positions = evenly_spaced(&positions, max_samples.max(1));
        let mut sampled_bytes = 0_u64;
        for &pos in &sample_positions {
            stop.check()?;
            sampled_bytes = sampled_bytes.saturating_add(
                self.file(pos)?
                    .estimate_address_bytes(&account, &self.cache)?
                    .1,
            );
        }
        let sampled_eras = sample_positions.len();
        let estimated_era_bytes = if sampled_eras == 0 {
            0
        } else if sampled_eras == active_eras {
            sampled_bytes
        } else {
            u64::try_from(
                u128::from(sampled_bytes).saturating_mul(active_eras as u128)
                    / (sampled_eras as u128),
            )
            .unwrap_or(u64::MAX)
        };
        Ok(crate::PinEstimate {
            address,
            window,
            from_block,
            first_active_block,
            head_block: head,
            active_eras,
            sampled_eras,
            base_bytes,
            estimated_era_bytes,
            estimated_total_bytes: base_bytes.saturating_add(estimated_era_bytes),
        })
    }

    /// Base snapshots required to serve a pinned window ending at `head`:
    /// always includes the newest base `<= head` (so `eth_call` at `latest`
    /// stays local), plus the base `<= from_block` when a bounded window
    /// begins before that newest base. Ordered oldest-first and deduplicated.
    fn bases_for_window(&self, from_block: Option<u64>, head: u64) -> Vec<&Period> {
        let newest = self
            .periods
            .range(..=head)
            .rev()
            .find_map(|(_, period)| (period.listed.first_block == 0).then_some(period));
        let anchor = from_block.and_then(|from| {
            self.periods
                .range(..=from.min(head))
                .rev()
                .find_map(|(_, period)| (period.listed.first_block == 0).then_some(period))
        });
        let mut bases = Vec::with_capacity(2);
        if let Some(a) = anchor {
            bases.push(a);
        }
        if let Some(n) = newest
            && bases
                .first()
                .is_none_or(|a| a.listed.last_block != n.listed.last_block)
        {
            bases.push(n);
        }
        bases
    }
}

/// What `read` answered, or `None` when it failed because a file is gone.
fn unless_gone<T>(read: Result<T, ArchiveError>) -> Result<Option<T>, ArchiveError> {
    match read {
        Err(ArchiveError::Corpus(CorpusError::Io { source, .. }))
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            Ok(None)
        }
        read => read.map(Some),
    }
}

/// What one step of a walk reads.
enum Step<'a> {
    Period(&'a Period),
    File(usize),
}

/// What a walk asks ahead of itself: a step's key filter, or a key index.
enum Ahead<'a> {
    Step(Step<'a>),
    Keys(&'a Keyed),
}

/// Pick up to `limit` evenly spaced elements from `items` (including the first
/// and last when `items.len() > limit > 1`).
fn evenly_spaced(items: &[usize], limit: usize) -> Vec<usize> {
    if items.len() <= limit {
        return items.to_vec();
    }
    if limit == 1 {
        return vec![items[items.len() - 1]];
    }
    let last = items.len() - 1;
    (0..limit).map(|i| items[i * last / (limit - 1)]).collect()
}
