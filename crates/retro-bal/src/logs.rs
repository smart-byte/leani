//! A logs corpus: one era file per era of a chain's logs, in the corpus's
//! format, each emitter's logs grouped by their first topic, so the logs of
//! one contract and event over a range take a few reads per era instead of
//! every block's receipts. Its headers record holds each block's hash and
//! timestamp; a builder may leave its state roots zero. Its manifest names
//! [`LOGS_FORMAT`], which a state reader refuses. As a history source it answers log requests that name
//! their emitters, cut down to what they ask for; others it leaves to the
//! sources behind it.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex, OnceLock, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, BlockRef, Capability, CapabilitySet,
    ChainId, Completeness, FilterScope, Finality, Log, Material, MissingReason, ObjectIdentity,
    Provenance, SourceId, SourceKind, TrustModel, VerificationCheck, VerificationReport,
};
use leani_source_api::{
    BlockFrameStream, DataRequest, FinalityModel, HistorySource, Partitioning, SourceBudget,
    SourceChunk, SourceDescriptor, SourceError, SourcePlan,
};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{
    BLOCKS_PER_ERA, CorpusError, EraFile, LOGS_FORMAT, MANIFEST, Manifest, ManifestFile, RangeRead,
    RecordCache,
    keys::EraContent,
    v1::{HEADER_CHUNK_BLOCKS, LogUnit, LogsFilters},
};

/// One block's logs, as a logs corpus takes them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogBlock {
    pub number: u64,
    pub hash: BlockHash,
    pub parent_hash: BlockHash,
    pub timestamp: u64,
    pub state_root: BlockHash,
    /// In log order, each with its transaction hash.
    pub logs: Vec<Log>,
}

/// Appends blocks' logs to a logs corpus directory, one file per era, as
/// [`crate::CorpusWriter`] appends blocks' access lists.
#[derive(Debug)]
pub struct LogsWriter {
    directory: PathBuf,
    network: String,
    manifest: Manifest,
    pending: Option<EraContent>,
}

impl LogsWriter {
    /// The logs corpus in `directory` of chain `chain_id`, created if
    /// missing; its file names start with `network`.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory cannot be created or holds a
    /// logs manifest of another chain.
    pub fn open(directory: &Path, network: &str, chain_id: u64) -> Result<Self, CorpusError> {
        fs::create_dir_all(directory).map_err(|source| CorpusError::Io {
            path: directory.to_owned(),
            source,
        })?;
        let manifest = match Manifest::read_logs(directory)? {
            Some(manifest) if manifest.chain_id != chain_id => {
                return Err(CorpusError::Manifest(format!(
                    "the logs corpus is of chain {}, not {chain_id}",
                    manifest.chain_id
                )));
            }
            Some(manifest) => manifest,
            None => Manifest {
                anchor: None,
                format: LOGS_FORMAT.to_owned(),
                chain_id,
                sequence: 0,
                piece_bytes: None,
                bundles: Vec::new(),
                base: None,
                owners: Vec::new(),
                contracts: Vec::new(),
                files: Vec::new(),
            },
        };
        Ok(Self {
            directory: directory.to_owned(),
            network: network.to_owned(),
            manifest,
            pending: None,
        })
    }

    /// The logs corpus in `directory`, as [`Self::open`] opens it, to go on
    /// at block `next_block`, where a state resumes: its partial last era is
    /// read back through the block before, and a file past that block is
    /// removed, as a state corpus goes on where its state is. A corpus of no
    /// file goes on from `next_block`.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and when the corpus ends before the block before
    /// `next_block`, holds more than one file past it, or a file cannot be
    /// read back or removed.
    pub fn open_at(
        directory: &Path,
        network: &str,
        chain_id: u64,
        next_block: u64,
    ) -> Result<Self, CorpusError> {
        let mut writer = Self::open(directory, network, chain_id)?;
        let mut ahead = Vec::new();
        while writer
            .manifest
            .files
            .last()
            .is_some_and(|last| last.first_block >= next_block)
        {
            ahead.extend(writer.manifest.files.pop());
        }
        if ahead.len() > 1 {
            return Err(CorpusError::Manifest(format!(
                "the logs corpus holds {} files past block {}, which the state has not executed",
                ahead.len(),
                next_block.saturating_sub(1)
            )));
        }
        if let Some(last) = writer.manifest.files.last() {
            if last.last_block + 1 < next_block {
                return Err(CorpusError::Manifest(format!(
                    "the logs corpus ends at block {}, before {next_block}",
                    last.last_block
                )));
            }
            let kept = next_block - 1;
            if last.last_block != kept || kept % BLOCKS_PER_ERA != BLOCKS_PER_ERA - 1 {
                // Its era is listed again in its place once it is written.
                writer.pending =
                    crate::format::reload(directory, last, crate::Listing::Logs, chain_id, kept)?;
            }
        }
        if !ahead.is_empty() {
            writer.write_manifest()?;
            for file in &ahead {
                crate::format::remove_listed(directory, file)?;
            }
        }
        Ok(writer)
    }

    /// Add `block`: the next of the era being written, or the first of an
    /// era, which writes the one before.
    ///
    /// # Errors
    ///
    /// Returns an error for a block that does not follow, a log without its
    /// transaction hash, logs out of log order, or a file that cannot be
    /// written.
    pub fn push(&mut self, block: &LogBlock) -> Result<(), CorpusError> {
        if self
            .pending
            .as_ref()
            .is_some_and(|era| era.first_block() / BLOCKS_PER_ERA != block.number / BLOCKS_PER_ERA)
        {
            self.flush()?;
        }
        add_logs(&mut self.pending, block)?;
        if block.number % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1 {
            self.flush()?;
        }
        Ok(())
    }

    /// Write the pending era's file, and the manifest listing it in place
    /// of any file of the same era. A partial era stays pending, so the
    /// next flush lists the whole era again. Without pending blocks it
    /// writes nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the file or manifest cannot be written, or the
    /// file leaves a gap in the corpus.
    pub fn flush(&mut self) -> Result<(), CorpusError> {
        let Some(era) = &self.pending else {
            return Ok(());
        };
        let complete = era
            .last()
            .is_some_and(|(last, _)| last % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1);
        if let Some(entry) = write_era(&self.directory, &self.network, self.manifest.chain_id, era)?
        {
            self.commit(entry)?;
        }
        if complete {
            self.pending = None;
        }
        Ok(())
    }

    /// An era to write apart from the manifest, for [`Self::commit`].
    #[must_use]
    pub fn era(&self) -> LogsEra {
        LogsEra {
            directory: self.directory.clone(),
            network: self.network.clone(),
            chain_id: self.manifest.chain_id,
            content: None,
        }
    }

    /// Write the manifest listing `entry`, an era's file [`LogsEra::write`]
    /// placed, in place of any file of the same era, which is removed.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest cannot be written, the file
    /// leaves a gap in the corpus, or a replaced file cannot be removed.
    pub fn commit(&mut self, entry: ManifestFile) -> Result<(), CorpusError> {
        let first = entry.first_block;
        let replaced: Vec<ManifestFile> = self
            .manifest
            .files
            .extract_if(.., |file| {
                file.first_block / BLOCKS_PER_ERA == first / BLOCKS_PER_ERA
            })
            .collect();
        let name = entry.name.clone();
        self.manifest.files.push(entry);
        self.manifest.files.sort_by_key(|file| file.first_block);
        self.write_manifest()?;
        for replaced in replaced.iter().filter(|replaced| replaced.name != name) {
            crate::format::remove_listed(&self.directory, replaced)?;
        }
        Ok(())
    }

    /// Write the manifest as a logs manifest is read back.
    fn write_manifest(&mut self) -> Result<(), CorpusError> {
        let mut checked = serde_json::to_vec(&self.manifest)
            .map_err(|error| CorpusError::Manifest(error.to_string()))
            .and_then(|bytes| Manifest::parse_logs(&bytes))?;
        checked.write(&self.directory)?;
        self.manifest.sequence = checked.sequence;
        Ok(())
    }

    /// Remove the files of `entry`, an era [`LogsEra::write`] placed that is
    /// not to be listed, unless the manifest lists them: an era written
    /// again under the same root is the listed file.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be removed.
    pub fn discard(&self, entry: &ManifestFile) -> Result<(), CorpusError> {
        if self
            .manifest
            .files
            .iter()
            .any(|listed| listed.name == entry.name)
        {
            return Ok(());
        }
        crate::format::remove_listed(&self.directory, entry)
    }

    /// The logs corpus's files so far.
    #[must_use]
    pub const fn manifest(&self) -> &Manifest {
        &self.manifest
    }
}

/// One era of a logs corpus, written apart from the corpus's manifest, so
/// that eras can be written side by side and listed in order with
/// [`LogsWriter::commit`].
#[derive(Debug)]
pub struct LogsEra {
    directory: PathBuf,
    network: String,
    chain_id: u64,
    content: Option<EraContent>,
}

impl LogsEra {
    /// Add `block`, the next of the era.
    ///
    /// # Errors
    ///
    /// Returns an error for a block of another era or one that does not
    /// follow, a log without its transaction hash, or logs out of log order.
    pub fn push(&mut self, block: &LogBlock) -> Result<(), CorpusError> {
        if self
            .content
            .as_ref()
            .is_some_and(|era| era.first_block() / BLOCKS_PER_ERA != block.number / BLOCKS_PER_ERA)
        {
            return Err(CorpusError::Manifest(format!(
                "block {} is of another era",
                block.number
            )));
        }
        add_logs(&mut self.content, block)
    }

    /// Write the era's file and sidecar under their rooted names; the entry
    /// listing them, `None` for an era of no block.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be written.
    pub fn write(&self) -> Result<Option<ManifestFile>, CorpusError> {
        self.content.as_ref().map_or(Ok(None), |era| {
            write_era(&self.directory, &self.network, self.chain_id, era)
        })
    }
}

/// Add `block`'s logs to `era`, started at the block if none is.
fn add_logs(era: &mut Option<EraContent>, block: &LogBlock) -> Result<(), CorpusError> {
    era.get_or_insert_with(|| EraContent::starting(block.number, block.parent_hash))
        .add_logs(block)
        .map_err(|reason| CorpusError::Manifest(format!("block {}: {reason}", block.number)))
}

/// Write `era`'s file and sidecar in `directory` under their rooted names;
/// the entry listing them, `None` for an era of no block.
fn write_era(
    directory: &Path,
    network: &str,
    chain_id: u64,
    era: &EraContent,
) -> Result<Option<ManifestFile>, CorpusError> {
    let Some((last, last_hash)) = era.last() else {
        return Ok(None);
    };
    let first = era.first_block();
    let stem = format!("{network}-{:05}", first / BLOCKS_PER_ERA);
    let path = directory.join(format!("{stem}.erarb.partial"));
    let sidecar = directory.join(format!("{stem}.erarbs.partial"));
    let (written, side) = era
        .write(&path, &sidecar, crate::v1::FileKind::Logs, chain_id, 3)
        .map_err(|source| CorpusError::Io {
            path: path.clone(),
            source,
        })?;
    let root = alloy_primitives::B256::from(written.root);
    let side_root = alloy_primitives::B256::from(side.root);
    Ok(Some(ManifestFile {
        name: crate::format::place_rooted(&path, &stem, &root, "erarb")?,
        first_block: first,
        last_block: last,
        last_hash: alloy_primitives::B256::from(last_hash.0),
        bytes: written.bytes,
        root,
        content_root: Some(alloy_primitives::B256::from(written.content_root)),
        sidecar: Some(crate::ManifestSidecar {
            name: crate::format::place_rooted(&sidecar, &stem, &side_root, "erarbs")?,
            bytes: side.bytes,
            root: side_root,
        }),
        reads: None,
    }))
}

/// Opens a logs corpus's file by its name.
pub type LogsOpener = dyn Fn(&str) -> std::io::Result<Arc<dyn RangeRead>> + Send + Sync;

/// Bytes of decoded index pages and units the source keeps across reads.
const CACHE_BYTES: u64 = 64 << 20;
/// Logs eras held open at once, two file descriptors each with its
/// sidecar: a third of Mainnet's, so a sweep across all of them opens the
/// oldest again.
pub const LOGS_OPEN_FILES: usize = 1_024;
/// Files a sparse request's plan looks its emitters up in at once.
const LOOKUPS_AT_ONCE: usize = 128;
/// Lookups of a plan that may fail before its source counts as away.
const FAILED_LOOKUPS: usize = 8;
/// How far apart two blocks a sparse chunk sends may be for the hashes of
/// those between them to be read, 72 bytes each: two header chunks.
const LISTED_APART: u64 = 512;

/// Eras one query looks at side by side at most.
const ERAS_AT_ONCE: usize = 64;
/// Keys one query looks up before it keeps the units they share once.
const KEYS_AT_ONCE: usize = 1 << 14;
/// Key units one query reads before it looks at what they held.
const UNITS_AT_ONCE: usize = 256;

/// The fewest reads of local files worth a thread of their own: fewer are
/// done before one wakes.
const LOCAL_READS_OF_A_THREAD: usize = 16;
/// The threads all queries read on where reads wait for a mirror, so there
/// are more of them than cores.
static READERS: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .num_threads(ERAS_AT_ONCE)
        .thread_name(|index| format!("logs-{index}"))
        .build()
        .ok()
});

/// A logs corpus as a history source of logs.
#[derive(Clone)]
pub struct LogsSource {
    descriptor: SourceDescriptor,
    manifest: Arc<Manifest>,
    location: PathBuf,
    opener: Arc<LogsOpener>,
    /// Whether the files are on this machine's disk.
    local: bool,
    cache: Arc<RecordCache>,
    /// The files opened so far, by their place in the manifest: an opened
    /// file keeps its footer, index top and chunk hashes.
    opened: Arc<Mutex<crate::Lru<usize, Arc<Opened>>>>,
}

/// What is open of a file of the manifest, each part once a read needed it.
#[derive(Default)]
struct Opened {
    era: OnceLock<Arc<EraFile>>,
    /// The filters of the file's sidecar.
    filters: OnceLock<LogsFilters>,
}

impl std::fmt::Debug for LogsSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LogsSource")
            .field("descriptor", &self.descriptor)
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

impl LogsSource {
    /// The logs corpus in `directory`, as source `id` of `priority`.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory has no valid logs manifest or it
    /// lists no file.
    pub fn open(id: SourceId, directory: &Path, priority: u16) -> Result<Self, SourceError> {
        let manifest = Manifest::read_logs(directory)
            .map_err(|error| SourceError::InvalidPlan(error.to_string()))?
            .ok_or_else(|| {
                SourceError::InvalidPlan(format!("{} has no {MANIFEST}", directory.display()))
            })?;
        let base = directory.to_owned();
        let source = Self::with_files(
            id,
            manifest,
            directory.to_owned(),
            Box::new(move |name| {
                let file: Arc<dyn RangeRead> = Arc::new(fs::File::open(base.join(name))?);
                Ok(file)
            }),
            priority,
        )?;
        Ok(Self {
            local: true,
            ..source
        })
    }

    /// The logs corpus `manifest` lists, its files opened by `opener` and
    /// named under `location` in errors, as source `id` of `priority`.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest lists no file.
    pub fn with_files(
        id: SourceId,
        manifest: Manifest,
        location: PathBuf,
        opener: Box<LogsOpener>,
        priority: u16,
    ) -> Result<Self, SourceError> {
        let (Some(first), Some(last)) = (manifest.files.first(), manifest.files.last()) else {
            return Err(SourceError::InvalidPlan(
                "the logs manifest lists no file".to_owned(),
            ));
        };
        let range = BlockRange::new(BlockNumber(first.first_block), BlockNumber(last.last_block))
            .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
        let logs = CapabilitySet::of(Capability::Logs);
        Ok(Self {
            descriptor: SourceDescriptor {
                id,
                kind: SourceKind::HistoryArchive,
                chain_id: ChainId(manifest.chain_id),
                range: Some(range),
                capabilities: logs,
                // Every log a request names its emitters for is there; a
                // request for every emitter's goes to the sources behind it.
                complete_capabilities: logs,
                trust: TrustModel::TrustedDataset,
                finality: FinalityModel::Finalized,
                partitioning: Partitioning::DatasetObjects,
                expected_lag: Duration::ZERO,
                schema_version: LOGS_FORMAT.to_owned(),
                priority,
            },
            manifest: Arc::new(manifest),
            location,
            opener: Arc::from(opener),
            local: false,
            cache: Arc::new(RecordCache::new(CACHE_BYTES)),
            opened: Arc::new(Mutex::new(crate::Lru::new(LOGS_OPEN_FILES))),
        })
    }

    /// Read and cache every log key unit emitted by `address` in era files
    /// covering blocks at or after `from_block` (or all era files when `None`),
    /// stopping early once `stopped` returns `true`.
    ///
    /// Returns `(files_matched, units_warmed)` across the scanned era files.
    ///
    /// # Errors
    ///
    /// Returns an error when an era file cannot be opened or read.
    pub fn warm_address(
        &self,
        address: &leani_primitives::Address,
        from_block: Option<u64>,
        stopped: impl Fn() -> bool,
    ) -> Result<(usize, usize), SourceError> {
        let mut files_matched = 0;
        let mut units_warmed = 0;
        for (index, file) in self.manifest.files.iter().enumerate() {
            if stopped() {
                break;
            }
            if from_block.is_some_and(|from| file.last_block < from) {
                continue;
            }
            if self.rules_out(index, address, None)? {
                continue;
            }
            let era = self.era(index)?;
            let warmed = era.warm_address(address, &self.cache).map_err(unread)?;
            if warmed > 0 {
                files_matched += 1;
                units_warmed += warmed;
            }
        }
        Ok((files_matched, units_warmed))
    }

    /// Estimate compressed log bytes emitted by `address` in era files at or
    /// after `from_block` (or all era files when `None`), sampling at most
    /// `max_samples` evenly spaced eras via their key indexes only (zero log
    /// data units fetched).
    ///
    /// Returns `(eligible_eras, sampled_eras, estimated_bytes)`.
    ///
    /// # Errors
    ///
    /// Returns an error when a sampled era file cannot be opened or read.
    pub fn estimate_address_bytes(
        &self,
        address: &leani_primitives::Address,
        from_block: Option<u64>,
        max_samples: usize,
        stopped: impl Fn() -> bool,
    ) -> Result<(usize, usize, u64), SourceError> {
        let eligible: Vec<usize> = self
            .manifest
            .files
            .iter()
            .enumerate()
            .filter(|(_, file)| from_block.is_none_or(|from| file.last_block >= from))
            .map(|(index, _)| index)
            .collect();
        let total = eligible.len();
        if total == 0 {
            return Ok((0, 0, 0));
        }
        let limit = max_samples.max(1);
        let samples: Vec<usize> = if total <= limit {
            eligible
        } else if limit == 1 {
            vec![eligible[total - 1]]
        } else {
            let last = total - 1;
            (0..limit)
                .map(|i| eligible[i * last / (limit - 1)])
                .collect()
        };
        let mut sampled_bytes = 0_u64;
        let mut sampled_count = 0_usize;
        for index in samples {
            if stopped() {
                break;
            }
            sampled_count += 1;
            if self.rules_out(index, address, None)? {
                continue;
            }
            let (_, bytes) = self
                .era(index)?
                .estimate_address_bytes(address, &self.cache)
                .map_err(unread)?;
            sampled_bytes = sampled_bytes.saturating_add(bytes);
        }
        let estimated = if sampled_count == 0 {
            0
        } else if sampled_count == total {
            sampled_bytes
        } else {
            u64::try_from(
                u128::from(sampled_bytes).saturating_mul(total as u128) / (sampled_count as u128),
            )
            .unwrap_or(u64::MAX)
        };
        Ok((total, sampled_count, estimated))
    }

    /// What is open of the manifest's file at `index`, among the
    /// [`LOGS_OPEN_FILES`] used last.
    fn opened(&self, index: usize) -> Arc<Opened> {
        let mut files = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
        files.get(&index).unwrap_or_else(|| {
            let file = Arc::new(Opened::default());
            files.insert(index, file.clone());
            file
        })
    }

    /// The manifest's file at `index`, without its sidecar.
    fn era(&self, index: usize) -> Result<Arc<EraFile>, SourceError> {
        let held = self.opened(index);
        if let Some(era) = held.era.get() {
            return Ok(era.clone());
        }
        let era = EraFile::open_listed(
            &|name| (self.opener)(name),
            &self.location,
            &ManifestFile {
                sidecar: None,
                ..self.manifest.files[index].clone()
            },
            crate::Listing::Logs,
            self.manifest.chain_id,
        )
        .map_err(unread)?;
        Ok(held.era.get_or_init(|| Arc::new(era)).clone())
    }

    /// Whether the filters of the manifest's file at `index` rule out that it
    /// holds a log of `emitter`, with `topic0` as its first topic when it is
    /// given. It does not open the file.
    fn rules_out(
        &self,
        index: usize,
        emitter: &Address,
        topic0: Option<&[u8; 32]>,
    ) -> Result<bool, SourceError> {
        let held = self.opened(index);
        let filters = if let Some(filters) = held.filters.get() {
            filters
        } else {
            let file = &self.manifest.files[index];
            let opened =
                LogsFilters::open_listed(&|name| (self.opener)(name), &self.location, file)
                    .map_err(unread)?;
            let Some(filters) = opened else {
                return Ok(false);
            };
            held.filters.get_or_init(|| filters)
        };
        let may_hold = filters.may_hold(emitter, topic0, &self.cache);
        may_hold.map(|may_hold| !may_hold).map_err(unread)
    }

    /// Send the frames of `range`, the chunk `partition` describes: each
    /// block's logs that its scope takes, without the blocks between that
    /// hold none when it is sparse. Those are listed by their hashes, except
    /// between blocks more than [`LISTED_APART`] apart.
    #[allow(clippy::too_many_lines)]
    fn send_frames(
        &self,
        partition: &Partition,
        file: &ManifestFile,
        range: BlockRange,
        budget: SourceBudget,
        cancellation: &CancellationToken,
        sender: &tokio::sync::mpsc::Sender<BlockFrame>,
    ) -> Result<(), SourceError> {
        let scope = &partition.scope;
        if let Some(last) = partition.empty_to {
            return self.send_ends(partition, last, range, sender);
        }
        let stopped = || cancellation.is_cancelled() || sender.is_closed();
        let (from, to) = (range.start().0, range.end().0);
        let mut query = Query {
            source: self,
            keys: Keys::of(scope),
            scope: scope.clone(),
            range,
            held: Held::within(budget),
            at_once: budget.max_in_flight_requests,
            stopped: &stopped,
        };
        let (era, logs, runs) = self.reading(|| {
            let era = self.era(partition.index)?;
            if partition.sparse {
                query.leave_out_absent(partition.index);
            }
            let eras = [QueryEra {
                file,
                range,
                logs: era.clone(),
            }];
            let mut logs = query.logs(&eras, usize::MAX)?.concat();
            in_order(file, &mut logs)?;
            // A sparse request still takes its range's first and last blocks.
            let runs = if partition.sparse {
                let mut sent = vec![from];
                sent.extend(logs.iter().map(|(block, _)| *block));
                sent.push(to);
                sent.chunk_by(|block, next| next - block <= LISTED_APART)
                    .map(|run| (run[0], run[run.len() - 1]))
                    .collect()
            } else {
                vec![(from, to)]
            };
            runs.par_iter()
                .with_min_len(query.reads_of_a_thread(runs.len()))
                .try_for_each(|(first, last)| {
                    query.running()?;
                    era.load_headers(*first, *last, &self.cache).map_err(unread)
                })?;
            Ok::<_, SourceError>((era, logs, runs))
        })?;
        let mut sent = Sent { budget, bytes: 0 };
        let mut logs = logs.into_iter().peekable();
        let mut skipped = Vec::new();
        let mut next = from;
        for number in runs.into_iter().flat_map(|(first, last)| first..=last) {
            if stopped() {
                return Err(SourceError::Cancelled);
            }
            let mut block_logs = Vec::new();
            while let Some((_, log)) = logs.next_if(|(block, _)| *block == number) {
                block_logs.push(log);
            }
            let (hash, parent_hash, timestamp) = era
                .block(number, &self.cache)
                .map_err(unread)?
                .ok_or_else(|| lacks_block(file, number))?;
            let unlisted = number - next;
            next = number + 1;
            if partition.sparse && block_logs.is_empty() && number != from && number != to {
                skipped.push(hash);
                continue;
            }
            let mut frame = self.frame(
                file,
                range,
                scope,
                number,
                (hash, parent_hash, timestamp),
                block_logs,
            );
            frame.skipped = std::mem::take(&mut skipped);
            if unlisted > 0 {
                frame.unlisted = unlisted;
                frame.verification.parent_continuity = VerificationCheck::NOT_CHECKED;
            }
            sent.add(&frame)?;
            if sender.blocking_send(frame).is_err() {
                return Ok(());
            }
        }
        Ok(())
    }

    /// The first and last block of `range`, whose files, from the manifest's
    /// at the partition's index to the one at `last`, hold no log in scope.
    fn send_ends(
        &self,
        partition: &Partition,
        last: usize,
        range: BlockRange,
        sender: &tokio::sync::mpsc::Sender<BlockFrame>,
    ) -> Result<(), SourceError> {
        let (from, to) = (range.start().0, range.end().0);
        let ends = [(partition.index, from), (last, to)];
        for (index, number) in ends.into_iter().take(if from == to { 1 } else { 2 }) {
            let file = &self.manifest.files[index];
            let block = self
                .era(index)?
                .block(number, &self.cache)
                .map_err(unread)?
                .ok_or_else(|| lacks_block(file, number))?;
            let mut frame = self.frame(file, range, &partition.scope, number, block, Vec::new());
            if number > from {
                frame.unlisted = number - from - 1;
                frame.verification.parent_continuity = VerificationCheck::NOT_CHECKED;
            }
            if sender.blocking_send(frame).is_err() {
                break;
            }
        }
        Ok(())
    }

    /// Whether the manifest's file at `index` may hold a log in `scope`: one
    /// of its emitters and first topics.
    fn may_hold(&self, index: usize, scope: &FilterScope) -> Result<bool, SourceError> {
        let keys = Keys::of(scope);
        let topics = keys.len() / keys.emitters.len();
        for (at, emitter) in keys.emitters.iter().enumerate() {
            if topics > 1 && self.rules_out(index, emitter, None)? {
                continue;
            }
            for key in at * topics..(at + 1) * topics {
                let (_, topic) = keys.get(key);
                if !self.rules_out(index, emitter, topic)?
                    && self
                        .era(index)?
                        .holds_log(emitter, topic, &self.cache)
                        .map_err(unread)?
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn frame(
        &self,
        file: &ManifestFile,
        range: BlockRange,
        scope: &FilterScope,
        number: u64,
        (hash, parent_hash, timestamp): (BlockHash, BlockHash, u64),
        logs: Vec<Log>,
    ) -> BlockFrame {
        BlockFrame {
            chain_id: self.descriptor.chain_id,
            block: BlockRef {
                number: BlockNumber(number),
                hash,
                parent_hash,
                timestamp,
            },
            finality: Finality::Finalized,
            header: Material::Missing(MissingReason::Unsupported),
            transactions: Material::Missing(MissingReason::Unsupported),
            receipts: Material::Missing(MissingReason::Unsupported),
            logs: Material::Filtered {
                value: logs,
                scope: scope.clone(),
                completeness: Completeness::DatasetDeclared,
            },
            withdrawals: Material::Missing(MissingReason::Unsupported),
            blob_sidecars: Material::Missing(MissingReason::Unsupported),
            traces: Material::Missing(MissingReason::Unsupported),
            state_diffs: Material::Missing(MissingReason::Unsupported),
            provenance: vec![Provenance {
                source_id: self.descriptor.id.clone(),
                source_kind: SourceKind::HistoryArchive,
                trust: self.descriptor.trust,
                range: Some(range),
                object: Some(ObjectIdentity {
                    locator: file.name.clone(),
                    version: None,
                    checksum: Some(file.root.0),
                    schema: Some(LOGS_FORMAT.to_owned()),
                }),
                observed_at_unix_ms: 0,
                projection: Vec::new(),
            }],
            verification: VerificationReport {
                parent_continuity: if number > range.start().0 {
                    VerificationCheck::VERIFIED
                } else {
                    VerificationCheck::NOT_CHECKED
                },
                ..VerificationReport::default()
            },
            skipped: Vec::new(),
            unlisted: 0,
        }
    }
}

/// Whether `scope`, a request's, takes a log with `topics` of one of its
/// emitters: they match each position the scope constrains. A log without a
/// topic at a constrained position does not match.
fn takes(scope: &FilterScope, topics: &[[u8; 32]]) -> bool {
    scope.topics.iter().all(|topic| {
        topics
            .get(usize::from(topic.position))
            .is_some_and(|value| topic.alternatives.contains(value))
    })
}

/// What a scope takes by a logs file's keys, in their order: each emitter it
/// names with every first topic it takes.
struct Keys {
    emitters: Vec<Address>,
    /// None takes any, and logs without one.
    topics: Option<Vec<[u8; 32]>>,
}

impl Keys {
    fn of(scope: &FilterScope) -> Self {
        fn sorted<T: Copy + Ord>(of: &[T]) -> Vec<T> {
            let mut of = of.to_vec();
            of.sort_unstable();
            of.dedup();
            of
        }
        let first = scope.topics.iter().find(|topic| topic.position == 0);
        Self {
            emitters: sorted(&scope.addresses),
            topics: first.map(|topic| sorted(&topic.alternatives)),
        }
    }

    fn len(&self) -> usize {
        self.emitters.len() * self.topics.as_ref().map_or(1, Vec::len)
    }

    fn get(&self, at: usize) -> (&Address, Option<&[u8; 32]>) {
        match &self.topics {
            Some(topics) => (
                &self.emitters[at / topics.len()],
                Some(&topics[at % topics.len()]),
            ),
            None => (&self.emitters[at], None),
        }
    }

    fn hold(&self, emitter: &Address, topic: Option<&[u8; 32]>) -> bool {
        self.emitters.binary_search(emitter).is_ok()
            && (self.topics.as_ref())
                .is_none_or(|topics| topic.is_some_and(|topic| topics.binary_search(topic).is_ok()))
    }
}

/// The bytes of logs a read holds, against those it may.
struct Held {
    resource: &'static str,
    limit: u64,
    bytes: AtomicU64,
}

impl Held {
    fn within(budget: SourceBudget) -> Self {
        let (resource, limit) = if budget.max_resident_bytes < budget.max_input_bytes {
            ("resident_bytes", budget.max_resident_bytes)
        } else {
            ("input_bytes", budget.max_input_bytes)
        };
        Self {
            resource,
            limit,
            bytes: AtomicU64::new(0),
        }
    }

    /// Whether the read may hold `bytes` more. Once it may not,
    /// [`Self::check`] fails.
    fn take(&self, bytes: u64) -> bool {
        let before = self.bytes.fetch_add(bytes, Ordering::Relaxed);
        before.saturating_add(bytes) <= self.limit
    }

    fn take_log(&self, topics: &[[u8; 32]], data: &[u8]) -> bool {
        self.take(Log::heap_bytes_with(topics.len(), data.len()))
    }

    fn give_back(&self, logs: impl Iterator<Item = (u64, Log)>) {
        let bytes = logs.map(|(_, log)| log.estimated_heap_bytes()).sum();
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
    }

    fn check(&self) -> Result<(), SourceError> {
        let observed = self.bytes.load(Ordering::Relaxed);
        if observed > self.limit {
            return Err(SourceError::BudgetExceeded {
                resource: self.resource,
                limit: self.limit,
                observed,
            });
        }
        Ok(())
    }
}

/// The bytes of the frames a read hands on, against its budget.
struct Sent {
    budget: SourceBudget,
    bytes: u64,
}

impl Sent {
    fn add(&mut self, frame: &BlockFrame) -> Result<(), SourceError> {
        let bytes = frame.estimated_heap_bytes();
        self.bytes = self.bytes.saturating_add(bytes);
        for (resource, limit, observed) in [
            ("frame_bytes", self.budget.max_frame_bytes, bytes),
            ("input_bytes", self.budget.max_input_bytes, self.bytes),
        ] {
            if observed > limit {
                return Err(SourceError::BudgetExceeded {
                    resource,
                    limit,
                    observed,
                });
            }
        }
        Ok(())
    }
}

/// Where a log is in a chain, as no other is.
fn place((block, log): &(u64, Log)) -> (u64, u32) {
    (*block, log.log_index)
}

/// Put `logs`, `file`'s, in the chain's order.
fn in_order(file: &ManifestFile, logs: &mut [(u64, Log)]) -> Result<(), SourceError> {
    logs.sort_unstable_by_key(place);
    let twice = logs
        .windows(2)
        .find(|pair| place(&pair[0]) == place(&pair[1]));
    match twice {
        Some(pair) => {
            let (block, index) = place(&pair[0]);
            Err(SourceError::CorruptFrame(format!(
                "{} holds two logs {index} of block {block}",
                file.name
            )))
        }
        None => Ok(()),
    }
}

/// What one chunk reads: its file, the request's scope, and whether it may
/// leave out blocks without a log in scope.
#[derive(Deserialize, Serialize)]
struct Partition {
    index: usize,
    scope: FilterScope,
    sparse: bool,
    /// The last of the files from `index` on that hold no log in scope,
    /// when the chunk is a run of them.
    empty_to: Option<usize>,
}

impl LogsSource {
    /// Whether this request can use the logs alongside a state corpus.
    /// Both manifests must cover the range with the same era boundaries
    /// and final hashes. A release switch can temporarily leave them out
    /// of step, in which case the job keeps its other sources.
    #[must_use]
    pub fn covers_history(&self, request: &DataRequest, state: &[ManifestFile]) -> bool {
        if self.scope(request).is_err() {
            return false;
        }
        let start = request.range.start().0;
        let files = &self.manifest.files;
        let logs = &files[files.partition_point(|file| file.last_block < start)..];
        let state = &state[state.partition_point(|file| file.last_block < start)..];
        let mut next = start;
        for (logs, state) in logs.iter().zip(state) {
            if logs.first_block > next
                || logs.first_block != state.first_block
                || logs.last_block != state.last_block
                || logs.last_hash != state.last_hash
            {
                return false;
            }
            if logs.last_block >= request.range.end().0 {
                return true;
            }
            next = logs.last_block + 1;
        }
        false
    }

    fn scope(&self, request: &DataRequest) -> Result<FilterScope, SourceError> {
        let scope = request.filter_scope().unwrap_or_default();
        // The scope it answers names emitters and topics only: a frame of
        // it claims every log those take, so a condition it does not apply
        // would make the claim false.
        let applied = FilterScope {
            block_range: scope.block_range,
            addresses: scope.addresses.clone(),
            topics: scope.topics.clone(),
            ..FilterScope::default()
        };
        if request.chain_id != self.descriptor.chain_id
            || request.required != CapabilitySet::of(Capability::Logs)
            || !request.allow_filtered
            || !self.descriptor.finality.supports(request.minimum_finality)
            || scope.addresses.is_empty()
            || scope != applied
        {
            return Err(SourceError::InvalidPlan(
                "the logs corpus answers finalized logs of named emitters".to_owned(),
            ));
        }
        Ok(scope)
    }
}

impl LogsSource {
    /// What `read` makes of files it reads side by side: on threads of their
    /// own where reads wait for a mirror.
    fn reading<T: Send>(&self, read: impl FnOnce() -> T + Send) -> T {
        match READERS.as_ref() {
            Some(readers) if !self.local => readers.install(read),
            _ => read(),
        }
    }

    /// The fewest reads a query gives a thread of their own.
    fn reads_of_a_thread(&self) -> usize {
        if self.local {
            LOCAL_READS_OF_A_THREAD
        } else {
            1
        }
    }

    /// The files that hold `range`, by their place in the manifest, each
    /// with its part of the range.
    fn parts(&self, range: BlockRange) -> Result<Vec<(usize, BlockRange)>, SourceError> {
        let part = |first, last| {
            BlockRange::new(BlockNumber(first), BlockNumber(last))
                .map_err(|error| SourceError::InvalidPlan(error.to_string()))
        };
        let files = self.manifest.files.iter().enumerate();
        let mut next = range.start().0;
        let mut parts = Vec::new();
        for (index, file) in files.skip_while(|(_, file)| file.last_block < range.start().0) {
            if file.first_block > next {
                break;
            }
            let last = file.last_block.min(range.end().0);
            parts.push((index, part(next, last)?));
            if last == range.end().0 {
                return Ok(parts);
            }
            next = last + 1;
        }
        Err(SourceError::MissingRange(part(next, range.end().0)?))
    }

    /// The frames [`HistorySource::matching_logs`] answers with.
    fn find(
        &self,
        request: &DataRequest,
        most: usize,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Vec<BlockFrame>, SourceError> {
        let scope = self.scope(request)?;
        let query = Query {
            source: self,
            keys: Keys::of(&scope),
            scope,
            range: request.range,
            held: Held::within(budget),
            at_once: usize::MAX,
            stopped: &|| cancellation.is_cancelled(),
        };
        let parts = self.parts(request.range)?;
        let (mut parts, mut next) = (parts.as_slice(), 2);
        let (mut frames, mut found) = (Vec::new(), 0);
        let (mut sent, mut before) = (Sent { budget, bytes: 0 }, None);
        while !parts.is_empty() && found <= most {
            let (now, later) = parts.split_at(parts.len().min(next));
            // The longer the query finds little, the more eras it looks at.
            (parts, next) = (later, (next * 4).min(ERAS_AT_ONCE));
            let eras: Vec<QueryEra> = now
                .par_iter()
                .with_min_len(self.reads_of_a_thread())
                .map(|(index, range)| {
                    query.running()?;
                    Ok(QueryEra {
                        file: &self.manifest.files[*index],
                        range: *range,
                        logs: self.era(*index)?,
                    })
                })
                .collect::<Result<_, SourceError>>()?;
            for QueryEra { file, logs, .. } in &eras {
                let parent = logs.first_parent();
                if (before.replace(file.last_hash)).is_some_and(|before| before != parent) {
                    return Err(SourceError::CorruptFrame(format!(
                        "{} does not follow the file before it",
                        file.name
                    )));
                }
            }
            let mut blocks = Vec::new();
            for (era, mut logs) in eras.iter().zip(query.logs(&eras, most - found)?) {
                if found > most {
                    break;
                }
                in_order(era.file, &mut logs)?;
                let kept = logs.len().min((most - found).saturating_add(1));
                query.held.give_back(logs.drain(kept..));
                found += logs.len();
                let mut by_block: BTreeMap<u64, Vec<Log>> = BTreeMap::new();
                if era.range.start() == request.range.start() {
                    by_block.insert(era.range.start().0, Vec::new());
                }
                // A file's last block vouches for all of its blocks.
                if found <= most {
                    by_block.insert(era.range.end().0, Vec::new());
                }
                for (block, log) in logs {
                    by_block.entry(block).or_default().push(log);
                }
                blocks.extend((by_block.into_iter()).map(|(number, logs)| (era, number, logs)));
            }
            for frame in query.frames(blocks)? {
                sent.add(&frame)?;
                frames.push(frame);
            }
        }
        query.running()?;
        Ok(frames)
    }
}

/// An era a query looks at, with the part of the query's range it holds.
struct QueryEra<'a> {
    file: &'a ManifestFile,
    range: BlockRange,
    logs: Arc<EraFile>,
}

/// An era and a key of a query, by their order in it.
type Place = (usize, usize);

/// A query for matching logs, with what it took so far.
struct Query<'a> {
    source: &'a LogsSource,
    scope: FilterScope,
    keys: Keys,
    range: BlockRange,
    /// The logs it took and its frames' copies of the scope.
    held: Held,
    /// The reads it may make at once.
    at_once: usize,
    /// Whether nobody waits for its answer any more.
    stopped: &'a (dyn Fn() -> bool + Sync),
}

impl Query<'_> {
    fn running(&self) -> Result<(), SourceError> {
        if (self.stopped)() {
            return Err(SourceError::Cancelled);
        }
        Ok(())
    }

    /// The fewest of `reads` one of its threads takes.
    fn reads_of_a_thread(&self, reads: usize) -> usize {
        self.source
            .reads_of_a_thread()
            .max(reads.div_ceil(self.at_once))
    }

    /// Ask no more for the emitters whose logs the file at `index` of the
    /// manifest holds none of, as its sidecar's filters say. The file itself
    /// tells what a sidecar that cannot be read does not.
    fn leave_out_absent(&mut self, index: usize) {
        if self.keys.emitters.len() < 2 {
            return;
        }
        let held = self
            .keys
            .emitters
            .par_iter()
            .with_min_len(self.reads_of_a_thread(self.keys.emitters.len()))
            .map(|emitter| {
                self.running()?;
                let absent = self.source.rules_out(index, emitter, None)?;
                Ok((!absent).then_some(*emitter))
            })
            .collect::<Result<Vec<_>, SourceError>>();
        if let Ok(held) = held {
            self.keys.emitters = held.into_iter().flatten().collect();
        }
    }

    /// The units of `eras` that may hold logs the query takes, each once,
    /// with its era and the last key that asks for it, by era and key: the
    /// units of a first topic come in block order.
    fn units(&self, eras: &[QueryEra<'_>]) -> Result<Vec<(Place, LogUnit)>, SourceError> {
        let range = (self.range.start().0, self.range.end().0);
        let pairs = eras.len() * self.keys.len();
        let mut units: Vec<(Place, LogUnit)> = Vec::new();
        for first in (0..pairs).step_by(KEYS_AT_ONCE) {
            let keys = first..pairs.min(first + KEYS_AT_ONCE);
            let share = self.reads_of_a_thread(keys.len());
            let found = keys
                .into_par_iter()
                .with_min_len(share)
                .map(|at| {
                    self.running()?;
                    let (era, key) = (at / self.keys.len(), at % self.keys.len());
                    let (emitter, topic) = self.keys.get(key);
                    let units = (eras[era].logs)
                        .log_units(emitter, topic, range, &self.source.cache)
                        .map_err(unread)?;
                    Ok(((era, key), units))
                })
                .collect::<Result<Vec<_>, SourceError>>()?;
            for (place, unit) in found
                .into_iter()
                .flat_map(|(place, units)| units.into_iter().map(move |unit| (place, unit)))
            {
                // Keys next to each other share a unit.
                match units.last_mut() {
                    Some((last, same)) if last.0 == place.0 && same.is(&unit) => *last = place,
                    _ => units.push((place, unit)),
                }
            }
        }
        Ok(units)
    }

    /// The logs `eras` hold for the query, in no order, of the first eras
    /// that hold more than `most` of them or of all. An era may lack logs
    /// that come after its first `most` and one more.
    fn logs(
        &self,
        eras: &[QueryEra<'_>],
        most: usize,
    ) -> Result<Vec<Vec<(u64, Log)>>, SourceError> {
        let units = self.units(eras)?;
        // A scan of many units would push out everything else kept.
        let cache = (units.len() <= UNITS_AT_ONCE).then_some(&*self.source.cache);
        let mut logs: Vec<Vec<(u64, Log)>> = vec![Vec::new(); eras.len()];
        let mut left = units.as_slice();
        let (mut current, mut taken) = ((0, 0), 0);
        loop {
            // Later units of a first topic hold later blocks' logs: past
            // `most` of them the rest changes nothing.
            if taken > most {
                let same = left.partition_point(|(place, _)| *place <= current);
                left = &left[same..];
            }
            let Some(((next, _), _)) = left.first() else {
                break;
            };
            if logs[..*next].iter().map(Vec::len).sum::<usize>() > most {
                self.held.give_back(logs.drain(*next..).flatten());
                break;
            }
            let (now, later) = left.split_at(left.len().min(UNITS_AT_ONCE));
            left = later;
            let read = now
                .par_iter()
                .with_min_len(self.reads_of_a_thread(now.len()))
                .map(|(place, unit)| {
                    self.running()?;
                    let logs = (eras[place.0].logs)
                        .logs_in(
                            unit,
                            cache,
                            |emitter, topic| self.keys.hold(emitter, topic),
                            |topics, data| {
                                takes(&self.scope, topics) && self.held.take_log(topics, data)
                            },
                        )
                        .map_err(unread)?;
                    self.held.check()?;
                    Ok((*place, logs))
                })
                .collect::<Result<Vec<_>, SourceError>>()?;
            for (place, read) in read {
                if place != current {
                    (current, taken) = (place, 0);
                }
                if let (emitter, Some(topic)) = self.keys.get(place.1) {
                    taken += (read.iter())
                        .filter(|(_, log)| {
                            log.address == *emitter && log.topics.first() == Some(topic)
                        })
                        .count();
                }
                let logs = &mut logs[place.0];
                logs.extend(read);
                // The first ones by block and log index are all it takes.
                if most < logs.len() / 2 {
                    logs.select_nth_unstable_by_key(most, self::place);
                    self.held.give_back(logs.drain(most + 1..));
                }
            }
        }
        Ok(logs)
    }

    /// A frame of each of `blocks`, by era and number, with its logs.
    fn frames(
        &self,
        blocks: Vec<(&QueryEra<'_>, u64, Vec<Log>)>,
    ) -> Result<Vec<BlockFrame>, SourceError> {
        let topics = self.scope.topics.iter();
        let scope = 20 * self.scope.addresses.len()
            + 32 * topics.map(|topic| topic.alternatives.len()).sum::<usize>();
        self.held.take((blocks.len() * scope) as u64);
        self.held.check()?;
        // Of blocks that share a chunk of headers one brings it in.
        let chunk = |(era, number, _): &(&QueryEra<'_>, u64, _)| {
            let first = era.file.first_block;
            (first, (number - first) / HEADER_CHUNK_BLOCKS as u64)
        };
        let chunks: Vec<_> = blocks
            .chunk_by(|one, other| chunk(one) == chunk(other))
            .collect();
        let headers = chunks
            .par_iter()
            .with_min_len(self.reads_of_a_thread(chunks.len()))
            .map(|blocks| {
                self.running()?;
                let header = |(era, number, _): &(&QueryEra<'_>, u64, _)| {
                    let header = era.logs.block(*number, &self.source.cache);
                    (header.map_err(unread)?).ok_or_else(|| lacks_block(era.file, *number))
                };
                blocks.iter().map(header).collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, SourceError>>()?;
        Ok((blocks.into_iter().zip(headers.into_iter().flatten()))
            .map(|((era, number, logs), header)| {
                (self.source).frame(era.file, era.range, &self.scope, number, header, logs)
            })
            .collect())
    }
}

/// A file that cannot be read may be later, while one that holds something
/// else than it should does not change.
fn unread(error: CorpusError) -> SourceError {
    match error {
        CorpusError::Io { path, source } => {
            SourceError::Unavailable(format!("{}: {source}", path.display()))
        }
        other => SourceError::CorruptFrame(other.to_string()),
    }
}

fn lacks_block(file: &ManifestFile, number: u64) -> SourceError {
    SourceError::CorruptFrame(format!("{} lacks block {number}", file.name))
}

#[async_trait]
impl HistorySource for LogsSource {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    fn leaves_blocks_out(&self) -> bool {
        true
    }

    async fn matching_logs(
        &self,
        request: &DataRequest,
        most: usize,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<Option<Vec<BlockFrame>>, SourceError> {
        let budget = budget.validate()?;
        let (source, request) = (self.clone(), request.clone());
        tokio::task::spawn_blocking(move || {
            source.reading(|| source.find(&request, most, budget, &cancellation))
        })
        .await
        .map_err(|error| SourceError::Unavailable(error.to_string()))?
        .map(Some)
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        let scope = self.scope(request)?;
        let parts = self.parts(request.range)?;
        // A walk of a rare emitter's logs meets mostly eras without any.
        // They are looked up side by side here, and each run of them is one
        // chunk, which needs no other block's header than its ends'. An era
        // whose lookup fails may hold some: its own chunk reads the file,
        // which needs no sidecar, and reports what is wrong with it.
        let mut failed = 0;
        let may_hold: Vec<bool> = if request.sparse {
            stream::iter(parts.clone())
                .map(|(index, _)| {
                    let (source, scope) = (self.clone(), scope.clone());
                    async move {
                        tokio::task::spawn_blocking(move || source.may_hold(index, &scope))
                            .await
                            .map_err(|error| SourceError::Unavailable(error.to_string()))?
                    }
                })
                .buffered(LOOKUPS_AT_ONCE)
                .map(|held| match held {
                    Err(_) if failed < FAILED_LOOKUPS => {
                        failed += 1;
                        Ok(true)
                    }
                    held => held,
                })
                .try_collect()
                .await?
        } else {
            vec![true; parts.len()]
        };
        let parts: Vec<_> = parts.into_iter().zip(may_hold).collect();
        let mut chunks = Vec::new();
        let mut estimated_bytes = 0_u64;
        for run in parts.chunk_by(|(_, may_hold), (_, next)| !may_hold && !next) {
            let (((first, from), may_hold), ((last, to), _)) = (run[0], run[run.len() - 1]);
            let partition = postcard::to_allocvec(&Partition {
                index: first,
                scope: scope.clone(),
                sparse: request.sparse,
                empty_to: (!may_hold).then_some(last),
            })
            .map_err(|error| SourceError::InvalidPlan(format!("logs chunk: {error}")))?;
            chunks.push(SourceChunk {
                source_id: self.descriptor.id.clone(),
                range: BlockRange::new(from.start(), to.end())
                    .map_err(|error| SourceError::InvalidPlan(error.to_string()))?,
                partition,
                schema_version: self.descriptor.schema_version.clone(),
                expected_parent: None,
                estimated_bytes: None,
            });
            for ((index, _), _) in run {
                estimated_bytes =
                    estimated_bytes.saturating_add(self.manifest.files[*index].bytes / 64);
            }
        }
        let plan = SourcePlan {
            source_id: self.descriptor.id.clone(),
            request: request.clone(),
            chunks,
            estimated_bytes: Some(estimated_bytes),
            estimated_lag: Duration::ZERO,
            supplied: self.descriptor.capabilities,
            complete: self.descriptor.complete_capabilities,
            trust: self.descriptor.trust,
            schema_version: self.descriptor.schema_version.clone(),
            physical_plan: Vec::new(),
        };
        plan.validate()?;
        Ok(plan)
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        let budget = budget.validate()?;
        let partition: Partition = postcard::from_bytes(&chunk.partition)
            .ok()
            .filter(|_| {
                chunk.source_id == self.descriptor.id
                    && chunk.schema_version == self.descriptor.schema_version
            })
            .ok_or_else(|| SourceError::InvalidPlan("logs chunk is invalid".to_owned()))?;
        let files = &self.manifest.files;
        let last = files.get(partition.empty_to.unwrap_or(partition.index));
        let file = files
            .get(partition.index)
            .filter(|file| {
                file.first_block <= chunk.range.start().0
                    && last.is_some_and(|last| chunk.range.end().0 <= last.last_block)
            })
            .cloned()
            .ok_or_else(|| SourceError::InvalidPlan("unknown logs file".to_owned()))?;
        if cancellation.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        let source = self.clone();
        let range = chunk.range;
        let frames = match partition.empty_to {
            Some(_) => range.len().min(2),
            None => range.len(),
        };
        if frames > budget.max_frames {
            return Err(SourceError::BudgetExceeded {
                resource: "frames",
                limit: budget.max_frames,
                observed: frames,
            });
        }
        let capacity = budget
            .max_buffered_frames
            .min(usize::try_from(frames).unwrap_or(usize::MAX));
        let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
        let reader = tokio::task::spawn_blocking(move || {
            source.send_frames(&partition, &file, range, budget, &cancellation, &sender)
        });
        Ok(Box::pin(stream::try_unfold(
            (receiver, reader),
            |(mut receiver, reader)| async move {
                if let Some(frame) = receiver.recv().await {
                    return Ok(Some((frame, (receiver, reader))));
                }
                reader
                    .await
                    .map_err(|error| SourceError::Unavailable(error.to_string()))??;
                Ok(None)
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two groups may each hold a log at one place, which no chain has.
    #[test]
    fn a_file_with_two_logs_at_one_place_is_refused() {
        let file = ManifestFile {
            name: "logs".to_owned(),
            first_block: 0,
            last_block: 9,
            last_hash: alloy_primitives::B256::ZERO,
            bytes: 1,
            root: alloy_primitives::B256::ZERO,
            content_root: None,
            sidecar: None,
            reads: None,
        };
        let log = |emitter: u8, log_index| Log {
            address: Address::new([emitter; 20]),
            topics: Vec::new(),
            data: Vec::new(),
            transaction_hash: None,
            transaction_index: 0,
            log_index,
        };
        let mut logs = vec![(2, log(1, 0)), (1, log(1, 1)), (1, log(2, 0))];
        in_order(&file, &mut logs).expect("each at its own place");
        assert_eq!(
            logs.iter().map(place).collect::<Vec<_>>(),
            [(1, 0), (1, 1), (2, 0)]
        );
        logs.push((1, log(3, 1)));
        let refused = in_order(&file, &mut logs).expect_err("two at one place");
        assert!(refused.to_string().contains("two logs 1 of block 1"));
    }
}
