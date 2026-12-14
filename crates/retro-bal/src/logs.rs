//! A logs corpus: one era file per era of a chain's logs, in the corpus's
//! format, each emitter's logs grouped by their first topic, so the logs of
//! one contract and event over a range take a few reads per era instead of
//! every block's receipts. Its headers record holds each block's hash and
//! timestamp; a builder may leave its state roots zero. Its manifest names
//! [`LOGS_FORMAT`], which a state reader refuses. As a history source it answers log requests that name
//! their emitters, cut down to what they ask for; others it leaves to the
//! sources behind it.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use futures::stream;
use leani_primitives::{
    BlockFrame, BlockHash, BlockNumber, BlockRange, BlockRef, Capability, CapabilitySet, ChainId,
    Completeness, FilterScope, Finality, Log, Material, MissingReason, ObjectIdentity, Provenance,
    SourceId, SourceKind, TrustModel, VerificationCheck, VerificationReport,
};
use leani_source_api::{
    BlockFrameStream, DataRequest, FinalityModel, HistorySource, Partitioning, SourceBudget,
    SourceChunk, SourceDescriptor, SourceError, SourcePlan,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{
    BLOCKS_PER_ERA, CorpusError, EraFile, LOGS_FORMAT, MANIFEST, Manifest, ManifestFile, RangeRead,
    RecordCache, keys::EraContent,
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

/// A logs corpus as a history source of logs.
#[derive(Clone)]
pub struct LogsSource {
    descriptor: SourceDescriptor,
    manifest: Arc<Manifest>,
    location: PathBuf,
    opener: Arc<LogsOpener>,
    cache: Arc<RecordCache>,
    /// The files opened so far, by their place in the manifest: an opened
    /// file keeps its footer, index top and chunk hashes.
    opened: Arc<std::sync::Mutex<crate::Lru<usize, Arc<EraFile>>>>,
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
        Self::with_files(
            id,
            manifest,
            directory.to_owned(),
            Box::new(move |name| {
                let file: Arc<dyn RangeRead> = Arc::new(fs::File::open(base.join(name))?);
                Ok(file)
            }),
            priority,
        )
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
            cache: Arc::new(RecordCache::new(CACHE_BYTES)),
            opened: Arc::new(std::sync::Mutex::new(crate::Lru::new(LOGS_OPEN_FILES))),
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
            let era = self.era(index, file)?;
            let warmed = era
                .warm_address(address, &self.cache)
                .map_err(|error| match error {
                    CorpusError::Io { path, source } => {
                        SourceError::Unavailable(format!("{}: {source}", path.display()))
                    }
                    other => SourceError::CorruptFrame(other.to_string()),
                })?;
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
            let file = &self.manifest.files[index];
            let era = self.era(index, file)?;
            let (_, bytes) = era
                .estimate_address_bytes(address, &self.cache)
                .map_err(|error| match error {
                    CorpusError::Io { path, source } => {
                        SourceError::Unavailable(format!("{}: {source}", path.display()))
                    }
                    other => SourceError::CorruptFrame(other.to_string()),
                })?;
            sampled_bytes = sampled_bytes.saturating_add(bytes);
            sampled_count += 1;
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

    /// The manifest's file at `index`, kept open among the
    /// [`LOGS_OPEN_FILES`] used last.
    fn era(&self, index: usize, file: &ManifestFile) -> Result<Arc<EraFile>, SourceError> {
        let opened = || {
            self.opened
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        if let Some(era) = opened().get(&index) {
            return Ok(era);
        }
        let era = Arc::new(self.open_era(file)?);
        opened().insert(index, era.clone());
        Ok(era)
    }

    fn open_era(&self, file: &ManifestFile) -> Result<EraFile, SourceError> {
        let corrupt = |error: CorpusError| SourceError::CorruptFrame(error.to_string());
        let opener = |name: &str| (self.opener)(name);
        let era = EraFile::open_listed(
            &opener,
            &self.location,
            file,
            crate::Listing::Logs,
            self.manifest.chain_id,
        )
        .map_err(|error| match error {
            CorpusError::Io { path, source } => {
                SourceError::Unavailable(format!("{}: {source}", path.display()))
            }
            other => corrupt(other),
        })?;
        Ok(era)
    }

    /// The frames of `range`, a chunk of `file`, the manifest's file at
    /// `index`: each block's logs that `scope` takes.
    fn send_frames(
        &self,
        partition: &Partition,
        file: &ManifestFile,
        range: BlockRange,
        budget: SourceBudget,
        cancellation: &CancellationToken,
        sender: &tokio::sync::mpsc::Sender<BlockFrame>,
    ) -> Result<(), SourceError> {
        let corrupt = |error: CorpusError| SourceError::CorruptFrame(error.to_string());
        let scope = &partition.scope;
        let era = self.era(partition.index, file)?;
        let stopped = || cancellation.is_cancelled() || sender.is_closed();
        let (from, to) = (range.start().0, range.end().0);
        let first_topics = scope
            .topics
            .iter()
            .find(|topic| topic.position == 0)
            .map(|topic| topic.alternatives.clone());
        // Each log the scope takes counts toward the budget as it is read,
        // so an emitter's logs past it are never held.
        let (mut logs, mut held) = (Vec::new(), 0_u64);
        let topics: Vec<Option<Option<[u8; 32]>>> = match &first_topics {
            Some(alternatives) => alternatives
                .iter()
                .map(|topic| Some(Some(*topic)))
                .collect(),
            None => vec![None],
        };
        let (resource, limit) = if budget.max_resident_bytes < budget.max_input_bytes {
            ("resident_bytes", budget.max_resident_bytes)
        } else {
            ("input_bytes", budget.max_input_bytes)
        };
        for address in &scope.addresses {
            for topic in &topics {
                if stopped() {
                    return Err(SourceError::Cancelled);
                }
                era.for_each_log(address, *topic, (from, to), &self.cache, |block, log| {
                    if stopped() {
                        return std::ops::ControlFlow::Break(());
                    }
                    if takes(scope, &log) {
                        held = held.saturating_add(log.estimated_heap_bytes());
                        if held > limit {
                            return std::ops::ControlFlow::Break(());
                        }
                        logs.push((block, log));
                    }
                    std::ops::ControlFlow::Continue(())
                })
                .map_err(corrupt)?;
                if held > limit {
                    return Err(SourceError::BudgetExceeded {
                        resource,
                        limit,
                        observed: held,
                    });
                }
            }
        }
        logs.sort_unstable_by_key(|(block, log)| (*block, log.log_index));
        logs.dedup_by_key(|(block, log)| (*block, log.log_index));
        let mut input_bytes = 0_u64;
        let mut logs = logs.into_iter().peekable();
        for number in from..=to {
            if stopped() {
                return Err(SourceError::Cancelled);
            }
            let mut block_logs = Vec::new();
            while let Some((_, log)) = logs.next_if(|(block, _)| *block == number) {
                block_logs.push(log);
            }
            let (hash, parent_hash, timestamp) = era
                .block(number, &self.cache)
                .map_err(corrupt)?
                .ok_or_else(|| {
                SourceError::CorruptFrame(format!("{} lacks block {number}", file.name))
            })?;
            let frame = self.frame(
                file,
                range,
                scope,
                number,
                (hash, parent_hash, timestamp),
                block_logs,
            );
            let bytes = frame.estimated_heap_bytes();
            if bytes > budget.max_frame_bytes {
                return Err(SourceError::BudgetExceeded {
                    resource: "frame_bytes",
                    limit: budget.max_frame_bytes,
                    observed: bytes,
                });
            }
            input_bytes = input_bytes.saturating_add(bytes);
            if input_bytes > budget.max_input_bytes {
                return Err(SourceError::BudgetExceeded {
                    resource: "input_bytes",
                    limit: budget.max_input_bytes,
                    observed: input_bytes,
                });
            }
            if sender.blocking_send(frame).is_err() {
                return Ok(());
            }
        }
        Ok(())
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
        }
    }
}

/// Whether `scope`, a request's, takes `log`, of one of its emitters: its
/// topics match each position the scope constrains. A log without a topic
/// at a constrained position does not match.
fn takes(scope: &FilterScope, log: &Log) -> bool {
    scope.topics.iter().all(|topic| {
        log.topics
            .get(usize::from(topic.position))
            .is_some_and(|value| topic.alternatives.contains(value))
    })
}

/// What one chunk reads: its file and the request's scope.
#[derive(Deserialize, Serialize)]
struct Partition {
    index: usize,
    scope: FilterScope,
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
            || request.sparse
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

#[async_trait]
impl HistorySource for LogsSource {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        let scope = self.scope(request)?;
        let mut chunks = Vec::new();
        let mut estimated_bytes = 0_u64;
        let mut next = request.range.start().0;
        for (index, file) in self.manifest.files.iter().enumerate() {
            if file.last_block < next || file.first_block > request.range.end().0 {
                continue;
            }
            if file.first_block > next {
                break;
            }
            let end = file.last_block.min(request.range.end().0);
            let partition = postcard::to_allocvec(&Partition {
                index,
                scope: scope.clone(),
            })
            .map_err(|error| SourceError::InvalidPlan(format!("logs chunk: {error}")))?;
            chunks.push(SourceChunk {
                source_id: self.descriptor.id.clone(),
                range: BlockRange::new(BlockNumber(next), BlockNumber(end))
                    .map_err(|error| SourceError::InvalidPlan(error.to_string()))?,
                partition,
                schema_version: self.descriptor.schema_version.clone(),
                expected_parent: None,
                estimated_bytes: None,
            });
            estimated_bytes = estimated_bytes.saturating_add(file.bytes / 64);
            next = end + 1;
            if next > request.range.end().0 {
                break;
            }
        }
        if next <= request.range.end().0 {
            return Err(SourceError::MissingRange(
                BlockRange::new(BlockNumber(next), request.range.end())
                    .map_err(|error| SourceError::InvalidPlan(error.to_string()))?,
            ));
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
        let file = self
            .manifest
            .files
            .get(partition.index)
            .filter(|file| {
                file.first_block <= chunk.range.start().0 && chunk.range.end().0 <= file.last_block
            })
            .cloned()
            .ok_or_else(|| SourceError::InvalidPlan("unknown logs file".to_owned()))?;
        if cancellation.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        let source = self.clone();
        let range = chunk.range;
        if range.len() > budget.max_frames {
            return Err(SourceError::BudgetExceeded {
                resource: "frames",
                limit: budget.max_frames,
                observed: range.len(),
            });
        }
        let capacity = budget
            .max_buffered_frames
            .min(usize::try_from(range.len()).unwrap_or(usize::MAX));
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
