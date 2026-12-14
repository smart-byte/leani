//! Write `eraE` archives: one file per era of finalized post-merge blocks in
//! the public mirror's layout, plus the checksum catalog that lets the folder
//! serve as an `era_e` endpoint at once.

mod folder;
#[cfg(test)]
mod tests;
mod writer;

use std::{
    fs::File,
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use futures::{StreamExt as _, TryStreamExt as _, stream};
use leani_primitives::{
    BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId, Finality, LogFieldSet,
};
use leani_source_api::{
    DataRequest, FieldProjection, FilterSet, HistorySource, SourceBudget, SourceError,
    VerificationPolicy,
};
use tokio_util::sync::CancellationToken;

use crate::BLOCKS_PER_FILE;

pub use folder::ArchiveFolder;
pub use writer::EraWriter;

/// The first era wholly after the merge of a chain whose first
/// proof-of-stake block is `merge_block`: Mainnet's is era 1,897, from block
/// 15,540,224 on. Earlier eras hold proof-of-work blocks with ommers and
/// total difficulty, which this writer does not produce.
#[must_use]
pub const fn first_post_merge_era(merge_block: u64) -> u64 {
    merge_block.div_ceil(BLOCKS_PER_FILE)
}

/// The blocks of `era`.
#[must_use]
pub fn era_range(era: u64) -> BlockRange {
    let start = era.saturating_mul(BLOCKS_PER_FILE);
    let end = start.saturating_add(BLOCKS_PER_FILE - 1);
    BlockRange::new(BlockNumber(start), BlockNumber(end))
        .unwrap_or(BlockRange::single(BlockNumber(start)))
}

/// The archive file name of `era` on `network`, from its last block's hash.
#[must_use]
pub fn era_filename(network: &str, era: u64, last: BlockHash) -> String {
    format!("{network}-{era:05}-{}.erae", hex::encode(&last.0[..4]))
}

/// An era file in its archive folder: its era, and its name, length and
/// SHA-256 as the catalog lists them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WrittenEra {
    pub era: u64,
    pub filename: String,
    pub bytes: u64,
    pub sha256: [u8; 32],
}

/// Why an export or one of its steps failed.
#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    /// Reading or writing a file of the archive folder.
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    /// A frame an era file cannot hold.
    #[error("block {block}: {reason}")]
    Frame { block: u64, reason: String },
    /// Another export holds the lock at this path.
    #[error("another export holds {}", .0.display())]
    Locked(PathBuf),
    /// The catalog at this path cannot be replaced for lack of permission.
    #[error("cannot replace {}; if it is locked, unlock it with `chflags nouchg`", .0.display())]
    ImmutableCatalog(PathBuf),
    /// The history source failed or was cancelled.
    #[error("history source: {0}")]
    Source(#[from] SourceError),
    /// The folder's catalog is not a catalog of the network's eraE files.
    #[error("{0}")]
    Catalog(String),
}

/// How [`export_eras`] reads its source.
#[derive(Clone, Copy, Debug)]
pub struct ExportOptions {
    /// Chunks of an era opened at once. A chunk's frames stay in memory until
    /// the chunks before it are written.
    pub chunks_in_flight: usize,
    pub budget: SourceBudget,
}

/// An era [`export_eras`] has written.
#[derive(Clone, Copy, Debug)]
pub struct EraProgress {
    pub era: u64,
    pub to_era: u64,
    pub bytes: u64,
    pub elapsed: Duration,
}

/// What [`export_eras`] wrote, in era order.
#[derive(Debug)]
pub struct ExportReport {
    pub written: Vec<WrittenEra>,
}

/// Write each era from `folder`'s next one through `to_era` with the
/// finalized blocks of `source`, adding each to the catalog once its file is
/// in place, and call `progress` after each.
///
/// # Errors
///
/// Returns the first source, block, or I/O error, and a cancelled source
/// error once `cancellation` fires. The era that failed leaves no file and no
/// catalog line behind; the eras written before it stay.
pub async fn export_eras(
    source: &dyn HistorySource,
    folder: &mut ArchiveFolder,
    to_era: u64,
    options: &ExportOptions,
    cancellation: &CancellationToken,
    progress: &mut (dyn FnMut(&EraProgress) + Send),
) -> Result<ExportReport, ExportError> {
    let mut written = Vec::new();
    while folder.next_era() <= to_era {
        if cancellation.is_cancelled() {
            return Err(SourceError::Cancelled.into());
        }
        let era = folder.next_era();
        let started = Instant::now();
        let era_file = export_era(source, folder, era, options, cancellation).await?;
        folder.append(&era_file)?;
        progress(&EraProgress {
            era,
            to_era,
            bytes: era_file.bytes,
            elapsed: started.elapsed(),
        });
        written.push(era_file);
    }
    Ok(ExportReport { written })
}

/// Write `era` into `folder`, reading several of its chunks at once and
/// writing their frames in block order.
async fn export_era(
    source: &dyn HistorySource,
    folder: &ArchiveFolder,
    era: u64,
    options: &ExportOptions,
    cancellation: &CancellationToken,
) -> Result<WrittenEra, ExportError> {
    let plan = source
        .plan(&era_request(source.descriptor().chain_id, era))
        .await?;
    let mut writer = EraWriter::create(folder.scratch(), era)?;
    let mut chunks = stream::iter(&plan.chunks)
        .map(|chunk| async move {
            source
                .open(chunk, options.budget, cancellation.clone())
                .await?
                .try_collect::<Vec<_>>()
                .await
        })
        .buffered(options.chunks_in_flight.max(1));
    while let Some(frames) = chunks.next().await {
        for frame in frames? {
            writer.push(&frame)?;
        }
    }
    writer.finish(folder.scratch(), folder.path(), &folder.network)
}

/// What an era file holds of each block.
const EXPORTED: CapabilitySet = CapabilitySet::of(Capability::Header)
    .with(Capability::Body)
    .with(Capability::Receipts)
    .with(Capability::Withdrawals);

/// The request for the verified, finalized blocks of `era` on `chain_id`.
fn era_request(chain_id: ChainId, era: u64) -> DataRequest {
    DataRequest {
        chain_id,
        range: era_range(era),
        required: EXPORTED,
        log_fields: LogFieldSet::NONE,
        allow_filtered: false,
        projection: FieldProjection::default(),
        filters: FilterSet::default(),
        minimum_finality: Finality::Finalized,
        verification_policy: VerificationPolicy::CompleteCryptographic,
        sparse: false,
    }
}

/// Write `bytes` to a new file at `path` and sync it.
fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// Sync the directory at `path`, so the entries renamed into it persist.
fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}
