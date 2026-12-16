//! The logs corpus of a state corpus, written from its blocks' receipts.

use std::{num::NonZeroUsize, path::Path, sync::Arc, time::Instant};

use anyhow::{Context, Result, anyhow, ensure};
use leani_primitives::{BlockNumber, BlockRange};
use leani_retro_bal::{BLOCKS_PER_ERA, EraFile, Listing, ManifestFile};
use leani_source_erae::EraeSource;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::read_corpus;
use crate::process::Exit;

/// Eras a logs corpus is written for at once by default: each is held in
/// memory until its file is written.
const LOGS_JOBS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

/// Write the logs of eras `from_era` through `to_era`, read from eraE, to
/// the logs corpus in `out`.
pub(super) async fn logs(
    corpus: &Path,
    out: &Path,
    from_era: u64,
    to_era: Option<u64>,
    chain: &leani_chain::Chain,
    erae_endpoint: Option<url::Url>,
    jobs: Option<NonZeroUsize>,
) -> Result<Exit> {
    let manifest = read_corpus(corpus)?;
    let config = crate::process::erae_config_for(chain, erae_endpoint.as_ref())?;
    let (chain_id, network) = (config.chain_id, config.network.clone());
    ensure!(
        manifest.chain_id == chain_id.0,
        "the corpus is of chain {}, the eraE mirror of chain {}",
        manifest.chain_id,
        chain_id.0
    );
    let listed: Vec<ManifestFile> = manifest
        .files
        .iter()
        .filter(|file| {
            let era = file.first_block / BLOCKS_PER_ERA;
            era >= from_era && to_era.is_none_or(|to_era| era <= to_era)
        })
        .cloned()
        .collect();
    ensure!(!listed.is_empty(), "the corpus holds no era in that range");
    let source = Arc::new(EraeSource::new(config)?);
    let mut writer = leani_retro_bal::LogsWriter::open(out, &network, chain_id.0)?;
    // An era's files together: an era is written under names of its own.
    let mut eras: Vec<(Vec<ManifestFile>, _)> = Vec::new();
    for file in &listed {
        match eras.last_mut() {
            Some((files, _))
                if files[0].first_block / BLOCKS_PER_ERA == file.first_block / BLOCKS_PER_ERA =>
            {
                files.push(file.clone());
            }
            _ => eras.push((vec![file.clone()], writer.era())),
        }
    }
    let started = Instant::now();
    let mut total = 0_u64;
    in_order(
        eras,
        jobs.unwrap_or(LOGS_JOBS),
        |(files, era)| {
            let (source, corpus) = (source.clone(), corpus.to_owned());
            tokio::spawn(async move { log_era(&source, &corpus, &files, era).await })
        },
        |(entry, era, logs), keep| {
            let Some(entry) = entry else {
                return Ok(());
            };
            if !keep {
                return Ok(writer.discard(&entry)?);
            }
            writer.commit(entry)?;
            total += logs;
            info!(
                era,
                logs,
                seconds = started.elapsed().as_secs(),
                "wrote an era's logs"
            );
            Ok(())
        },
    )
    .await?;
    info!(eras = listed.len(), logs = total, "wrote the logs corpus");
    Ok(Exit::Success)
}

/// Run `work` on each of `items`, at most `jobs` at once, and hand the
/// results to `take` in the items' order, with `true` to keep each. After a
/// failure the work under way is waited for and its results handed on with
/// `false`, so nothing runs once this returns.
pub(super) async fn in_order<T, R>(
    items: impl IntoIterator<Item = T>,
    jobs: NonZeroUsize,
    mut work: impl FnMut(T) -> tokio::task::JoinHandle<Result<R>>,
    mut take: impl FnMut(R, bool) -> Result<()>,
) -> Result<()> {
    let mut items = items.into_iter();
    let mut running = std::collections::VecDeque::new();
    let mut failure = None;
    loop {
        while failure.is_none()
            && running.len() < jobs.get()
            && let Some(item) = items.next()
        {
            running.push_back(work(item));
        }
        let Some(task) = running.pop_front() else {
            break;
        };
        let done = task
            .await
            .map_err(anyhow::Error::from)
            .and_then(|done| done);
        match done {
            Ok(done) if failure.is_none() => {
                if let Err(error) = take(done, true) {
                    failure = Some(error);
                }
            }
            Ok(done) => {
                if let Err(error) = take(done, false) {
                    warn!(error = format!("{error:#}"), "after a failure");
                }
            }
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    failure.map_or(Ok(()), Err)
}

/// The logs of `files`, the state corpus's files of one era, from eraE,
/// each block's hash checked against the corpus's, written to `era`'s
/// file: the entry listing it, the era and its logs.
async fn log_era(
    source: &EraeSource,
    corpus: &Path,
    files: &[ManifestFile],
    mut era: leani_retro_bal::LogsEra,
) -> Result<(Option<ManifestFile>, u64, u64)> {
    let mut logs = 0_u64;
    for file in files {
        logs += log_file(source, corpus, file, &mut era).await?;
    }
    let number = files
        .first()
        .map_or(0, |file| file.first_block / BLOCKS_PER_ERA);
    let entry = tokio::task::spawn_blocking(move || era.write()).await??;
    Ok((entry, number, logs))
}

/// Push the logs of the state corpus's file `file` to `era`; their count.
async fn log_file(
    source: &EraeSource,
    corpus: &Path,
    file: &ManifestFile,
    era: &mut leani_retro_bal::LogsEra,
) -> Result<u64> {
    use futures::TryStreamExt as _;
    use leani_source_api::HistorySource as _;

    let number = file.first_block / BLOCKS_PER_ERA;
    let chain_id = source.descriptor().chain_id;
    let state = EraFile::open_local(corpus, file, Listing::Corpus, chain_id.0)?;
    // An era's header chunks, read once each as its blocks are pinned.
    let headers = leani_retro_bal::RecordCache::new(1 << 20);
    // The corpus's blocks exactly, a partial last era's too.
    let request = leani_source_api::DataRequest {
        chain_id,
        range: BlockRange::new(BlockNumber(file.first_block), BlockNumber(file.last_block))?,
        required: leani_primitives::CapabilitySet::of(leani_primitives::Capability::Header)
            .with(leani_primitives::Capability::Logs),
        log_fields: leani_primitives::LogFieldSet::ALL,
        allow_filtered: false,
        projection: leani_source_api::FieldProjection::default(),
        filters: leani_source_api::FilterSet::default(),
        minimum_finality: leani_primitives::Finality::Finalized,
        verification_policy: leani_source_api::VerificationPolicy::TrustedDataset,
        sparse: false,
    };
    let budget = leani_source_api::SourceBudget {
        max_input_bytes: 8 << 30,
        max_frame_bytes: 64 << 20,
        max_frames: BLOCKS_PER_ERA,
        max_buffered_frames: 64,
        max_in_flight_requests: 4,
        temporary_disk_bytes: 1,
        max_resident_bytes: 4 << 30,
    };
    let plan = source
        .plan(&request)
        .await
        .with_context(|| format!("plan era {number}"))?;
    let mut logs = 0_u64;
    for chunk in &plan.chunks {
        let frames: Vec<leani_primitives::BlockFrame> = source
            .open(chunk, budget, CancellationToken::new())
            .await
            .with_context(|| format!("read era {number}"))?
            .try_collect()
            .await
            .with_context(|| format!("read era {number}"))?;
        for frame in frames {
            let block_number = frame.block.number.0;
            let pinned = state
                .header(block_number, &headers)?
                .map(|(hash, _, _)| hash);
            let block = pinned_log_block(&frame, pinned)
                .with_context(|| format!("block {block_number}"))?;
            logs += block.logs.len() as u64;
            era.push(&block)?;
        }
    }
    Ok(logs)
}

/// `frame`'s logs, as a logs corpus takes them, from a block whose hash is
/// `pinned`, the state corpus's: one of another hash, from another branch
/// or a mirror's other bytes, is refused.
pub(super) fn pinned_log_block(
    frame: &leani_primitives::BlockFrame,
    pinned: Option<leani_primitives::BlockHash>,
) -> Result<leani_retro_bal::LogBlock> {
    ensure!(
        pinned == Some(frame.block.hash),
        "eraE serves block {} under hash {}, the corpus names {}",
        frame.block.number.0,
        frame.block.hash,
        pinned.map_or_else(|| "none".to_owned(), |hash| hash.to_string())
    );
    log_block(frame)
}

/// `frame`'s logs, as a logs corpus takes them.
fn log_block(frame: &leani_primitives::BlockFrame) -> Result<leani_retro_bal::LogBlock> {
    let leani_primitives::Material::Complete(logs) = &frame.logs else {
        return Err(anyhow!("the frame has no complete logs"));
    };
    Ok(leani_retro_bal::LogBlock {
        number: frame.block.number.0,
        hash: frame.block.hash,
        parent_hash: frame.block.parent_hash,
        timestamp: frame.block.timestamp,
        state_root: leani_primitives::BlockHash::ZERO,
        logs: logs.clone(),
    })
}
