//! The locator of a corpus's block and transaction hashes, written from
//! its blocks.

use std::{num::NonZeroUsize, path::Path, sync::Arc, time::Instant};

use alloy_primitives::B256;
use anyhow::{Context, Result, ensure};
use leani_primitives::{BlockNumber, BlockRange};
use leani_retro_bal::BLOCKS_PER_ERA;
use leani_source_erae::EraeSource;
use reth_primitives_traits::Block as _;
use tokio_util::sync::CancellationToken;
use tracing::info;

use super::{ARCHIVE_OPEN_FILES, raise_open_files};
use crate::process::Exit;

/// Blocks one read of the locator asks eraE for: a part of an era, so the
/// reads in flight hold a few hundred megabytes of blocks.
const LOCATOR_CHUNK_BLOCKS: u64 = 512;

/// Hashes the locator gathers in memory before it leaves them in a run.
pub(in crate::process) const LOCATOR_RUN_BYTES: usize = 1 << 30;

/// `from_block` through `to_block`, both at most `u32::MAX`, in chunks of
/// at most [`LOCATOR_CHUNK_BLOCKS`], none across eras.
fn locator_ranges(from_block: u64, to_block: u64) -> impl Iterator<Item = BlockRange> {
    let mut next = Some(from_block).filter(|from_block| *from_block <= to_block);
    std::iter::from_fn(move || {
        let start = next?;
        let era_end = start / BLOCKS_PER_ERA * BLOCKS_PER_ERA + BLOCKS_PER_ERA - 1;
        let end = era_end.min(start + LOCATOR_CHUNK_BLOCKS - 1).min(to_block);
        next = Some(end + 1).filter(|next| *next <= to_block);
        Some(
            BlockRange::new(BlockNumber(start), BlockNumber(end))
                .unwrap_or_else(|_| unreachable!()),
        )
    })
}

/// The blocks of `range` from eraE, each its number, its hash and its
/// transactions' hashes, hashed on a blocking thread, and the parent hash
/// of its first block.
async fn read_hashed(
    source: Arc<EraeSource>,
    range: BlockRange,
    budget: leani_source_api::SourceBudget,
) -> Result<(B256, Vec<(u64, B256, Vec<B256>)>)> {
    let read = source
        .execution_blocks(range, budget, &CancellationToken::new())
        .await
        .with_context(|| format!("read blocks {}..={}", range.start().0, range.end().0))?;
    tokio::task::spawn_blocking(move || {
        let parent = read.first().map(|block| block.header.parent_hash);
        let hashed = read
            .into_iter()
            .map(|block| {
                let sealed = block.seal_slow();
                let transactions = sealed
                    .body()
                    .transactions()
                    .map(|transaction| *transaction.tx_hash())
                    .collect();
                (sealed.number, sealed.hash(), transactions)
            })
            .collect();
        (parent.unwrap_or_default(), hashed)
    })
    .await
    .context("hash blocks")
}

/// Check that `chunk`, whose first block's parent is `parent`, follows the
/// chunk before, whose last block's hash is `last_hash`.
fn follows(last_hash: Option<B256>, parent: B256, chunk: &[(u64, B256, Vec<B256>)]) -> Result<()> {
    let first = chunk.first().map_or(0, |(number, _, _)| *number);
    ensure!(
        last_hash.is_none_or(|last_hash| last_hash == parent),
        "eraE serves block {first} on another parent than block {}",
        first.saturating_sub(1)
    );
    Ok(())
}

/// Add the hashes of blocks `from_block` through `to_block` and their
/// transactions, read from eraE `jobs` chunks at a time, to the locator in
/// `out`, each bucket merged once at the end.
pub(super) async fn locator(
    out: &Path,
    from_block: u64,
    to_block: u64,
    chain: &leani_chain::Chain,
    erae_endpoint: Option<url::Url>,
    jobs: NonZeroUsize,
) -> Result<Exit> {
    use futures::StreamExt as _;

    ensure!(from_block <= to_block, "--from-block is past --to-block");
    ensure!(
        u32::try_from(to_block).is_ok(),
        "a locator names blocks through {} only",
        u32::MAX
    );
    let config = crate::process::erae_config_for(chain, erae_endpoint.as_ref())?;
    let source = Arc::new(EraeSource::new(config)?);
    raise_open_files(ARCHIVE_OPEN_FILES);
    let budget = leani_source_api::SourceBudget {
        max_input_bytes: 4 << 30,
        max_frame_bytes: 64 << 20,
        max_frames: 8_192,
        max_buffered_frames: 64,
        max_in_flight_requests: 4,
        temporary_disk_bytes: 1,
        max_resident_bytes: 2 << 30,
    };
    let ranges = locator_ranges(from_block, to_block);
    let (sender, mut receiver) =
        tokio::sync::mpsc::channel::<Vec<(u64, B256, Vec<B256>)>>(jobs.get());
    let directory = out.to_owned();
    let writer = tokio::task::spawn_blocking(move || -> Result<()> {
        let locator = leani_archive::Locator::open(&directory);
        let mut adding = locator.adding(LOCATOR_RUN_BYTES)?;
        while let Some(hashed) = receiver.blocking_recv() {
            adding.add(&hashed)?;
        }
        adding.finish()?;
        Ok(())
    });
    let started = Instant::now();
    let (mut blocks, mut transactions, mut reported) = (0_u64, 0_u64, 0_u64);
    let mut hashed = futures::stream::iter(ranges)
        // A task of its own each, as eraE checks a body as it reads it,
        // aborted once the stream is dropped after a failure.
        .map(|range| {
            tokio_util::task::AbortOnDropHandle::new(tokio::spawn(read_hashed(
                source.clone(),
                range,
                budget,
            )))
        })
        .buffered(jobs.get());
    let mut failed = None;
    // Each chunk's first block follows the chunk before: eraE checks the
    // links within a request only.
    let mut last_hash = None;
    while let Some(chunk) = hashed.next().await {
        let chunk = match chunk
            .context("read blocks")
            .and_then(|read| read)
            .and_then(|(parent, chunk)| follows(last_hash, parent, &chunk).map(|()| chunk))
        {
            Ok(chunk) => chunk,
            Err(error) => {
                failed = Some(error);
                break;
            }
        };
        last_hash = chunk.last().map(|(_, hash, _)| *hash);
        let through = chunk.last().map_or(0, |(number, _, _)| *number);
        blocks += chunk.len() as u64;
        transactions += chunk
            .iter()
            .map(|(_, _, hashes)| hashes.len() as u64)
            .sum::<u64>();
        if sender.send(chunk).await.is_err() {
            break;
        }
        if blocks / 100_000 > reported || through == to_block {
            reported = blocks / 100_000;
            info!(
                through,
                blocks,
                transactions,
                seconds = started.elapsed().as_secs(),
                "located"
            );
        }
    }
    drop(sender);
    drop(hashed);
    // What was read before a failure still reaches the buckets: a locator
    // that lacks a hash only misses it.
    writer.await??;
    if let Some(error) = failed {
        return Err(error);
    }
    info!(
        blocks,
        transactions,
        seconds = started.elapsed().as_secs(),
        "merged the locator's buckets"
    );
    Ok(Exit::Success)
}
