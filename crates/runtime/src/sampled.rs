//! History for a sparse request that samples headers every so many blocks,
//! on a node whose chain state holds every block's hash: the source reads
//! the sampled blocks alone, and the hashes of the blocks between, which
//! coverage keeps, come from the chain state.

use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use leani_primitives::{
    BlockFrame, BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, Sampling,
};
use leani_processor_api::ChainState;
use leani_source_api::{
    BlockFrameStream, DataRequest, HistorySource, SourceAcquisitionMetrics, SourceBudget,
    SourceChunk, SourceDescriptor, SourceError, SourcePlan, VerificationPolicy,
};
use tokio_util::sync::CancellationToken;

/// Sampling every fewer blocks than this reads every block: a source reads
/// that many headers in a request or two, and each sampled block is a
/// request of its own.
const FEWEST_BLOCKS_BETWEEN: u64 = 256;
/// Block hashes read from the chain state at once.
const HASHES_AT_ONCE: usize = 16;

#[derive(Clone)]
pub(crate) struct SampledHeaders {
    inner: Arc<dyn HistorySource>,
    chain: Arc<dyn ChainState>,
    /// The request whose blocks are sampled, read one block at a time.
    request: DataRequest,
    every: u64,
}

impl SampledHeaders {
    /// `source` reading only the blocks `request` sends, or `None` when it
    /// must read every block: the request takes more than headers, is not
    /// sampled by block count or checks all it reads against the chain's
    /// own commitments, which a hash from `chain` is not, or `chain` does
    /// not hold its range.
    ///
    /// # Errors
    ///
    /// Returns an error when the chain state cannot be read.
    pub(crate) async fn over(
        source: &Arc<dyn HistorySource>,
        chain: Option<Arc<dyn ChainState>>,
        request: &DataRequest,
    ) -> Result<Option<Self>, SourceError> {
        let sampling = request.filter_scope().and_then(|scope| scope.sampling);
        let (Some(chain), Some(Sampling::Blocks(every))) = (chain, sampling) else {
            return Ok(None);
        };
        if !request.sparse
            || request.required != CapabilitySet::of(Capability::Header)
            || request.verification_policy == VerificationPolicy::CompleteCryptographic
            || every < FEWEST_BLOCKS_BETWEEN
        {
            return Ok(None);
        }
        // An archive holds a run of blocks, so one that holds both ends
        // holds those between.
        for end in [request.range.start(), request.range.end()] {
            if hash(chain.as_ref(), end.0).await?.is_none() {
                return Ok(None);
            }
        }
        Ok(Some(Self {
            inner: source.clone(),
            chain,
            request: request.clone(),
            every,
        }))
    }

    /// Block `number` from the source, listing the hashes of the blocks
    /// from `after` up to it, which no frame is sent for.
    async fn frame(
        &self,
        after: u64,
        number: u64,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrame, SourceError> {
        skipped_fit(after, number, budget.max_frame_bytes)?;
        let single = DataRequest {
            range: BlockRange::single(BlockNumber(number)),
            sparse: false,
            ..self.request.clone()
        };
        let read = async {
            let plan = self.inner.plan(&single).await?;
            plan.validate()?;
            let [chunk] = plan.chunks.as_slice() else {
                return Err(SourceError::InvalidPlan(format!(
                    "the plan for block {number} alone has several chunks"
                )));
            };
            self.inner
                .open(chunk, budget, cancellation)
                .await?
                .try_next()
                .await
        };
        let hashes = stream::iter(after..=number)
            .map(|number| async move {
                hash(self.chain.as_ref(), number).await?.ok_or_else(|| {
                    SourceError::Unavailable(format!(
                        "the node's chain state holds no hash of block {number}"
                    ))
                })
            })
            .buffered(HASHES_AT_ONCE)
            .try_collect::<Vec<_>>();
        let (frame, mut hashes) = tokio::try_join!(read, hashes)?;
        let mut frame = frame.ok_or_else(|| {
            SourceError::CorruptFrame(format!("the source sent no frame for block {number}"))
        })?;
        let held = hashes.pop();
        if frame.block.number.0 != number || held != Some(frame.block.hash) {
            return Err(SourceError::CorruptFrame(format!(
                "the source sent block {} with hash {:?} for block {number}, whose hash is \
                 {held:?} by the node's chain state",
                frame.block.number.0, frame.block.hash
            )));
        }
        frame.skipped = hashes;
        Ok(frame)
    }
}

impl std::fmt::Debug for SampledHeaders {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SampledHeaders")
            .field("source", &self.inner.descriptor().id)
            .field("every", &self.every)
            .finish_non_exhaustive()
    }
}

/// Checks that the hashes a frame lists for the blocks `after..number`, which
/// it skips, fit `max_frame_bytes`, before any is read: a sampling interval
/// wide enough to skip more blocks than a frame may hold is refused.
fn skipped_fit(after: u64, number: u64, max_frame_bytes: u64) -> Result<(), SourceError> {
    let hash_bytes = u64::try_from(std::mem::size_of::<BlockHash>()).unwrap_or(u64::MAX);
    let observed = number.saturating_sub(after).saturating_mul(hash_bytes);
    if observed > max_frame_bytes {
        return Err(SourceError::BudgetExceeded {
            resource: "frame_bytes",
            limit: max_frame_bytes,
            observed,
        });
    }
    Ok(())
}

async fn hash(chain: &dyn ChainState, number: u64) -> Result<Option<BlockHash>, SourceError> {
    chain
        .block_hash(BlockNumber(number))
        .await
        .map_err(|error| SourceError::Unavailable(format!("the node's chain state: {error}")))
}

/// The blocks of `range` a request sampled every `every` blocks sends: its
/// ends, and each block whose number plus one is a multiple of `every`.
fn sent(range: BlockRange, every: u64) -> Vec<u64> {
    let (first, last) = (range.start().0, range.end().0);
    let mut sent = vec![first];
    let mut next = first.checked_add(every - 1 - first % every);
    while let Some(number) = next.filter(|number| *number < last) {
        if number > first {
            sent.push(number);
        }
        next = number.checked_add(every);
    }
    if last > first {
        sent.push(last);
    }
    sent
}

#[async_trait]
impl HistorySource for SampledHeaders {
    fn descriptor(&self) -> &SourceDescriptor {
        self.inner.descriptor()
    }

    fn acquisition_metrics(&self) -> Option<SourceAcquisitionMetrics> {
        self.inner.acquisition_metrics()
    }

    /// The source's plan as one chunk: its frames are few, and each is a
    /// read of its own.
    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        let mut plan = self.inner.plan(request).await?;
        plan.chunks = vec![SourceChunk {
            source_id: plan.source_id.clone(),
            range: request.range,
            partition: Vec::new(),
            schema_version: plan.schema_version.clone(),
            expected_parent: None,
            estimated_bytes: None,
        }];
        plan.estimated_bytes = None;
        Ok(plan)
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        let sent = sent(chunk.range, self.every);
        let after =
            std::iter::once(sent[0]).chain(sent.iter().map(|number| number.saturating_add(1)));
        let reads = after.zip(sent.iter().copied()).collect::<Vec<_>>();
        let source = self.clone();
        Ok(stream::iter(reads)
            .map(move |(after, number)| {
                let source = source.clone();
                let cancellation = cancellation.clone();
                async move { source.frame(after, number, budget, cancellation).await }
            })
            .buffered(budget.max_in_flight_requests.max(1))
            .boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(start: u64, end: u64) -> BlockRange {
        BlockRange::new(BlockNumber(start), BlockNumber(end)).expect("range")
    }

    #[test]
    fn a_frame_whose_skipped_hashes_exceed_its_budget_is_refused() {
        let hash = u64::try_from(std::mem::size_of::<BlockHash>()).expect("hash size");
        assert!(skipped_fit(0, 3, 3 * hash).is_ok());
        assert!(skipped_fit(5, 5, 0).is_ok());
        assert!(matches!(
            skipped_fit(0, 4, 3 * hash),
            Err(SourceError::BudgetExceeded {
                resource: "frame_bytes",
                limit,
                observed,
            }) if limit == 3 * hash && observed == 4 * hash
        ));
    }

    #[test]
    fn a_range_sends_its_ends_and_the_last_block_of_each_period() {
        assert_eq!(sent(range(0, 1_023), 256), [0, 255, 511, 767, 1_023]);
        assert_eq!(sent(range(250, 600), 256), [250, 255, 511, 600]);
        assert_eq!(sent(range(255, 512), 256), [255, 511, 512]);
        assert_eq!(sent(range(255, 255), 256), [255]);
        assert_eq!(sent(range(0, 255), 256), [0, 255]);
        assert_eq!(
            sent(range(u64::MAX - 300, u64::MAX), 256),
            [u64::MAX - 300, u64::MAX - 256, u64::MAX]
        );
    }
}
