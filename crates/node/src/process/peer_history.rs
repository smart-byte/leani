//! Blocks no eraE mirror holds yet, read on demand from the chain follower's
//! execution peers: the last history source of a node that reads a remote
//! archive and follows the chain.

use std::sync::{Arc, Mutex, PoisonError};

use leani_finality_beacon_api::VerifiedFinalityAnchor;
use leani_primitives::{BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet};
use leani_source_api::{
    BlockFrameStream, DataRequest, HistorySource, SourceBudget, SourceChunk, SourceDescriptor,
    SourceError, SourcePlan,
};
use leani_source_p2p::{RethP2pHistorySource, RethP2pSource};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// How far below the newest finalized block peers are asked for a block:
/// its proof takes every header from it up to that block. Two eras, about
/// as far as a published archive's release trails the chain.
const REACH: u64 = 2 * 8_192;

/// Blocks within [`REACH`] of the newest finalized block, from the peers of
/// the live session, as the archive's tail takes its blocks.
pub(crate) struct PeerHistory {
    source: Arc<RethP2pSource>,
    anchors: watch::Receiver<Option<VerifiedFinalityAnchor>>,
    descriptor: SourceDescriptor,
    /// The source anchored at the newest finalized block, with its hash,
    /// kept while that block stays the newest: the headers it proved serve
    /// the requests after.
    anchored: Mutex<Option<(BlockHash, Arc<RethP2pHistorySource>)>>,
}

impl PeerHistory {
    pub(crate) fn new(
        source: Arc<RethP2pSource>,
        anchors: watch::Receiver<Option<VerifiedFinalityAnchor>>,
    ) -> Self {
        let descriptor = source.finalized_history_descriptor(None);
        Self {
            source,
            anchors,
            descriptor,
            anchored: Mutex::default(),
        }
    }

    /// The source anchored at the newest finalized block, when `range`
    /// lies within its reach.
    fn anchored(&self, range: BlockRange) -> Result<Arc<RethP2pHistorySource>, SourceError> {
        let anchor = (*self.anchors.borrow())
            .map(super::chain_follower::history_anchor)
            .filter(|anchor| {
                let newest = anchor.block.number.0;
                range.end().0 <= newest && newest - range.start().0 <= REACH
            })
            .ok_or(SourceError::MissingRange(range))?;
        let mut anchored = self.anchored.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((hash, history)) = anchored.as_ref()
            && *hash == anchor.block.hash
        {
            return Ok(history.clone());
        }
        let reach = BlockRange::new(
            BlockNumber(anchor.block.number.0.saturating_sub(REACH)),
            anchor.block.number,
        )
        .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
        let hash = anchor.block.hash;
        let history = Arc::new(
            RethP2pHistorySource::from_live_source(self.source.as_ref().clone(), reach, anchor)
                .map_err(|error| SourceError::Unavailable(error.to_string()))?,
        );
        *anchored = Some((hash, history.clone()));
        Ok(history)
    }
}

#[async_trait::async_trait]
impl HistorySource for PeerHistory {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        // Peers send a body's withdrawals only when asked, and a block answered
        // with more than its header needs them.
        let mut request = request.clone();
        if request.required != CapabilitySet::of(Capability::Header) {
            request.required = request.required.with(Capability::Withdrawals);
        }
        self.anchored(request.range)?.plan(&request).await
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        self.anchored(chunk.range)?
            .open(chunk, budget, cancellation)
            .await
    }
}

#[cfg(test)]
mod tests {
    use leani_primitives::{ChainId, Finality, LogFieldSet};
    use leani_source_api::{FieldProjection, FilterSet, VerificationPolicy};
    use leani_source_p2p::RethP2pConfig;

    use super::*;

    fn request(first: u64, last: u64) -> DataRequest {
        DataRequest {
            chain_id: ChainId(11_155_111),
            range: BlockRange::new(BlockNumber(first), BlockNumber(last)).expect("range"),
            required: CapabilitySet::of(Capability::Header).with(Capability::Receipts),
            allow_filtered: false,
            projection: FieldProjection::default(),
            log_fields: LogFieldSet::ALL,
            filters: FilterSet::default(),
            minimum_finality: Finality::Finalized,
            verification_policy: VerificationPolicy::CompleteCryptographic,
            sparse: false,
        }
    }

    /// Peers are asked for no block before verified finality names one, none
    /// past the newest finalized block, and none further below it than
    /// [`REACH`], whose proof would take every header in between.
    #[tokio::test]
    async fn peers_answer_the_blocks_within_reach_of_finality() {
        let sepolia = leani_chain::ChainRegistry::standard()
            .get("sepolia")
            .expect("sepolia is built in");
        let source =
            Arc::new(RethP2pSource::new(sepolia, RethP2pConfig::default()).expect("source"));
        let (finality, anchors) = tokio::sync::watch::channel(None);
        let peers = PeerHistory::new(source, anchors);
        let missing = |planned: Result<SourcePlan, SourceError>| {
            matches!(planned, Err(SourceError::MissingRange(_)))
        };

        assert!(
            missing(peers.plan(&request(100, 100)).await),
            "before finality"
        );
        finality
            .send(Some(VerifiedFinalityAnchor {
                beacon_slot: 1,
                beacon_block_root: [1; 32],
                execution_block_number: 50_000,
                execution_block_hash: BlockHash::new([5; 32]),
            }))
            .expect("anchor");
        assert!(
            missing(peers.plan(&request(49_990, 50_001)).await),
            "past finality"
        );
        assert!(
            missing(peers.plan(&request(50_000 - REACH - 1, 49_000)).await),
            "out of reach"
        );
        let planned = peers
            .plan(&request(49_000, 49_010))
            .await
            .expect("within reach");
        assert_eq!(
            planned.chunks.first().map(|chunk| chunk.range.start()),
            Some(BlockNumber(49_000))
        );
        assert!(
            planned.request.required.contains(Capability::Withdrawals),
            "a body comes with its withdrawals"
        );
    }
}
