//! Blocks no eraE mirror holds yet, read on demand from the chain follower's
//! execution peers: the last history source of a node that reads a remote
//! archive and follows the chain. A block the archive holds is proven from
//! the archive's hash of it, and one past it from verified finality.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use leani_finality_beacon_api::VerifiedFinalityAnchor;
use leani_primitives::{
    BlockHash, BlockNumber, BlockRange, BlockRef, Capability, ConsensusAnchor, Finality,
};
use leani_source_api::{
    BlockFrameStream, DataRequest, HistorySource, SourceBudget, SourceChunk, SourceDescriptor,
    SourceError, SourcePlan,
};
use leani_source_p2p::{P2pHistoryAnchor, RethP2pHistorySource, RethP2pSource};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// How far below the newest finalized block peers are asked for a block:
/// its proof takes every header from it up to that block. Two eras, about
/// as far as a published archive's release trails the chain. Also how far
/// below the archive's head they are asked for a block it holds: peers
/// prune older ones, and a mirror holds their eras.
const REACH: u64 = 2 * 8_192;

/// Blocks within [`REACH`] of the archive's head or of the newest finalized
/// block, from the peers of the live session, as the archive's tail takes
/// its blocks.
pub(crate) struct PeerHistory {
    source: Arc<RethP2pSource>,
    archive: leani_archive::ArchiveHandle,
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
        archive: leani_archive::ArchiveHandle,
        anchors: watch::Receiver<Option<VerifiedFinalityAnchor>>,
    ) -> Self {
        let descriptor = source.finalized_history_descriptor(None);
        Self {
            source,
            archive,
            anchors,
            descriptor,
            anchored: Mutex::default(),
        }
    }

    /// The source that proves `range`: anchored at its last block by the
    /// archive's hash of it when the archive holds the range within its
    /// reach, which takes no verified finality, and else at the newest
    /// finalized block, when `range` lies within its reach.
    async fn anchored(&self, range: BlockRange) -> Result<Arc<RethP2pHistorySource>, SourceError> {
        let archive = self.archive.current();
        let (last, head) = (range.end().0, archive.head());
        if last <= head && head - range.start().0 <= REACH {
            // The lookup may read the archive's files over the network.
            let archived = tokio::task::spawn_blocking(move || archive.block_hash(last))
                .await
                .map_err(|error| SourceError::Unavailable(error.to_string()))?
                .map_err(|error| SourceError::Unavailable(error.to_string()))?;
            if let Some(hash) = archived {
                let hash = BlockHash::new(hash.0);
                let anchor = P2pHistoryAnchor {
                    block: BlockRef {
                        number: range.end(),
                        hash,
                        parent_hash: BlockHash::ZERO,
                        timestamp: SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs(),
                    },
                    // The archive holds finalized blocks only, and names no
                    // beacon block for them.
                    consensus: ConsensusAnchor {
                        finality: Finality::Finalized,
                        execution_block_hash: hash,
                        beacon_slot: 0,
                        beacon_block_root: [0; 32],
                    },
                };
                return RethP2pHistorySource::from_live_source(
                    self.source.as_ref().clone(),
                    range,
                    anchor,
                )
                .map(Arc::new)
                .map_err(|error| SourceError::Unavailable(error.to_string()));
            }
        }
        // Retried once finality is verified: until then nothing says the
        // range is out of reach.
        let newest = (*self.anchors.borrow()).ok_or_else(|| {
            SourceError::Unavailable("no finalized block is verified yet".to_owned())
        })?;
        let anchor = Some(super::chain_follower::history_anchor(newest))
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
        // Peers send a body's withdrawals only when asked. A request for logs
        // alone stays without them: peers then skip the blocks whose bloom
        // rules its filter out.
        let mut request = request.clone();
        if leani_rpc::needs_withdrawals(request.required) {
            request.required = request.required.with(Capability::Withdrawals);
        }
        self.anchored(request.range).await?.plan(&request).await
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        self.anchored(chunk.range)
            .await?
            .open(chunk, budget, cancellation)
            .await
    }
}

#[cfg(test)]
mod tests {
    use leani_primitives::{CapabilitySet, ChainId, Finality, LogFieldSet};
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

    /// Peers are asked for a block the archive holds at once, on its hash
    /// there. For one past the archive they are asked for none before
    /// verified finality names a block, which a caller may wait for, none
    /// past the newest finalized block, and none further below it than
    /// [`REACH`], whose proof would take every header in between.
    #[tokio::test]
    async fn peers_answer_the_blocks_the_archive_or_finality_reaches() {
        let sepolia = leani_chain::ChainRegistry::standard()
            .get("sepolia")
            .expect("sepolia is built in");
        let source =
            Arc::new(RethP2pSource::new(sepolia, RethP2pConfig::default()).expect("source"));
        let (finality, anchors) = tokio::sync::watch::channel(None);
        let directory = tempfile::tempdir().expect("directory");
        let archive = leani_archive::ArchiveHandle::from(Arc::new(
            leani_archive::Archive::open(&crate::process::archive::tests::corpus(
                directory.path(),
                0,
            ))
            .expect("archive"),
        ));
        let head = archive.current().head();
        let peers = PeerHistory::new(source, archive, anchors);
        let missing = |planned: Result<SourcePlan, SourceError>| {
            matches!(planned, Err(SourceError::MissingRange(_)))
        };

        let archived = peers
            .plan(&request(head - 1, head))
            .await
            .expect("blocks the archive holds, before finality");
        assert_eq!(
            archived.chunks.last().map(|chunk| chunk.range.end()),
            Some(BlockNumber(head))
        );
        assert!(
            matches!(
                peers.plan(&request(head, head + 1)).await,
                Err(SourceError::Unavailable(_))
            ),
            "past the archive, before finality"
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
            !planned.request.required.contains(Capability::Withdrawals),
            "receipts alone come without a body's withdrawals"
        );
        let mut body_request = request(49_000, 49_010);
        body_request.required = CapabilitySet::of(Capability::Transactions);
        let planned_body = peers.plan(&body_request).await.expect("body within reach");
        assert!(
            planned_body
                .request
                .required
                .contains(Capability::Withdrawals),
            "a body comes with its withdrawals"
        );
        let mut log_request = request(49_000, 49_010);
        log_request.required = CapabilitySet::of(Capability::Logs);
        let planned_logs = peers.plan(&log_request).await.expect("logs within reach");
        assert!(
            !planned_logs
                .request
                .required
                .contains(Capability::Withdrawals),
            "logs alone come without them, so blooms can rule blocks out"
        );
    }
}
