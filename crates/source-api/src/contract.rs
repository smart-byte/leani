//! Versioned source requests, plans, budgets, events, and traits.

use std::{pin::Pin, time::Duration};

use async_trait::async_trait;
use futures::Stream;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, BlockRef, CapabilitySet, ChainId,
    FilterScope, Finality, LogFieldSet, SourceCursor, SourceId, SourceKind, TransactionHash,
    TrustModel,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

pub type BlockFrameStream =
    Pin<Box<dyn Stream<Item = Result<BlockFrame, SourceError>> + Send + 'static>>;
pub type ChainEventStream =
    Pin<Box<dyn Stream<Item = Result<ChainEvent, SourceError>> + Send + 'static>>;
pub type FinalityEventStream =
    Pin<Box<dyn Stream<Item = Result<FinalityEvent, SourceError>> + Send + 'static>>;

/// Coarse projection pushed down before source reads.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct FieldProjection {
    pub header_fields: Vec<String>,
    pub transaction_fields: Vec<String>,
    pub receipt_fields: Vec<String>,
    pub log_fields: Vec<String>,
}

/// Normalized predicates that a source may push down.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct FilterSet {
    pub scope: FilterScope,
    pub senders: Vec<Address>,
    pub recipients: Vec<Address>,
}

impl FilterSet {
    /// The one scope these predicates select, and filtered material claims.
    /// [`Self::senders`] and [`Self::recipients`] fill only the scope's
    /// wildcard lists: the scope's own lists take precedence.
    #[must_use]
    pub fn effective_scope(&self) -> FilterScope {
        let mut scope = self.scope.clone();
        if scope.senders.is_empty() {
            scope.senders.clone_from(&self.senders);
        }
        if scope.recipients.is_empty() {
            scope.recipients.clone_from(&self.recipients);
        }
        scope
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum VerificationPolicy {
    /// Reject any material that cannot be independently committed-root checked.
    CompleteCryptographic,
    /// Allow dataset-declared predicate completeness with recorded provenance.
    TrustedDataset,
    /// Development-only mode; still rejects an explicit failed check.
    BestEffort,
}

/// Source request compiled from one or more processor descriptors.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DataRequest {
    pub chain_id: ChainId,
    pub range: BlockRange,
    pub required: CapabilitySet,
    pub log_fields: LogFieldSet,
    pub allow_filtered: bool,
    pub projection: FieldProjection,
    pub filters: FilterSet,
    pub minimum_finality: Finality,
    pub verification_policy: VerificationPolicy,
    /// Whether the source may leave out blocks that carry no material in the
    /// request's scope. It still sends the range's first and last block, and
    /// each frame lists the blocks left out before it in
    /// [`leani_primitives::BlockFrame::skipped`], or counts them in
    /// [`leani_primitives::BlockFrame::unlisted`]. Defaulted for jobs stored
    /// before this field existed.
    #[serde(default)]
    pub sparse: bool,
}

impl DataRequest {
    /// The predicate a source applies to this request's material, or `None`
    /// when the request takes complete material: it does not allow filtered
    /// material, or its predicates select everything.
    #[must_use]
    pub fn filter_scope(&self) -> Option<FilterScope> {
        self.allow_filtered
            .then(|| self.filters.effective_scope())
            .filter(|scope| scope != &FilterScope::default())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum FinalityModel {
    None,
    /// The source delivers sync-committee-attested blocks. The serde name is
    /// the archive manifests' storage name.
    #[serde(rename = "Included")]
    Attested,
    Finalized,
}

impl FinalityModel {
    #[must_use]
    pub const fn supports(self, required: Finality) -> bool {
        match self {
            Self::None => false,
            Self::Attested => required.rank() <= Finality::Attested.rank(),
            // Settlement is a rollup's finality event, never a block's
            // delivered level.
            Self::Finalized => !matches!(required, Finality::Settled),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Partitioning {
    None,
    FixedBlockSpan(u64),
    DatasetObjects,
    SourceDefined(String),
}

/// Stable source description used for planning without opening it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SourceDescriptor {
    pub id: SourceId,
    pub kind: SourceKind,
    pub chain_id: ChainId,
    pub range: Option<BlockRange>,
    /// Material the source can return, including filtered material.
    pub capabilities: CapabilitySet,
    /// Material the source can prove complete without trusting a predicate
    /// projection.
    pub complete_capabilities: CapabilitySet,
    pub trust: TrustModel,
    pub finality: FinalityModel,
    pub partitioning: Partitioning,
    pub expected_lag: Duration,
    pub schema_version: String,
    pub priority: u16,
}

/// One independently retryable, non-overlapping requested range.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SourceChunk {
    pub source_id: SourceId,
    pub range: BlockRange,
    pub partition: Vec<u8>,
    pub schema_version: String,
    pub expected_parent: Option<BlockHash>,
    pub estimated_bytes: Option<u64>,
}

/// Logical reader selected by a source adapter for one physical operation.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PhysicalReader {
    Block,
    Transaction,
    Receipt,
    Log,
}

/// Inspectable physical work selected for a source request.
///
/// This is diagnostic rather than executable state: immutable executable
/// projection identity remains in each [`SourceChunk::partition`].
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PhysicalPlanOperation {
    pub reader: PhysicalReader,
    pub table: String,
    pub columns: Vec<String>,
    pub predicates: Vec<String>,
    pub estimated_bytes: Option<u64>,
    pub trust: TrustModel,
    pub completeness: String,
    pub derived: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SourcePlan {
    pub source_id: SourceId,
    pub request: DataRequest,
    pub chunks: Vec<SourceChunk>,
    pub estimated_bytes: Option<u64>,
    pub estimated_lag: Duration,
    pub supplied: CapabilitySet,
    pub complete: CapabilitySet,
    pub trust: TrustModel,
    pub schema_version: String,
    /// Selected tables, columns, predicates, and trust semantics.
    #[serde(default)]
    pub physical_plan: Vec<PhysicalPlanOperation>,
}

/// Cumulative physical-acquisition measurements exposed by a history source.
///
/// Sources populate only fields they can measure honestly. For example, an
/// HTTP range reader can report exact returned bytes, while a columnar object
/// reader may know source-object and projected compressed bytes without
/// observing transport-level framing or cache behavior.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct SourceAcquisitionMetrics {
    pub opened_chunks: u64,
    /// Logical chunk ranges handed to this source, in open order. These are
    /// source-attribution boundaries, not a claim that every frame completed.
    pub opened_ranges: Vec<BlockRange>,
    pub acquired_frames: u64,
    pub normalized_bytes: u64,
    /// Logical byte ranges requested by a columnar/object reader. One logical
    /// range may be coalesced, split, cached, or retried below the adapter.
    pub logical_range_requests: Option<u64>,
    /// Transport operations observed directly by the source adapter.
    pub physical_reads: Option<u64>,
    pub fetched_bytes: Option<u64>,
    pub source_objects: Option<u64>,
    pub source_object_bytes: Option<u64>,
    pub projected_compressed_bytes: Option<u64>,
    pub rows_scanned: Option<u64>,
    pub rows_selected: Option<u64>,
    /// Sum of source-operation elapsed times. Concurrent operations can make
    /// this larger than benchmark wall time.
    pub operation_elapsed_ms: u64,
}

impl SourcePlan {
    /// Validate immutable plan invariants before opening any chunk.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::InvalidPlan`] for wrong-source, overlapping,
    /// unsorted, out-of-range, or schema-inconsistent chunks.
    pub fn validate(&self) -> Result<(), SourceError> {
        if self.chunks.is_empty() {
            return Err(SourceError::InvalidPlan(
                "plan contains no chunks".to_owned(),
            ));
        }
        let mut next = self.request.range.start().0;
        for chunk in &self.chunks {
            if chunk.source_id != self.source_id {
                return Err(SourceError::InvalidPlan(
                    "chunk belongs to a different source".to_owned(),
                ));
            }
            if chunk.schema_version != self.schema_version {
                return Err(SourceError::SchemaDrift {
                    expected: self.schema_version.clone(),
                    actual: chunk.schema_version.clone(),
                });
            }
            if chunk.range.start().0 != next || chunk.range.end().0 > self.request.range.end().0 {
                return Err(SourceError::InvalidPlan(
                    "chunks are not an exact ordered cover".to_owned(),
                ));
            }
            next = chunk.range.end().0.saturating_add(1);
        }
        if next != self.request.range.end().0.saturating_add(1) {
            return Err(SourceError::InvalidPlan(
                "chunks do not cover the complete request".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Hard per-open resource limits enforced by source adapters.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SourceBudget {
    /// Bytes one open may acquire over its life: object and byte-range reads,
    /// downloaded responses, decoded records, and the normalized frames it
    /// builds.
    pub max_input_bytes: u64,
    pub max_frame_bytes: u64,
    pub max_frames: u64,
    pub max_buffered_frames: usize,
    pub max_in_flight_requests: usize,
    pub temporary_disk_bytes: u64,
    /// Bytes of raw input one open may hold in memory at once before it
    /// decodes them: the selected columns of a Parquet row group, a batch of
    /// byte ranges fetched from an era file, one line of a JSON-lines object,
    /// one stored record, or one window of peer responses.
    pub max_resident_bytes: u64,
}

/// Where a Leani node, or its source probes, raise the limit a budget error
/// names.
fn budget_hint(resource: &str) -> &'static str {
    match resource {
        "resident_bytes" => {
            "; raise the resident budget: a Leani node sets it from budgets.memory_bytes, \
             and leani source probe from --max-input-bytes"
        }
        _ => "",
    }
}

impl SourceBudget {
    /// Validate that no disabled or unbounded zero limit can enter a source.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::InvalidBudget`] when any hard limit is zero.
    pub const fn validate(self) -> Result<Self, SourceError> {
        if self.max_input_bytes == 0
            || self.max_frame_bytes == 0
            || self.max_frames == 0
            || self.max_buffered_frames == 0
            || self.max_in_flight_requests == 0
            || self.max_resident_bytes == 0
        {
            Err(SourceError::InvalidBudget)
        } else {
            Ok(self)
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum LiveStart {
    Head,
    Block(BlockRef),
    /// Start from a consensus-verified anchor while first replaying a bounded
    /// inclusive overlap ending at that anchor.
    ///
    /// The overlap lets the runtime compare live execution material with
    /// independently sourced historical processor coverage before declaring
    /// the hot/cold join complete.
    AnchoredOverlap {
        anchor: BlockRef,
        overlap_blocks: u64,
    },
    /// Resume from a previously verified and durably retained canonical
    /// suffix without downloading that suffix again. The final element is the
    /// current local tip; preceding elements provide bounded reorg context.
    RetainedCanonical {
        canonical: Vec<BlockRef>,
    },
    Cursor(SourceCursor),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ChainEvent {
    Block(Box<BlockFrame>),
    Reorg {
        reverted: Vec<BlockRef>,
        applied: Vec<BlockFrame>,
    },
    /// Every delivered block through `through` is on the chain of a verified
    /// sync-committee-attested head. Nothing is reverted or applied; the
    /// blocks' level rises from unattested to attested.
    Attested {
        through: BlockRef,
    },
    Disconnected {
        reason: String,
    },
    Reset {
        last_valid: Option<BlockRef>,
        reason: String,
    },
}

/// Explicit weak-subjectivity root and execution anchor.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConsensusCheckpoint {
    pub beacon_slot: u64,
    pub beacon_block_root: [u8; 32],
    pub execution_block_hash: BlockHash,
    pub obtained_at_unix_seconds: u64,
    pub source: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum FinalityEvent {
    Optimistic {
        block_hash: BlockHash,
        beacon_slot: u64,
    },
    /// A verified finalized execution block. Its number and hash come from
    /// the execution payload proof of the finalized beacon header.
    Finalized {
        block_number: BlockNumber,
        block_hash: BlockHash,
        beacon_slot: u64,
        beacon_block_root: [u8; 32],
    },
    /// A rollup's settlement contracts accepted a claim covering this
    /// block, which the node holds: it and its ancestors are settled. Only
    /// rollup finality sources send it.
    Settled {
        block_number: BlockNumber,
        block_hash: BlockHash,
    },
    Reset(ConsensusCheckpoint),
    Disagreement {
        first: BlockHash,
        second: BlockHash,
        beacon_slot: u64,
    },
}

/// An execution block the Ethereum sync committee attested: the execution
/// block a beacon header that at least two thirds of the committee signed in
/// a light-client optimistic update proves by its execution branch. Before
/// Gloas that is the header's own payload; from Gloas, the payload its block
/// builds on.
///
/// It is not final. A later attested head may be on another branch.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AttestedHead {
    pub beacon_slot: u64,
    pub beacon_block_root: [u8; 32],
    pub block_number: BlockNumber,
    pub block_hash: BlockHash,
    /// Sync-committee members whose signature the head carries, out of 512;
    /// 0 for a head no sync committee signs, such as a rollup sequencer's.
    pub sync_participants: u64,
}

/// Publishes the newest verified [`AttestedHead`] to the execution live lane,
/// which includes no block above it.
///
/// Hand it only to a finality source that verifies optimistic updates against
/// the sync committee; give the live lane an [`AttestedHeadReceiver`], which
/// cannot publish. The head moves forward by beacon slot only, and the
/// channel keeps just the newest one, so a slow reader never sees a backlog.
#[derive(Clone, Debug)]
pub struct AttestedHeadPublisher(tokio::sync::watch::Sender<Option<AttestedHead>>);

impl Default for AttestedHeadPublisher {
    fn default() -> Self {
        Self(tokio::sync::watch::Sender::new(None))
    }
}

impl AttestedHeadPublisher {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Publish a verified head if its beacon slot is newer than the latest,
    /// or it is the latest head with more signatures. Returns whether it was
    /// published.
    pub fn publish(&self, head: AttestedHead) -> bool {
        self.0.send_if_modified(|latest| {
            let replaces = latest.is_none_or(|latest| {
                latest.beacon_slot < head.beacon_slot
                    || (latest.beacon_slot == head.beacon_slot
                        && latest.beacon_block_root == head.beacon_block_root
                        && latest.block_hash == head.block_hash
                        && latest.sync_participants < head.sync_participants)
            });
            if replaces {
                *latest = Some(head);
            }
            replaces
        })
    }

    /// The newest published head, if any.
    #[must_use]
    pub fn latest(&self) -> Option<AttestedHead> {
        *self.0.borrow()
    }

    /// A receiver that follows the newest published head.
    #[must_use]
    pub fn subscribe(&self) -> AttestedHeadReceiver {
        AttestedHeadReceiver(self.0.subscribe())
    }
}

/// Follows the newest verified [`AttestedHead`] an
/// [`AttestedHeadPublisher`] publishes. It cannot publish one.
#[derive(Clone, Debug)]
pub struct AttestedHeadReceiver(tokio::sync::watch::Receiver<Option<AttestedHead>>);

impl AttestedHeadReceiver {
    /// The newest published head, marked as seen.
    pub fn latest(&mut self) -> Option<AttestedHead> {
        *self.0.borrow_and_update()
    }

    /// The newest published head, without marking it as seen.
    #[must_use]
    pub fn peek(&self) -> Option<AttestedHead> {
        *self.0.borrow()
    }

    /// Wait until a head newer than the one last seen is published. Returns
    /// `false` once no publisher is left.
    pub async fn changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }
}

/// What the operator's confirmation endpoints confirm now: each fresh
/// endpoint's newest Fast Confirmation, as the attested head it names, and
/// how many endpoints must agree. A vote's block counts only once the live
/// lane holds it canonical and attested.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConfirmationVotes {
    pub minimum_agreement: usize,
    pub votes: Vec<AttestedHead>,
}

/// Optional non-range lookup families implemented by a historical source.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct HistoryLookupCapabilities {
    pub block_hash: bool,
    pub transaction_hash: bool,
}

/// Transaction-hash lookup result with its canonical containing frame.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LocatedTransaction {
    pub frame: BlockFrame,
    pub transaction_index: u32,
}

#[async_trait]
pub trait HistorySource: Send + Sync {
    fn descriptor(&self) -> &SourceDescriptor;

    /// Cumulative physical acquisition measurements, when the adapter exposes
    /// them. Benchmark callers must snapshot immediately before and after a
    /// run and report the delta so reused source instances remain valid.
    fn acquisition_metrics(&self) -> Option<SourceAcquisitionMetrics> {
        None
    }

    /// Optional locator-backed lookup families. Range planning remains the
    /// mandatory common contract for every history source.
    fn lookup_capabilities(&self) -> HistoryLookupCapabilities {
        HistoryLookupCapabilities::default()
    }

    /// Resolve one canonical block hash when this source has a compatible
    /// locator. `None` means the hash is not covered by this source.
    async fn block_by_hash(
        &self,
        _chain_id: ChainId,
        _hash: BlockHash,
        _required: CapabilitySet,
    ) -> Result<Option<BlockFrame>, SourceError> {
        Ok(None)
    }

    /// The uncle headers of block `number` as the RLP list its header's
    /// ommers hash commits to, read within `budget`, when this source reads
    /// bodies that hold them. `None` means it does not hold the block's body.
    /// The caller checks the list against the header it trusts.
    async fn ommers(
        &self,
        _chain_id: ChainId,
        _number: BlockNumber,
        _budget: SourceBudget,
    ) -> Result<Option<Vec<u8>>, SourceError> {
        Ok(None)
    }

    /// The logs `request` takes, for a query, which needs no hash of the
    /// blocks without one: in order a frame of each block of its range that
    /// holds a log, of the range's first and last block, and of any other
    /// whose hash the source has those it leaves out follow. Where the range
    /// holds more than `most` logs, the first `most` by block and log index
    /// and one more: the answer ends with that one's block. `None` from a
    /// source that would read every block, which [`Self::open`] then does.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::open`] does, whose `budget` holds for the whole
    /// answer.
    async fn matching_logs(
        &self,
        _request: &DataRequest,
        _most: usize,
        _budget: SourceBudget,
        _cancellation: CancellationToken,
    ) -> Result<Option<Vec<BlockFrame>>, SourceError> {
        Ok(None)
    }

    /// Resolve one canonical transaction hash when this source has a
    /// compatible locator. `None` means the hash is not covered by this source.
    async fn transaction_by_hash(
        &self,
        _chain_id: ChainId,
        _hash: TransactionHash,
        _required: CapabilitySet,
    ) -> Result<Option<LocatedTransaction>, SourceError> {
        Ok(None)
    }

    /// Smallest block span that is normally efficient for this source.
    ///
    /// The coordinator treats this as a planning hint, not a correctness
    /// requirement. Any expansion remains bounded by the caller's source
    /// budget and configured overfetch ratio.
    fn minimum_efficient_blocks(&self) -> Option<u64> {
        match &self.descriptor().partitioning {
            Partitioning::FixedBlockSpan(blocks) if *blocks != 0 => Some(*blocks),
            Partitioning::None
            | Partitioning::FixedBlockSpan(_)
            | Partitioning::DatasetObjects
            | Partitioning::SourceDefined(_) => None,
        }
    }

    /// Whether this source leaves blocks out for a [`DataRequest::sparse`]
    /// request. The runtime asks one that does not for every block, and
    /// refuses a frame that skips some; processors share such reads. A source
    /// that only wraps another answers as that one does.
    fn leaves_blocks_out(&self) -> bool {
        false
    }

    /// Immutable identity of the concrete source instance used for exact
    /// in-flight acquisition sharing.
    ///
    /// Most sources are fully identified by their descriptor. Anchored or
    /// session-bound adapters override this to include immutable state, such
    /// as a consensus anchor, that is not part of the public descriptor.
    fn acquisition_identity(&self) -> Vec<u8> {
        postcard::to_allocvec(self.descriptor())
            .expect("validated source descriptors have a durable identity")
    }

    /// Partition identity with range-local fields removed when the source can
    /// safely share overlapping reads from the same physical partition.
    fn coalescing_partition_identity(&self, chunk: &SourceChunk) -> Vec<u8> {
        chunk.partition.clone()
    }

    /// Derive an executable subrange from one planned source chunk.
    ///
    /// Sources whose encoded partition includes the exact chunk range must
    /// override this method and rebuild that identity.
    ///
    /// # Errors
    ///
    /// Returns an invalid-plan error when the requested slice exceeds the
    /// planned chunk or its source-specific identity cannot be rebuilt.
    fn slice_chunk(
        &self,
        chunk: &SourceChunk,
        range: BlockRange,
    ) -> Result<SourceChunk, SourceError> {
        if range.start() < chunk.range.start() || range.end() > chunk.range.end() {
            return Err(SourceError::InvalidPlan(
                "coalesced subrange exceeds its planned source chunk".to_owned(),
            ));
        }
        let mut sliced = chunk.clone();
        if range.start() != chunk.range.start() {
            sliced.expected_parent = None;
        }
        sliced.range = range;
        sliced.estimated_bytes = None;
        Ok(sliced)
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError>;

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError>;
}

#[async_trait]
pub trait LiveSource: Send + Sync {
    fn descriptor(&self) -> &SourceDescriptor;

    async fn subscribe(
        &self,
        request: DataRequest,
        start: LiveStart,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<ChainEventStream, SourceError>;
}

#[async_trait]
pub trait FinalitySource: Send + Sync {
    fn descriptor(&self) -> &SourceDescriptor;

    async fn subscribe(
        &self,
        checkpoint: ConsensusCheckpoint,
        cancellation: CancellationToken,
    ) -> Result<FinalityEventStream, SourceError>;
}

/// Execution block numbers by hash. A Gloas light-client header proves an
/// execution block by hash alone; the number comes from a header checked
/// against that hash.
#[async_trait]
pub trait ExecutionHeaders: Send + Sync {
    /// # Errors
    ///
    /// Returns an error when no header matching `hash` could be obtained.
    async fn block_number(&self, hash: BlockHash) -> Result<BlockNumber, SourceError>;
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum SourceError {
    #[error("source was cancelled")]
    Cancelled,
    #[error("source does not cover requested range {0:?}")]
    MissingRange(BlockRange),
    #[error("source does not completely cover requested range {range:?}: {detail}")]
    IncompleteRange { range: BlockRange, detail: String },
    #[error(
        "source lacks retained material for ranges {gaps:?}: required 0x{required:04x}, available 0x{available:04x}"
    )]
    MissingMaterial {
        gaps: Vec<BlockRange>,
        required: u16,
        available: u16,
    },
    #[error("source schema changed: expected `{expected}`, received `{actual}`")]
    SchemaDrift { expected: String, actual: String },
    #[error("source frame is corrupt: {0}")]
    CorruptFrame(String),
    #[error(
        "source resource budget exceeded: {resource}, limit {limit}, observed {observed}{}",
        budget_hint(resource)
    )]
    BudgetExceeded {
        resource: &'static str,
        limit: u64,
        observed: u64,
    },
    #[error("source budget contains a zero hard limit")]
    InvalidBudget,
    #[error("invalid source plan: {0}")]
    InvalidPlan(String),
    #[error("source disconnected: {0}")]
    Disconnected(String),
    #[error("source is unavailable: {0}")]
    Unavailable(String),
    #[error("source protocol error: {0}")]
    Protocol(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resident_budget_errors_say_where_to_raise_the_budget() {
        let error = SourceError::BudgetExceeded {
            resource: "resident_bytes",
            limit: 1,
            observed: 2,
        }
        .to_string();
        // Review 3 (5): the hint named only the node's setting, which the
        // source probes do not use.
        for knob in ["budgets.memory_bytes", "--max-input-bytes"] {
            assert!(error.contains(knob), "{error}");
        }
    }

    #[test]
    fn a_scope_keeps_its_own_lists_and_filters_only_when_allowed() {
        let address = |byte| Address::new([byte; 20]);
        let mut filters = FilterSet {
            senders: vec![address(1)],
            recipients: vec![address(2)],
            ..FilterSet::default()
        };
        let merged = filters.effective_scope();
        assert_eq!(merged.senders, [address(1)]);
        assert_eq!(merged.recipients, [address(2)]);
        filters.scope.senders = vec![address(3)];
        assert_eq!(filters.effective_scope().senders, [address(3)]);

        let mut request = DataRequest {
            chain_id: ChainId(1),
            range: BlockRange::single(BlockNumber(1)),
            required: CapabilitySet::NONE,
            log_fields: LogFieldSet::NONE,
            allow_filtered: false,
            projection: FieldProjection::default(),
            filters,
            minimum_finality: Finality::Finalized,
            verification_policy: VerificationPolicy::TrustedDataset,
            sparse: false,
        };
        assert_eq!(
            request.filter_scope(),
            None,
            "complete material was requested"
        );
        request.allow_filtered = true;
        assert_eq!(
            request.filter_scope(),
            Some(request.filters.effective_scope())
        );
        request.filters = FilterSet::default();
        assert_eq!(
            request.filter_scope(),
            None,
            "a wildcard selects everything"
        );
    }

    fn head(beacon_slot: u64, block: u64, marker: u8) -> AttestedHead {
        AttestedHead {
            beacon_slot,
            beacon_block_root: [marker; 32],
            block_number: BlockNumber(block),
            block_hash: BlockHash::new([marker; 32]),
            sync_participants: 400,
        }
    }

    #[tokio::test]
    async fn attested_heads_only_move_forward_by_beacon_slot() {
        let heads = AttestedHeadPublisher::new();
        let mut follower = heads.subscribe();
        assert_eq!(heads.latest(), None);
        assert!(heads.publish(head(100, 1_000, 1)));
        assert!(follower.changed().await);
        assert_eq!(follower.latest(), Some(head(100, 1_000, 1)));
        // An older or equal slot, such as a lagging endpoint's, never replaces
        // the newest head, and wakes no reader.
        assert!(!heads.publish(head(99, 999, 2)));
        assert!(!heads.publish(head(100, 1_000, 3)));
        assert_eq!(heads.latest(), Some(head(100, 1_000, 1)));
        let better = AttestedHead {
            sync_participants: 512,
            ..head(100, 1_000, 1)
        };
        assert!(heads.publish(better));
        assert!(!heads.publish(head(100, 1_000, 1)));
        assert_eq!(follower.latest(), Some(better));
        // A newer slot on another branch, even at a lower block, replaces it.
        assert!(heads.publish(head(101, 999, 4)));
        assert_eq!(follower.peek(), Some(head(101, 999, 4)));
        assert!(follower.changed().await, "the newer head woke no reader");
        assert_eq!(follower.latest(), Some(head(101, 999, 4)));
        // A receiver outlives no publisher: the live lane then waits for none.
        drop(heads);
        assert!(!follower.changed().await);
    }
}
