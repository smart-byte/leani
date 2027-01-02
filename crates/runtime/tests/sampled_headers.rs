//! A backfill that samples headers every so many blocks reads the sampled
//! blocks alone where the node's chain state holds every block's hash, and
//! still covers every block.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use futures::TryStreamExt as _;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId,
    FilterScope, ProcessorCursor, Sampling,
};
use leani_processor_api::{
    ChainAccount, ChainState, DomainChanges, EncodedDelta, Processor, ProcessorDescriptor,
    ProcessorError, ReducerTransaction,
};
use leani_runtime::{BackfillJob, HistoricalRuntime, HistoricalRuntimeConfig, RuntimeError};
use leani_source_api::{
    BlockFrameStream, DataRequest, HistorySource, SourceBudget, SourceChunk, SourceDescriptor,
    SourceError, SourcePlan, VerificationPolicy,
};
use leani_store_sqlite::{SqliteStore, StoreConfig};
use leani_testkit::{BlockLocalCounter, GeneratedHistorySource, SyntheticCorpusKind};
use tokio_util::sync::CancellationToken;

const BLOCKS: u64 = 1_024;
const EVERY: u64 = 256;
const BUDGET: SourceBudget = SourceBudget {
    max_input_bytes: 1 << 30,
    max_frame_bytes: 16 << 20,
    max_frames: BLOCKS,
    max_buffered_frames: 64,
    max_in_flight_requests: 8,
    temporary_disk_bytes: 0,
    max_resident_bytes: 1 << 30,
};

/// A generated source that records the range of each chunk opened.
struct Recording {
    inner: GeneratedHistorySource,
    opened: Arc<Mutex<Vec<BlockRange>>>,
}

#[async_trait]
impl HistorySource for Recording {
    fn descriptor(&self) -> &SourceDescriptor {
        self.inner.descriptor()
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        self.inner.plan(request).await
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        self.opened.lock().expect("opened").push(chunk.range);
        self.inner.open(chunk, budget, cancellation).await
    }
}

/// A chain state that holds the hashes of the blocks from `first` alone.
#[derive(Debug)]
struct Hashes {
    first: u64,
    hashes: Vec<BlockHash>,
}

#[async_trait]
impl ChainState for Hashes {
    async fn account(&self, _: Address, _: BlockNumber) -> Result<ChainAccount, ProcessorError> {
        Err(ProcessorError::State("no accounts".to_owned()))
    }

    async fn storage(
        &self,
        _: Address,
        _: [u8; 32],
        _: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        Err(ProcessorError::State("no storage".to_owned()))
    }

    async fn code(&self, _: Address, _: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        Err(ProcessorError::State("no code".to_owned()))
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        Ok(number
            .0
            .checked_sub(self.first)
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|offset| self.hashes.get(offset).copied()))
    }
}

/// A block-local processor that takes headers alone, every [`EVERY`]
/// blocks, and counts the blocks the runtime maps.
struct HeaderSampler {
    descriptor: ProcessorDescriptor,
    maps: AtomicU64,
}

impl HeaderSampler {
    fn new() -> Arc<Self> {
        let mut descriptor = BlockLocalCounter::default().descriptor().clone();
        let requirement = &mut descriptor.requirements[0];
        requirement.capabilities = CapabilitySet::of(Capability::Header);
        requirement.allow_filtered = true;
        requirement.filter = FilterScope {
            sampling: Some(Sampling::Blocks(EVERY)),
            ..FilterScope::default()
        };
        requirement.sparse = true;
        Arc::new(Self {
            descriptor,
            maps: AtomicU64::new(0),
        })
    }
}

#[async_trait]
impl Processor for HeaderSampler {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        self.maps.fetch_add(1, Ordering::Relaxed);
        Ok(EncodedDelta::new(
            &self.descriptor,
            block.chain_id,
            block.block,
            Vec::new(),
        ))
    }

    async fn reduce(
        &self,
        _: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        if cursor.block_number != delta.block.number || cursor.block_hash != delta.block.hash {
            return Err(ProcessorError::CursorMismatch);
        }
        Ok(DomainChanges::default())
    }
}

struct Backfill {
    processor: Arc<HeaderSampler>,
    store: SqliteStore,
    range: BlockRange,
    /// Every block's hash, as the source sends them.
    hashes: Vec<BlockHash>,
    opened: Vec<BlockRange>,
    outcome: Result<(), RuntimeError>,
    _directory: tempfile::TempDir,
}

/// Backfill the generated blocks, 1 to [`BLOCKS`], for a [`HeaderSampler`]
/// under `policy`, on a store whose chain state holds what `held` makes of
/// their hashes.
async fn backfill(policy: VerificationPolicy, held: impl FnOnce(&mut Vec<BlockHash>)) -> Backfill {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = HeaderSampler::new();
    let job = BackfillJob::for_processor(
        "sampled",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        policy,
    )
    .expect("job");
    let mut hashes = Vec::new();
    for chunk in inner.plan(&job.request).await.expect("plan").chunks {
        let frames = inner
            .open(&chunk, BUDGET, CancellationToken::new())
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("frames");
        hashes.extend(frames.iter().map(|frame| frame.block.hash));
    }
    let mut chain = hashes.clone();
    held(&mut chain);
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(
        StoreConfig::new(directory.path().join("store.sqlite")).with_chain_state(Arc::new(
            Hashes {
                first: manifest.range.start().0,
                hashes: chain,
            },
        )),
    )
    .await
    .expect("store");
    let opened = Arc::new(Mutex::new(Vec::new()));
    let outcome = HistoricalRuntime::new(
        store.clone(),
        Arc::new(Recording {
            inner,
            opened: opened.clone(),
        }),
        processor.clone(),
        HistoricalRuntimeConfig::default(),
    )
    .expect("runtime")
    .run(job, BUDGET, CancellationToken::new())
    .await
    .map(|_| ());
    let opened = opened.lock().expect("opened").clone();
    Backfill {
        processor,
        store,
        range: manifest.range,
        hashes,
        opened,
        outcome,
        _directory: directory,
    }
}

#[tokio::test]
async fn a_sampled_header_backfill_reads_the_sampled_blocks_alone() {
    let run = backfill(VerificationPolicy::TrustedDataset, |_| {}).await;
    run.outcome.expect("backfill");

    let single = |number| BlockRange::single(BlockNumber(number));
    let mut opened = run.opened;
    opened.sort_unstable_by_key(|range| range.start());
    assert_eq!(
        opened,
        [1, 255, 511, 767, 1_023, 1_024].map(single),
        "the range's ends and the last block of each period"
    );
    assert_eq!(run.processor.maps.load(Ordering::Relaxed), 6);
    assert_eq!(
        run.store
            .coverage(&run.processor.descriptor, run.range)
            .await
            .expect("coverage"),
        vec![run.range]
    );
    for (number, hash) in (run.range.start().0..).zip(run.hashes) {
        assert_eq!(
            run.store
                .coverage_hash(&run.processor.descriptor, BlockNumber(number))
                .await
                .expect("hash"),
            [1, 255, 511, 767, 1_023, 1_024]
                .contains(&number)
                .then_some(hash),
            "hash of block {number}"
        );
    }
}

#[tokio::test]
async fn a_chain_state_that_holds_another_hash_of_a_sampled_block_fails_the_backfill() {
    // The hash of block 511, the last of the second period.
    let run = backfill(VerificationPolicy::TrustedDataset, |chain| {
        chain[510] = BlockHash::new([0xee; 32]);
    })
    .await;
    let error = run.outcome.expect_err("another chain").to_string();
    assert!(error.contains("block 511"), "{error}");
}

#[tokio::test]
async fn a_range_past_the_chain_state_reads_every_block() {
    let run = backfill(VerificationPolicy::TrustedDataset, |chain| {
        chain.truncate(600);
    })
    .await;
    run.outcome.expect("backfill");
    assert_eq!(run.processor.maps.load(Ordering::Relaxed), BLOCKS);
    assert!(
        run.opened.iter().all(|range| range.len() > 1),
        "{:?}",
        run.opened
    );
}

#[tokio::test]
async fn a_backfill_that_checks_all_it_reads_takes_no_hash_from_the_chain_state() {
    let run = backfill(VerificationPolicy::CompleteCryptographic, |_| {}).await;
    run.outcome.expect("backfill");
    assert_eq!(run.processor.maps.load(Ordering::Relaxed), BLOCKS);
}
