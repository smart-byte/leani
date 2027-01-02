//! A sparse backfill maps only the blocks its source sends, and still covers
//! every block, with its hash where the source lists it.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::TryStreamExt as _;
use leani_primitives::{BlockFrame, BlockHash, BlockNumber, BlockRange, ChainId, ProcessorCursor};
use leani_processor_api::{
    DomainChanges, EncodedDelta, OutputPolicyMode, OutputWindow, Processor, ProcessorDescriptor,
    ProcessorError, ReducerTransaction,
};
use leani_runtime::{
    BackfillJob, HistoricalMaterialCoordinator, HistoricalMaterialCoordinatorConfig,
    HistoricalRuntime, HistoricalRuntimeConfig, RuntimeError,
};
use leani_source_api::{
    BlockFrameStream, DataRequest, HistorySource, SourceBudget, SourceChunk, SourceDescriptor,
    SourceError, SourcePlan, VerificationPolicy,
};
use leani_store_sqlite::{ProcessorRunState, SqliteStore, StoreConfig};
use leani_testkit::{BlockLocalCounter, GeneratedHistorySource, SyntheticCorpusKind};
use tokio_util::sync::CancellationToken;

const BLOCKS: u64 = 1_024;
/// The source keeps blocks whose number is a multiple of this, and each
/// chunk's ends.
const KEPT_EVERY: u64 = 16;
const BUDGET: SourceBudget = SourceBudget {
    max_input_bytes: 1 << 30,
    max_frame_bytes: 16 << 20,
    max_frames: BLOCKS,
    max_buffered_frames: 64,
    max_in_flight_requests: 8,
    temporary_disk_bytes: 0,
    max_resident_bytes: 1 << 30,
};

/// A generated source that, when a request allows it, leaves out the blocks
/// it does not keep and lists their hashes on the next frame it sends.
struct SparseSource {
    inner: GeneratedHistorySource,
    sent: Arc<AtomicU64>,
    planned: Arc<Mutex<Vec<BlockRange>>>,
    /// Leaves blocks out even for a request that needs every block.
    skips_unasked: bool,
    /// Lists no hash of the blocks it leaves out before frames from this
    /// block on.
    unlisted_from: u64,
}

#[async_trait]
impl HistorySource for SparseSource {
    fn descriptor(&self) -> &SourceDescriptor {
        self.inner.descriptor()
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        self.planned
            .lock()
            .expect("planned ranges")
            .push(request.range);
        let mut plan = self.inner.plan(request).await?;
        for chunk in &mut plan.chunks {
            chunk
                .partition
                .insert(0, u8::from(request.sparse || self.skips_unasked));
        }
        Ok(plan)
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        let mut inner = chunk.clone();
        let sparse = inner.partition.remove(0) == 1;
        let range = chunk.range;
        let sent = self.sent.clone();
        let unlisted_from = self.unlisted_from;
        let mut skipped = Vec::new();
        let frames = self.inner.open(&inner, budget, cancellation).await?;
        Ok(Box::pin(frames.try_filter_map(move |mut frame| {
            let number = frame.block.number;
            let kept = !sparse
                || number.0 % KEPT_EVERY == 0
                || number == range.start()
                || number == range.end();
            let frame = if kept {
                sent.fetch_add(1, Ordering::Relaxed);
                frame.skipped = std::mem::take(&mut skipped);
                if number.0 >= unlisted_from {
                    frame.unlisted = std::mem::take(&mut frame.skipped).len() as u64;
                }
                Some(frame)
            } else {
                skipped.push(frame.block.hash);
                None
            };
            futures::future::ready(Ok(frame))
        })))
    }
}

/// [`BlockLocalCounter`] declaring that blocks without its material change
/// nothing, counting how often the runtime maps a block.
struct SparseCounter {
    inner: BlockLocalCounter,
    descriptor: ProcessorDescriptor,
    maps: AtomicU64,
}

impl SparseCounter {
    fn new() -> Arc<Self> {
        Self::with_descriptor(|_| {})
    }

    fn with_descriptor(edit: impl FnOnce(&mut ProcessorDescriptor)) -> Arc<Self> {
        let inner = BlockLocalCounter::default();
        let mut descriptor = inner.descriptor().clone();
        descriptor.requirements[0].sparse = true;
        edit(&mut descriptor);
        Arc::new(Self {
            inner,
            descriptor,
            maps: AtomicU64::new(0),
        })
    }
}

#[async_trait]
impl Processor for SparseCounter {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        self.maps.fetch_add(1, Ordering::Relaxed);
        self.inner.map(block).await
    }

    fn finality_variant_checksums(
        &self,
        delta: &EncodedDelta,
    ) -> Result<Vec<BlockHash>, ProcessorError> {
        self.inner.finality_variant_checksums(delta)
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        self.inner.reduce(transaction, cursor, delta).await
    }
}

fn runtime(
    store: &SqliteStore,
    source: SparseSource,
    processor: &Arc<SparseCounter>,
) -> HistoricalRuntime {
    HistoricalRuntime::new(
        store.clone(),
        Arc::new(source),
        processor.clone(),
        HistoricalRuntimeConfig::default(),
    )
    .expect("runtime")
}

#[tokio::test]
async fn a_sparse_backfill_maps_only_sent_blocks_and_covers_every_block() {
    // Coverage answers the hash of every block the source sent or listed.
    for unlisted_from in [u64::MAX, BLOCKS / 2] {
        a_sparse_backfill_covers_every_block(unlisted_from).await;
    }
}

async fn a_sparse_backfill_covers_every_block(unlisted_from: u64) {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::new();
    let job = BackfillJob::for_processor(
        "sparse",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    // Every block's hash, as the source sends them to a request that keeps
    // every block.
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
    let sent = Arc::new(AtomicU64::new(0));
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let source = SparseSource {
        inner,
        sent: sent.clone(),
        planned: Arc::default(),
        skips_unasked: false,
        unlisted_from,
    };
    runtime(&store, source, &processor)
        .with_material_coordinator(
            HistoricalMaterialCoordinator::new(HistoricalMaterialCoordinatorConfig::default())
                .expect("coordinator"),
        )
        .run(job, BUDGET, CancellationToken::new())
        .await
        .expect("backfill");

    let sent = sent.load(Ordering::Relaxed);
    assert!(sent < BLOCKS / 8, "{sent} frames sent");
    assert_eq!(processor.maps.load(Ordering::Relaxed), sent);
    assert_eq!(
        store
            .coverage(&processor.descriptor, manifest.range)
            .await
            .expect("coverage"),
        vec![manifest.range]
    );
    for (number, hash) in (manifest.range.start().0..).zip(hashes) {
        let in_chunk = (number - manifest.range.start().0) % 256;
        let sent = number % KEPT_EVERY == 0 || in_chunk == 0 || in_chunk == 255;
        // The first frame without hashes follows the last one before it.
        let known = sent || number <= unlisted_from - KEPT_EVERY;
        assert_eq!(
            store
                .coverage_hash(&processor.descriptor, BlockNumber(number))
                .await
                .expect("hash"),
            known.then_some(hash),
            "hash of block {number}"
        );
    }
}

/// Counts the chunks opened, and how many were by the first frame read.
struct CountingSource {
    inner: SparseSource,
    opened: Arc<AtomicU64>,
    opened_at_first_frame: Arc<AtomicU64>,
}

#[async_trait]
impl HistorySource for CountingSource {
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
        self.opened.fetch_add(1, Ordering::Relaxed);
        let (opened, at_first_frame) = (self.opened.clone(), self.opened_at_first_frame.clone());
        let frames = self.inner.open(chunk, budget, cancellation).await?;
        Ok(Box::pin(frames.inspect_ok(move |_| {
            let _ = at_first_frame.compare_exchange(
                0,
                opened.load(Ordering::Relaxed),
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        })))
    }
}

/// A sparse backfill opens the chunks after the one it reduces, so their
/// source reads them meanwhile: one after another, each chunk of a walk
/// with few frames would wait for its reads alone.
#[tokio::test]
async fn a_sparse_backfill_opens_the_chunks_after_the_one_it_reduces() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::new();
    let job = BackfillJob::for_processor(
        "sparse",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let chunks = inner.plan(&job.request).await.expect("plan").chunks.len() as u64;
    assert!(chunks > 2, "{chunks} chunks");
    let opened_at_first_frame = Arc::new(AtomicU64::new(0));
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let source = CountingSource {
        inner: SparseSource {
            inner,
            sent: Arc::default(),
            planned: Arc::default(),
            skips_unasked: false,
            unlisted_from: u64::MAX,
        },
        opened: Arc::default(),
        opened_at_first_frame: opened_at_first_frame.clone(),
    };
    HistoricalRuntime::new(
        store.clone(),
        Arc::new(source),
        processor.clone(),
        HistoricalRuntimeConfig::default(),
    )
    .expect("runtime")
    .run(job, BUDGET, CancellationToken::new())
    .await
    .expect("backfill");
    assert_eq!(
        opened_at_first_frame.load(Ordering::Relaxed),
        chunks.min(5),
        "chunks opened by the first frame"
    );
    assert_eq!(
        store
            .coverage(&processor.descriptor, manifest.range)
            .await
            .expect("coverage"),
        vec![manifest.range]
    );
}

#[tokio::test]
async fn a_source_that_leaves_out_blocks_a_request_needs_is_corrupt() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::new();
    let job = BackfillJob::for_processor(
        "unasked",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    // A running handoff keeps its blocks exact, so the backfill asks for
    // every block.
    store
        .begin_hot_cold_handoff(
            "overlap",
            &processor.descriptor,
            ChainId(1),
            manifest.range,
            BlockHash::ZERO,
        )
        .await
        .expect("handoff");
    let source = SparseSource {
        inner,
        sent: Arc::default(),
        planned: Arc::default(),
        skips_unasked: true,
        unlisted_from: u64::MAX,
    };
    // Without a material coordinator, whose shared reads check every block
    // number, the frames reach the runtime as the source sends them.
    let error = runtime(&store, source, &processor)
        .run(job, BUDGET, CancellationToken::new())
        .await
        .expect_err("a source that leaves out blocks unasked");

    assert!(
        matches!(error, RuntimeError::Source(SourceError::CorruptFrame(_))),
        "{error}"
    );
}

/// Window output prunes after every block, which a batch that skips blocks
/// cannot do, so a processor with it takes every block.
#[tokio::test]
async fn a_windowed_processor_takes_every_block() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::with_descriptor(|descriptor| {
        descriptor.lifecycle.output.mode = OutputPolicyMode::Window;
        descriptor.lifecycle.output.window = Some(OutputWindow {
            max_blocks: Some(64),
            ..OutputWindow::default()
        });
    });
    let job = BackfillJob::for_processor(
        "windowed",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let sent = Arc::new(AtomicU64::new(0));
    let source = SparseSource {
        inner,
        sent: sent.clone(),
        planned: Arc::default(),
        skips_unasked: false,
        unlisted_from: u64::MAX,
    };
    runtime(&store, source, &processor)
        .run(job, BUDGET, CancellationToken::new())
        .await
        .expect("backfill");

    assert_eq!(sent.load(Ordering::Relaxed), BLOCKS);
    assert_eq!(
        store
            .coverage(&processor.descriptor, manifest.range)
            .await
            .expect("coverage"),
        vec![manifest.range]
    );
}

/// A [`SparseSource`] that sends each chunk's last block as the block after
/// it, the chunk's own last block left out before it.
struct OvershootingSource(SparseSource);

#[async_trait]
impl HistorySource for OvershootingSource {
    fn descriptor(&self) -> &SourceDescriptor {
        self.0.descriptor()
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        self.0.plan(request).await
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        let end = chunk.range.end();
        let frames = self.0.open(chunk, budget, cancellation).await?;
        Ok(Box::pin(frames.map_ok(move |mut frame| {
            if frame.block.number == end {
                frame.skipped.push(frame.block.hash);
                frame.block.parent_hash = frame.block.hash;
                frame.block.hash = BlockHash::new([0xee; 32]);
                frame.block.number = BlockNumber(end.0 + 1);
            }
            frame
        })))
    }
}

/// A block a sparse source sends past its chunk, counting the blocks before
/// it as left out, is refused before it commits: coverage never reaches past
/// the range a job claimed.
#[tokio::test]
async fn a_sparse_block_past_its_chunk_is_never_covered() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::new();
    // One chunk of the source, so no other chunk covers the block after it.
    let range = BlockRange::new(
        manifest.range.start(),
        BlockNumber(manifest.range.start().0 + 255),
    )
    .expect("range");
    let job = BackfillJob::for_processor(
        "overshooting",
        processor.as_ref(),
        ChainId(1),
        range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let source = OvershootingSource(SparseSource {
        inner,
        sent: Arc::default(),
        planned: Arc::default(),
        skips_unasked: false,
        unlisted_from: u64::MAX,
    });
    let error = HistoricalRuntime::new(
        store.clone(),
        Arc::new(source),
        processor.clone(),
        HistoricalRuntimeConfig::default(),
    )
    .expect("runtime")
    .run(job, BUDGET, CancellationToken::new())
    .await
    .expect_err("a block past its chunk");

    assert_eq!(
        store
            .coverage_hash(&processor.descriptor, BlockNumber(range.end().0 + 1))
            .await
            .expect("coverage"),
        None
    );
    assert!(error.to_string().contains("lies past block"), "{error}");
}

/// A [`SparseSource`] that sends nothing of blocks 65 to 256, which the chunk
/// after them counts as left out.
struct ShortChunk(SparseSource);

#[async_trait]
impl HistorySource for ShortChunk {
    fn descriptor(&self) -> &SourceDescriptor {
        self.0.descriptor()
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        self.0.plan(request).await
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        let start = chunk.range.start().0;
        let frames = self.0.open(chunk, budget, cancellation).await?;
        Ok(Box::pin(frames.try_filter_map(move |mut frame| {
            let number = frame.block.number.0;
            if number == start && start == 257 {
                frame.unlisted = 192;
            }
            let sent = number <= 64 || start > 256;
            futures::future::ready(Ok(sent.then_some(frame)))
        })))
    }
}

/// The blocks a chunk ends without stay uncovered, whatever the chunk after
/// it says was left out.
#[tokio::test]
async fn a_sparse_chunk_covers_no_block_of_the_one_before_it() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::new();
    let job = BackfillJob::for_processor(
        "short-chunk",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let source = ShortChunk(SparseSource {
        inner,
        sent: Arc::default(),
        planned: Arc::default(),
        skips_unasked: false,
        unlisted_from: u64::MAX,
    });
    let error = HistoricalRuntime::new(
        store.clone(),
        Arc::new(source),
        processor.clone(),
        HistoricalRuntimeConfig {
            max_attempts: 1,
            ..HistoricalRuntimeConfig::default()
        },
    )
    .expect("runtime")
    .run(job, BUDGET, CancellationToken::new())
    .await
    .expect_err("the first chunk lacks its last blocks");

    assert!(error.to_string().contains("end before block 65"), "{error}");
    let covered = store.coverage(&processor.descriptor, manifest.range).await;
    let covered = covered.expect("coverage");
    assert!(
        covered.iter().all(|range| range.end() <= BlockNumber(64)),
        "{covered:?}"
    );
}

/// A replay reads every block's artifact, so a processor that retains them
/// takes every block.
#[tokio::test]
async fn a_processor_that_retains_artifacts_takes_every_block() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::with_descriptor(|descriptor| {
        descriptor.lifecycle.artifacts.mode = leani_processor_api::ArtifactPolicyMode::Full;
    });
    let job = BackfillJob::for_processor(
        "retaining",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let sent = Arc::new(AtomicU64::new(0));
    let source = SparseSource {
        inner,
        sent: sent.clone(),
        planned: Arc::default(),
        skips_unasked: false,
        unlisted_from: u64::MAX,
    };
    runtime(&store, source, &processor)
        .run(job, BUDGET, CancellationToken::new())
        .await
        .expect("backfill");

    assert_eq!(sent.load(Ordering::Relaxed), BLOCKS);
}

/// A frame the full delivery stream refuses waits without its source frame,
/// and still commits the blocks the source left out before it, so the job
/// replans only the rest of its range, never a gap behind that frame.
#[tokio::test]
async fn a_paused_sparse_frame_keeps_the_blocks_it_skipped() {
    let (inner, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 256)
            .expect("generated history");
    let processor = SparseCounter::with_descriptor(|descriptor| {
        descriptor.lifecycle.delivery.max_bytes = 200;
        descriptor
            .lifecycle
            .delivery
            .pruning
            .retain_finalized_blocks = 0;
    });
    let job = BackfillJob::for_processor(
        "paused",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    store
        .register_processor(&processor.descriptor)
        .await
        .expect("register");
    let planned = Arc::new(Mutex::new(Vec::new()));
    let source = SparseSource {
        inner,
        sent: Arc::default(),
        planned: planned.clone(),
        skips_unasked: false,
        unlisted_from: u64::MAX,
    };
    let runtime = runtime(&store, source, &processor);
    let mut run =
        tokio::spawn(async move { runtime.run(job, BUDGET, CancellationToken::new()).await });
    let mut pauses = 0;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let changed = store.wait_for_delivery_capacity_change();
            let state = store
                .processor_runtime_state(&processor.descriptor)
                .await
                .expect("state")
                .state;
            if state == ProcessorRunState::Paused {
                pauses += 1;
                let finalized = store
                    .finalized_through(&processor.descriptor)
                    .await
                    .expect("finalized")
                    .expect("finalized block");
                store
                    .prune_delivery_changes(&processor.descriptor, finalized)
                    .await
                    .expect("prune");
            }
            tokio::select! {
                result = &mut run => break result,
                () = changed => {}
            }
        }
    })
    .await
    .expect("the job finishes")
    .expect("job task")
    .expect("backfill");

    assert!(pauses > 0, "the stream never filled");
    let planned = planned.lock().expect("planned ranges").clone();
    assert!(
        planned
            .iter()
            .all(|range| range.end() == manifest.range.end()),
        "{planned:?}"
    );
    assert_eq!(
        store
            .coverage(&processor.descriptor, manifest.range)
            .await
            .expect("coverage"),
        vec![manifest.range]
    );
}
