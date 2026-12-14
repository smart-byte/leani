//! A finalized backfill maps each block once.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use leani_primitives::{BlockFrame, BlockHash, ChainId, ProcessorCursor};
use leani_processor_api::{
    DomainChanges, EncodedDelta, Processor, ProcessorDescriptor, ProcessorError, ReducerTransaction,
};
use leani_runtime::{BackfillJob, HistoricalRuntime, HistoricalRuntimeConfig};
use leani_source_api::{SourceBudget, VerificationPolicy};
use leani_store_sqlite::{SqliteStore, StoreConfig};
use leani_testkit::{BlockLocalCounter, GeneratedHistorySource, SyntheticCorpusKind};
use tokio_util::sync::CancellationToken;

/// [`BlockLocalCounter`], counting how often the runtime maps a block.
struct CountingMaps {
    inner: BlockLocalCounter,
    maps: AtomicU64,
}

#[async_trait]
impl Processor for CountingMaps {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        self.inner.descriptor()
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

#[tokio::test]
async fn a_finalized_backfill_maps_each_block_once() {
    const BLOCKS: u64 = 1_024;
    let (source, manifest) =
        GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 1_024)
            .expect("generated history");
    let processor = Arc::new(CountingMaps {
        inner: BlockLocalCounter::default(),
        maps: AtomicU64::new(0),
    });
    let directory = tempfile::tempdir().expect("store directory");
    let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
        .await
        .expect("store");
    let runtime = HistoricalRuntime::new(
        store,
        Arc::new(source),
        processor.clone(),
        HistoricalRuntimeConfig::default(),
    )
    .expect("runtime");
    let job = BackfillJob::for_processor(
        "map-once",
        processor.as_ref(),
        ChainId(1),
        manifest.range,
        VerificationPolicy::CompleteCryptographic,
    )
    .expect("job");
    let budget = SourceBudget {
        max_input_bytes: 1 << 30,
        max_frame_bytes: 16 << 20,
        max_frames: BLOCKS,
        max_buffered_frames: 64,
        max_in_flight_requests: 8,
        temporary_disk_bytes: 0,
        max_resident_bytes: 1 << 30,
    };
    runtime
        .run(job, budget, CancellationToken::new())
        .await
        .expect("backfill");
    assert_eq!(processor.maps.load(Ordering::Relaxed), BLOCKS);
}
