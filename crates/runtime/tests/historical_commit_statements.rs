//! A finalized backfill checks and records which blocks it applied with
//! statements per commit, not per block. This binary holds one test because
//! it installs the process's tracing subscriber.

use std::{
    fmt::{self, Write as _},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use leani_primitives::{BlockHash, ChainId};
use leani_processor_api::Processor as _;
use leani_runtime::{BackfillJob, HistoricalRuntime, HistoricalRuntimeConfig};
use leani_source_api::{SourceBudget, VerificationPolicy};
use leani_store_sqlite::{SqliteStore, StoreConfig};
use leani_testkit::{BlockLocalCounter, GeneratedHistorySource, SyntheticCorpusKind};
use tokio_util::sync::CancellationToken;
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

/// Tables that record which blocks a processor applied, as opposed to what it
/// wrote.
const BOOKKEEPING: [&str; 4] = [
    "applied_blocks",
    "processor_coverage",
    "pending_deltas",
    "finalized_coverage_segments",
];

/// Counts the bookkeeping and delivery statements sqlx runs, which it reports as
/// `sqlx::query` events from each connection's worker thread with the
/// statement text in `summary` or, when that is shortened, `db.statement`.
#[derive(Clone, Default)]
struct StatementCounter {
    bookkeeping: Arc<AtomicU64>,
    delivery: Arc<AtomicU64>,
    output_reads: Arc<AtomicU64>,
}

#[derive(Default)]
struct StatementText(String);

impl Visit for StatementText {
    fn record_str(&mut self, field: &Field, value: &str) {
        if matches!(field.name(), "summary" | "db.statement") {
            self.0.push_str(value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if matches!(field.name(), "summary" | "db.statement") {
            write!(self.0, "{value:?}").expect("writing to a string");
        }
    }
}

impl Subscriber for StatementCounter {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut text = StatementText::default();
        event.record(&mut text);
        if BOOKKEEPING.iter().any(|table| text.0.contains(table)) {
            self.bookkeeping.fetch_add(1, Ordering::Relaxed);
        }
        if text.0.contains("INSERT INTO change_log") {
            self.delivery.fetch_add(1, Ordering::Relaxed);
        }
        if text.0.contains("SELECT value FROM entities") {
            self.output_reads.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[tokio::test]
async fn a_finalized_backfill_records_its_blocks_per_commit() {
    const BLOCKS: u64 = 4_096;
    let statements = StatementCounter::default();
    tracing::subscriber::set_global_default(statements.clone())
        .expect("the only subscriber of this test binary");
    let budget = SourceBudget {
        max_input_bytes: 1 << 30,
        max_frame_bytes: 16 << 20,
        max_frames: BLOCKS,
        max_buffered_frames: 64,
        max_in_flight_requests: 8,
        temporary_disk_bytes: 0,
        max_resident_bytes: 1 << 30,
    };
    // A running handoff keeps the commits exact: a row for each block.
    for (exact, retain) in [(false, true), (true, true), (false, false)] {
        let (source, manifest) =
            GeneratedHistorySource::new(SyntheticCorpusKind::Sparse, BLOCKS, 7, 1_024)
                .expect("generated history");
        let processor = Arc::new(if retain {
            BlockLocalCounter::default()
        } else {
            BlockLocalCounter::default().with_output_none()
        });
        let directory = tempfile::tempdir().expect("store directory");
        let store = SqliteStore::open(StoreConfig::new(directory.path().join("store.sqlite")))
            .await
            .expect("store");
        if exact {
            store
                .begin_hot_cold_handoff(
                    "exact",
                    processor.descriptor(),
                    ChainId(1),
                    manifest.range,
                    BlockHash::ZERO,
                )
                .await
                .expect("handoff");
        }
        let runtime = HistoricalRuntime::new(
            store,
            Arc::new(source),
            processor.clone(),
            // Measure statements for full batches. A wall-clock flush during
            // frame generation or an adaptive split changes the commit count.
            HistoricalRuntimeConfig {
                commit_maximum_delay: Duration::from_mins(1),
                commit_target_writer_hold: Duration::from_mins(1),
                ..HistoricalRuntimeConfig::default()
            },
        )
        .expect("runtime");
        let job = BackfillJob::for_processor(
            "bookkeeping",
            processor.as_ref(),
            ChainId(1),
            manifest.range,
            VerificationPolicy::CompleteCryptographic,
        )
        .expect("job");
        let before = statements.bookkeeping.load(Ordering::Relaxed);
        let deliveries = statements.delivery.load(Ordering::Relaxed);
        let reads = statements.output_reads.load(Ordering::Relaxed);
        let report = runtime
            .run(job, budget, CancellationToken::new())
            .await
            .expect("backfill");
        assert_eq!(report.frames_committed, BLOCKS);
        assert_eq!(report.final_coverage, [manifest.range]);
        let ran = statements.bookkeeping.load(Ordering::Relaxed) - before;
        assert!(ran > 0, "the counter saw no bookkeeping statement");
        assert!(
            ran < BLOCKS / 16,
            "a {BLOCKS}-block finalized backfill ran {ran} bookkeeping statements (exact: {exact})"
        );
        let inserts = statements.delivery.load(Ordering::Relaxed) - deliveries;
        let fetched = statements.output_reads.load(Ordering::Relaxed) - reads;
        eprintln!(
            "{BLOCKS} blocks (exact {exact}, retain {retain}): {ran} bookkeeping statements, {inserts} delivery inserts, {fetched} output reads"
        );
        if !retain {
            assert_eq!(fetched, 0, "discarded writes need no before images");
        }
        assert!(inserts > 0, "the counter saw no delivery inserts");
        assert!(
            inserts < BLOCKS / 16,
            "a {BLOCKS}-block finalized backfill ran {inserts} delivery inserts (exact: {exact})"
        );
    }
    assert!(
        statements.output_reads.load(Ordering::Relaxed) > 0,
        "the counter saw no output reads"
    );
}
