//! A logs corpus written block by block answers log requests that name
//! their emitters through the history source.

use std::collections::HashSet;

use futures::TryStreamExt as _;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId,
    FilterScope, Finality, Log, LogFieldSet, Material, SourceId, TopicFilter, TransactionHash,
    VerificationCheck,
};
use leani_retro_bal::{BLOCKS_PER_ERA, LogBlock, LogsSource, LogsWriter};
use leani_source_api::{
    DataRequest, FieldProjection, FilterSet, HistorySource as _, SourceBudget, SourceError,
    VerificationPolicy,
};
use tokio_util::sync::CancellationToken;

const TOKEN: Address = Address::new([0x70; 20]);
const POOL: Address = Address::new([0x90; 20]);
const TRANSFER: [u8; 32] = [0x11; 32];
const SWAP: [u8; 32] = [0x22; 32];

fn hash(number: u64) -> BlockHash {
    let mut bytes = [0xab; 32];
    bytes[24..].copy_from_slice(&number.to_be_bytes());
    BlockHash::new(bytes)
}

fn word(value: u64) -> [u8; 32] {
    let mut word = [0; 32];
    word[24..].copy_from_slice(&value.to_be_bytes());
    word
}

/// Block `number`'s logs: the token's transfer to `word(number % 4)`, two
/// in every third block, the pool's swap in every fifth, and an anonymous
/// pool log in every seventh.
fn logs(number: u64) -> Vec<Log> {
    let mut logs = Vec::new();
    let mut add = |address: Address, topics: Vec<[u8; 32]>| {
        let index = u32::try_from(logs.len()).expect("index");
        logs.push(Log {
            address,
            topics,
            data: number.to_be_bytes().to_vec(),
            transaction_hash: Some(TransactionHash::new(word(number * 10 + u64::from(index)))),
            transaction_index: index,
            log_index: index,
        });
    };
    for _ in 0..if number.is_multiple_of(3) { 2 } else { 1 } {
        add(TOKEN, vec![TRANSFER, word(9), word(number % 4)]);
    }
    if number.is_multiple_of(5) {
        add(POOL, vec![SWAP]);
    }
    if number.is_multiple_of(7) {
        add(POOL, Vec::new());
    }
    logs
}

const FIRST: u64 = BLOCKS_PER_ERA - 50;
const LAST: u64 = BLOCKS_PER_ERA + 200;

fn corpus(directory: &std::path::Path) -> LogsSource {
    let mut writer = LogsWriter::open(directory, "mainnet", 1).expect("writer");
    for number in FIRST..=LAST {
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: 1_700_000_000 + number,
                state_root: BlockHash::ZERO,
                logs: logs(number),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    assert_eq!(writer.manifest().files.len(), 2, "one file per era");
    LogsSource::open(SourceId::new("logs").expect("id"), directory, 1).expect("source")
}

fn request(from: u64, to: u64, scope: FilterScope) -> DataRequest {
    DataRequest {
        chain_id: ChainId(1),
        range: BlockRange::new(BlockNumber(from), BlockNumber(to)).expect("range"),
        required: CapabilitySet::of(Capability::Logs),
        log_fields: LogFieldSet::ALL,
        allow_filtered: true,
        projection: FieldProjection::default(),
        filters: FilterSet {
            scope,
            ..FilterSet::default()
        },
        minimum_finality: Finality::Finalized,
        verification_policy: VerificationPolicy::TrustedDataset,
        sparse: false,
    }
}

const BUDGET: SourceBudget = SourceBudget {
    max_input_bytes: 64 << 20,
    max_frame_bytes: 1 << 20,
    max_frames: 1_024,
    max_buffered_frames: 16,
    max_in_flight_requests: 1,
    temporary_disk_bytes: 1,
    max_resident_bytes: 64 << 20,
};

async fn frames(source: &LogsSource, request: &DataRequest) -> Vec<BlockFrame> {
    let plan = source.plan(request).await.expect("plan");
    let mut frames = Vec::new();
    for chunk in &plan.chunks {
        let stream = source
            .open(chunk, BUDGET, CancellationToken::new())
            .await
            .expect("open");
        frames.extend(stream.try_collect::<Vec<_>>().await.expect("frames"));
    }
    // Queries take no sparse request.
    if request.sparse {
        return frames;
    }
    let ends = [request.range.start(), request.range.end()];
    let told: Vec<_> = (frames.iter())
        .filter(|frame| {
            let number = frame.block.number;
            ends.contains(&number)
                || (number.0 + 1).is_multiple_of(BLOCKS_PER_ERA)
                || !logs_of(&[(*frame).clone()]).is_empty()
        })
        .cloned()
        .collect();
    assert_eq!(
        matching(source, request, usize::MAX, BUDGET)
            .await
            .expect("matching"),
        told,
        "a query's answer is the frames that hold a match, the ends and each file's last"
    );
    frames
}

async fn matching(
    source: &LogsSource,
    request: &DataRequest,
    most: usize,
    budget: SourceBudget,
) -> Result<Vec<BlockFrame>, SourceError> {
    let frames = source.matching_logs(request, most, budget, CancellationToken::new());
    Ok(frames.await?.expect("a logs corpus answers queries"))
}

fn logs_of(frames: &[BlockFrame]) -> Vec<(u64, Log)> {
    frames
        .iter()
        .flat_map(|frame| {
            let Material::Filtered { value, .. } = &frame.logs else {
                panic!("block {} has no filtered logs", frame.block.number.0);
            };
            value.iter().map(|log| (frame.block.number.0, log.clone()))
        })
        .collect()
}

#[tokio::test]
async fn logs_enforce_the_frame_count_frame_size_and_resident_budgets() {
    let directory = tempfile::tempdir().expect("directory");
    let source = corpus(directory.path());
    let query = request(
        FIRST,
        FIRST + 2,
        FilterScope {
            addresses: vec![TOKEN],
            ..FilterScope::default()
        },
    );
    let plan = source.plan(&query).await.expect("plan");
    let budget = SourceBudget {
        max_input_bytes: 64 << 20,
        max_frame_bytes: 1 << 20,
        max_frames: 3,
        max_buffered_frames: 3,
        max_in_flight_requests: 1,
        temporary_disk_bytes: 1,
        max_resident_bytes: 64 << 20,
    };
    for (resource, limits) in [
        (
            "frames",
            SourceBudget {
                max_frames: 2,
                ..budget
            },
        ),
        (
            "resident_bytes",
            SourceBudget {
                max_resident_bytes: 1,
                ..budget
            },
        ),
        (
            "input_bytes",
            SourceBudget {
                max_input_bytes: 1,
                ..budget
            },
        ),
        (
            "frame_bytes",
            SourceBudget {
                max_frame_bytes: 1,
                ..budget
            },
        ),
    ] {
        let result = match source
            .open(&plan.chunks[0], limits, CancellationToken::new())
            .await
        {
            Ok(stream) => stream.try_collect::<Vec<_>>().await,
            Err(error) => Err(error),
        };
        assert!(
            matches!(result, Err(SourceError::BudgetExceeded {
            resource: actual, limit, observed
        }) if actual == resource && observed > limit),
            "{resource}: {result:?}"
        );
    }
    let cancel = CancellationToken::new();
    let stream = source
        .open(
            &plan.chunks[0],
            SourceBudget {
                max_buffered_frames: 1,
                ..budget
            },
            cancel.clone(),
        )
        .await
        .expect("open");
    cancel.cancel();
    assert!(matches!(
        stream.try_collect::<Vec<_>>().await,
        Err(SourceError::Cancelled)
    ));
}

/// A request for an emitter's event across two eras answers each block,
/// with exactly the logs that match, and the blocks' own hashes.
#[tokio::test]
async fn a_logs_corpus_answers_an_emitters_logs_across_eras() {
    let directory = tempfile::tempdir().expect("tempdir");
    let source = corpus(directory.path());
    let (from, to) = (FIRST + 10, LAST - 10);
    let expected = |matches: &dyn Fn(&Log) -> bool| -> Vec<(u64, Log)> {
        (from..=to)
            .flat_map(|number| logs(number).into_iter().map(move |log| (number, log)))
            .filter(|(_, log)| matches(log))
            .collect()
    };
    let transfers = request(
        from,
        to,
        FilterScope {
            addresses: vec![TOKEN],
            topics: vec![TopicFilter {
                position: 0,
                alternatives: vec![TRANSFER],
            }],
            ..FilterScope::default()
        },
    );
    let answered = frames(&source, &transfers).await;
    assert_eq!(answered.len() as u64, to - from + 1, "every block");
    assert!(
        answered
            .iter()
            .all(|frame| frame.block.hash == hash(frame.block.number.0)
                && frame.block.parent_hash == hash(frame.block.number.0 - 1))
    );
    assert_eq!(
        logs_of(&answered),
        expected(&|log| log.address == TOKEN && log.topics.first() == Some(&TRANSFER))
    );
    let to_one = request(
        from,
        to,
        FilterScope {
            addresses: vec![TOKEN],
            topics: vec![TopicFilter {
                position: 2,
                alternatives: vec![word(1)],
            }],
            ..FilterScope::default()
        },
    );
    assert_eq!(
        logs_of(&frames(&source, &to_one).await),
        expected(&|log| log.address == TOKEN && log.topics.get(2) == Some(&word(1)))
    );
    let pool = request(
        from,
        to,
        FilterScope {
            addresses: vec![POOL],
            ..FilterScope::default()
        },
    );
    assert_eq!(
        logs_of(&frames(&source, &pool).await),
        expected(&|log| log.address == POOL),
        "an emitter's logs with any topics and without"
    );
    let anywhere = request(from, to, FilterScope::default());
    assert!(
        source.plan(&anywhere).await.is_err(),
        "a request for every emitter's logs is left to other sources"
    );
    let past = request(from, LAST + 1, transfers.filters.scope.clone());
    assert!(source.plan(&past).await.is_err(), "past the corpus");
    let by_sender = request(
        from,
        to,
        FilterScope {
            addresses: vec![TOKEN],
            senders: vec![POOL],
            ..FilterScope::default()
        },
    );
    assert!(
        source.plan(&by_sender).await.is_err(),
        "a condition the corpus does not apply"
    );
}

/// A sparse request takes the blocks with a log in scope and the ends of
/// each file's part of its range; the next frame lists the hashes of the
/// blocks left out before it.
#[tokio::test]
async fn a_sparse_request_leaves_out_the_blocks_without_a_log_in_scope() {
    let directory = tempfile::tempdir().expect("directory");
    let source = corpus(directory.path());
    let (from, to) = (FIRST + 10, LAST - 10);
    let to_one = request(
        from,
        to,
        FilterScope {
            addresses: vec![TOKEN],
            topics: vec![TopicFilter {
                position: 2,
                alternatives: vec![word(1)],
            }],
            ..FilterScope::default()
        },
    );
    let sparse = DataRequest {
        sparse: true,
        ..to_one.clone()
    };
    let sent = frames(&source, &sparse).await;
    assert_eq!(logs_of(&sent), logs_of(&frames(&source, &to_one).await));
    assert!((sent.len() as u64) < to - from + 1, "blocks are left out");
    assert_eq!(sent[0].block.number.0, from, "the range's first block");
    let mut next = from;
    for frame in &sent {
        let number = frame.block.number.0;
        let left_out = (next..number).map(hash).collect::<Vec<_>>();
        assert_eq!(frame.skipped, left_out, "before block {number}");
        // Each file's part of the range sends its first and last block.
        let ends = [from, BLOCKS_PER_ERA - 1, BLOCKS_PER_ERA, to];
        assert!(
            ends.contains(&number) || !logs_of(std::slice::from_ref(frame)).is_empty(),
            "block {number} has no log in scope"
        );
        next = number + 1;
    }
    assert_eq!(next, to + 1, "the range's last block");
}

/// Eras without a log in scope are one chunk, which sends its first and last
/// block and reads no other block's header.
#[tokio::test]
async fn a_sparse_request_takes_eras_without_a_log_in_scope_as_one() {
    let directory = tempfile::tempdir().expect("directory");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let last = 4 * BLOCKS_PER_ERA - 1;
    let logged = 3 * BLOCKS_PER_ERA + 7;
    for number in 0..=last {
        let log = |address, index| Log {
            address,
            topics: vec![TRANSFER],
            data: Vec::new(),
            transaction_hash: Some(TransactionHash::new(word(number))),
            transaction_index: 0,
            log_index: index,
        };
        let mut logs = vec![log(TOKEN, 0)];
        logs.extend((number == logged).then(|| log(POOL, 1)));
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                timestamp: 1_700_000_000 + number,
                state_root: BlockHash::ZERO,
                logs,
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let source =
        LogsSource::open(SourceId::new("logs").expect("id"), directory.path(), 1).expect("source");
    let scope = |topic| FilterScope {
        addresses: vec![POOL],
        topics: vec![TopicFilter {
            position: 0,
            alternatives: vec![topic],
        }],
        ..FilterScope::default()
    };
    let sparse = |from, to, topic| DataRequest {
        sparse: true,
        ..request(from, to, scope(topic))
    };

    let rare = sparse(5, last, TRANSFER);
    let ranges = |plan: &leani_source_api::SourcePlan| {
        let ranges = plan.chunks.iter().map(|chunk| chunk.range);
        ranges
            .map(|range| (range.start().0, range.end().0))
            .collect::<Vec<_>>()
    };
    let end = 3 * BLOCKS_PER_ERA - 1;
    assert_eq!(
        ranges(&source.plan(&rare).await.expect("plan")),
        [(5, end), (end + 1, last)]
    );
    assert_eq!(
        ranges(&source.plan(&sparse(5, 5, SWAP)).await.expect("plan")),
        [(5, 5)]
    );
    // A range past the first era ends inside a file.
    let absent = frames(&source, &sparse(5, last - 3, SWAP)).await;
    let numbers = |frames: &[BlockFrame]| {
        let blocks = frames.iter().map(|frame| (frame.block, frame.unlisted));
        blocks
            .map(|(block, unlisted)| (block.number.0, unlisted))
            .collect::<Vec<_>>()
    };
    assert_eq!(numbers(&absent), [(5, 0), (last - 3, last - 9)]);
    assert_eq!(absent[1].block.hash, hash(last - 3));
    assert_eq!(absent[1].block.parent_hash, hash(last - 4));
    assert_eq!(frames(&source, &sparse(5, 5, SWAP)).await.len(), 1);

    let budget = SourceBudget {
        max_input_bytes: 64 << 20,
        max_frame_bytes: 1 << 20,
        max_frames: BLOCKS_PER_ERA,
        max_buffered_frames: 16,
        max_in_flight_requests: 1,
        temporary_disk_bytes: 1,
        max_resident_bytes: 64 << 20,
    };
    let mut sent = Vec::new();
    for chunk in source.plan(&rare).await.expect("plan").chunks {
        let stream = source.open(&chunk, budget, CancellationToken::new());
        let stream = stream.await.expect("open");
        sent.extend(stream.try_collect::<Vec<_>>().await.expect("frames"));
    }
    assert_eq!(
        numbers(&sent),
        [
            (5, 0),
            (end, end - 6),
            (end + 1, 0),
            (logged, 0),
            (last, last - logged - 1)
        ]
    );
    assert_eq!(logs_of(&sent).len(), 1);
}

/// A plan asks the filters of each file's sidecar first: a file that they
/// rule out stays closed, one listed without a sidecar is read, and nothing
/// is opened twice.
#[tokio::test]
async fn a_plan_leaves_the_files_closed_that_their_filters_rule_out() {
    let directory = tempfile::tempdir().expect("directory");
    corpus(directory.path());
    let listed = LogsWriter::open(directory.path(), "mainnet", 1)
        .expect("writer")
        .manifest()
        .clone();
    let mut bare = listed.clone();
    for entry in &mut bare.files {
        entry.sidecar = None;
    }
    let absent = Address::new([0x33; 20]);
    for (manifest, emitter, topics, chunks, files) in [
        (&listed, absent, vec![], 1, 0),
        (&listed, absent, vec![TRANSFER], 1, 0),
        (&listed, absent, vec![TRANSFER, SWAP], 1, 0),
        (&listed, POOL, vec![TRANSFER], 1, 0),
        (&listed, POOL, vec![], 2, 2),
        (&listed, POOL, vec![SWAP], 2, 2),
        (&listed, POOL, vec![TRANSFER, SWAP], 2, 2),
        (&bare, absent, vec![], 1, 2),
    ] {
        let location = directory.path().to_owned();
        let opened = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let names = opened.clone();
        let source = LogsSource::with_files(
            SourceId::new("logs").expect("id"),
            manifest.clone(),
            location.clone(),
            Box::new(move |name| {
                names.lock().expect("names").push(name.to_owned());
                let reader: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                    std::sync::Arc::new(std::fs::File::open(location.join(name))?);
                Ok(reader)
            }),
            1,
        )
        .expect("source");
        let filter = (!topics.is_empty()).then(|| TopicFilter {
            position: 0,
            alternatives: topics.clone(),
        });
        let scope = FilterScope {
            addresses: vec![emitter],
            topics: filter.into_iter().collect(),
            ..FilterScope::default()
        };
        let sparse = DataRequest {
            sparse: true,
            ..request(FIRST, LAST, scope)
        };
        let plan = source.plan(&sparse).await.expect("plan");
        let mut opened = opened.lock().expect("names").clone();
        let is_file = |name: &&String| manifest.files.iter().any(|file| file.name == **name);
        assert_eq!(
            (plan.chunks.len(), opened.iter().filter(is_file).count()),
            (chunks, files),
            "{emitter:?} {topics:?}"
        );
        let opens = opened.len();
        opened.sort();
        opened.dedup();
        assert_eq!(opened.len(), opens, "{emitter:?} {topics:?}");
    }
}

/// Sidecars that cannot be read cost a sparse walk time, not its answer, and
/// a chunk that reads one part at a time asks for its file's once.
#[tokio::test]
async fn a_walk_answers_without_its_sidecars() {
    let directory = tempfile::tempdir().expect("directory");
    let whole = corpus(directory.path());
    let location = directory.path().to_owned();
    let manifest = LogsWriter::open(directory.path(), "mainnet", 1)
        .expect("writer")
        .manifest()
        .clone();
    let sidecars = manifest.files.iter();
    let sidecars: Vec<_> = sidecars
        .map(|file| file.sidecar.clone().expect("a sidecar").name)
        .collect();
    let asks = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let asked = asks.clone();
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest,
        location.clone(),
        Box::new(move |name| {
            if sidecars.iter().any(|sidecar| sidecar == name) {
                asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(std::io::Error::other("the mirror has no sidecars"));
            }
            let reader: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(std::fs::File::open(location.join(name))?);
            Ok(reader)
        }),
        1,
    )
    .expect("source");
    let scope = FilterScope {
        addresses: vec![Address::new([0x33; 20]), POOL, TOKEN],
        ..FilterScope::default()
    };
    let every = request(FIRST, LAST, scope);
    let sparse = DataRequest {
        sparse: true,
        ..every.clone()
    };
    assert_eq!(
        logs_of(&frames(&source, &sparse).await),
        logs_of(&frames(&whole, &every).await)
    );
    let asks = asks.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(asks, 4, "the plan and the walk of two files");
}

/// The first and last block of files without a log in scope count against
/// the budget.
#[tokio::test]
async fn blocks_of_files_without_a_log_count_against_the_frame_budget() {
    let directory = tempfile::tempdir().expect("directory");
    let source = corpus(directory.path());
    let scope = FilterScope {
        addresses: vec![Address::new([0x33; 20])],
        ..FilterScope::default()
    };
    let absent = DataRequest {
        sparse: true,
        ..request(FIRST, FIRST + 2, scope)
    };
    let chunk = source.plan(&absent).await.expect("plan").chunks.remove(0);
    for (max_frames, sent) in [(1, None), (2, Some(2))] {
        let budget = SourceBudget {
            max_input_bytes: 64 << 20,
            max_frame_bytes: 1 << 20,
            max_frames,
            max_buffered_frames: 1,
            max_in_flight_requests: 1,
            temporary_disk_bytes: 1,
            max_resident_bytes: 64 << 20,
        };
        let frames = match source.open(&chunk, budget, CancellationToken::new()).await {
            Ok(stream) => stream.try_collect::<Vec<_>>().await,
            Err(error) => Err(error),
        };
        assert_eq!(frames.ok().map(|frames| frames.len()), sent);
    }
}

/// A block's logs for [`a_query_ends_at_its_limits`]: one that fills a unit,
/// so one key's take more units than a query reads at once, and in some
/// blocks two small ones.
fn mixed_logs(number: u64) -> Vec<Log> {
    let log = |address, topic, data, index| Log {
        address,
        topics: vec![topic],
        data,
        transaction_hash: Some(TransactionHash::new(word(number))),
        transaction_index: 0,
        log_index: index,
    };
    let mut logs = vec![log(TOKEN, TRANSFER, vec![7; 16 << 10], 0)];
    if number.is_multiple_of(3) {
        logs.push(log(TOKEN, SWAP, Vec::new(), 1));
    }
    if number.is_multiple_of(5) {
        logs.push(log(POOL, SWAP, Vec::new(), 2));
    }
    logs
}

/// A query stops after the logs it may answer with and one more, the first
/// ones by block, whichever key and era hold them, and before it holds more
/// bytes than it may.
#[tokio::test]
async fn a_query_ends_at_its_limits() {
    let (first, last) = (BLOCKS_PER_ERA - 300, BLOCKS_PER_ERA + 300);
    let directory = tempfile::tempdir().expect("directory");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    for number in first..=last {
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: number,
                state_root: BlockHash::ZERO,
                logs: mixed_logs(number),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let source =
        LogsSource::open(SourceId::new("logs").expect("id"), directory.path(), 1).expect("source");
    let scope = |addresses: &[Address], topics: &[[u8; 32]]| FilterScope {
        addresses: addresses.to_vec(),
        topics: (!topics.is_empty())
            .then(|| TopicFilter {
                position: 0,
                alternatives: topics.to_vec(),
            })
            .into_iter()
            .collect(),
        ..FilterScope::default()
    };
    let (from, to) = (first + 7, last - 7);
    for scope in [
        scope(&[TOKEN], &[TRANSFER]),
        scope(&[TOKEN], &[]),
        scope(&[POOL, TOKEN], &[SWAP, TRANSFER]),
        scope(&[POOL, TOKEN], &[SWAP]),
    ] {
        let all: Vec<(u64, Log)> = (from..=to)
            .flat_map(|number| mixed_logs(number).into_iter().map(move |log| (number, log)))
            .filter(|(_, log)| {
                scope.addresses.contains(&log.address)
                    && (scope.topics.iter())
                        .all(|topic| topic.alternatives.contains(&log.topics[0]))
            })
            .collect();
        let query = request(from, to, scope.clone());
        for most in [0, 1, 100, 270, 400, all.len() - 1, all.len(), usize::MAX] {
            let answered = matching(&source, &query, most, BUDGET)
                .await
                .expect("answer");
            let expected = &all[..all.len().min(most.saturating_add(1))];
            assert!(logs_of(&answered) == expected, "{scope:?} up to {most}");
            let ends = answered.last().expect("a frame").block.number.0;
            let stopped = expected.get(most).map_or(to, |(number, _)| *number);
            assert_eq!(ends, stopped, "{scope:?} up to {most}: the last block");
        }
        let limit = 1 << 14;
        for (resource, budget) in [
            (
                "resident_bytes",
                SourceBudget {
                    max_resident_bytes: limit,
                    ..BUDGET
                },
            ),
            (
                "input_bytes",
                SourceBudget {
                    max_input_bytes: limit,
                    ..BUDGET
                },
            ),
        ] {
            assert!(
                matches!(
                    matching(&source, &query, usize::MAX, budget).await,
                    Err(SourceError::BudgetExceeded { resource: of, observed, .. })
                        if of == resource && observed > limit
                ),
                "{scope:?}: {resource}"
            );
        }
    }
    // One block's logs pass a frame's budget, not the answer's.
    let query = request(from, from, scope(&[TOKEN], &[TRANSFER]));
    let budget = SourceBudget {
        max_frame_bytes: 1 << 14,
        ..BUDGET
    };
    assert!(matches!(
        matching(&source, &query, usize::MAX, budget).await,
        Err(SourceError::BudgetExceeded {
            resource: "frame_bytes",
            ..
        })
    ));
    let past = request(first, last + 1, scope(&[TOKEN], &[]));
    assert!(matches!(
        matching(&source, &past, 1, BUDGET).await,
        Err(SourceError::MissingRange(range)) if range == BlockRange::single(BlockNumber(last + 1))
    ));
}

/// Keys next to each other share a unit, which a query reads and counts
/// once: one that names many contracts and topics without a log is no larger
/// for them.
#[tokio::test]
async fn a_unit_many_keys_share_is_read_once() {
    let directory = tempfile::tempdir().expect("directory");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    // Data that does not compress, so the unit takes as many bytes.
    let data: Vec<u8> = (0..512)
        .flat_map(|n| alloy_primitives::keccak256(word(n)).0)
        .collect();
    writer
        .push(&LogBlock {
            number: 1,
            hash: hash(1),
            parent_hash: hash(0),
            timestamp: 1,
            state_root: BlockHash::ZERO,
            logs: vec![Log {
                address: TOKEN,
                topics: vec![TRANSFER],
                data,
                transaction_hash: Some(TransactionHash::new(word(1))),
                transaction_index: 0,
                log_index: 0,
            }],
        })
        .expect("push");
    writer.flush().expect("flush");
    let source =
        LogsSource::open(SourceId::new("logs").expect("id"), directory.path(), 1).expect("source");
    let other = |n: u16| {
        let mut address = [0; 20];
        address[..2].copy_from_slice(&n.to_be_bytes());
        Address::new(address)
    };
    let scope = FilterScope {
        addresses: (0..300).map(other).chain([TOKEN]).collect(),
        topics: vec![TopicFilter {
            position: 0,
            alternatives: (0..250).map(word).chain([TRANSFER]).collect(),
        }],
        ..FilterScope::default()
    };
    let answered = matching(&source, &request(1, 1, scope), usize::MAX, BUDGET).await;
    assert_eq!(logs_of(&answered.expect("answer")).len(), 1);
}

/// A file read through it counts its reads and the bytes they take, and once
/// those are more than `most` cancels a query, or fails when it has none.
#[derive(Debug)]
struct Counted {
    file: std::fs::File,
    bytes: std::sync::Arc<std::sync::atomic::AtomicU64>,
    reads: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ends: Option<(u64, Option<CancellationToken>)>,
}

impl leani_retro_bal::RangeRead for Counted {
    fn size(&self) -> std::io::Result<u64> {
        leani_retro_bal::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        let before = self
            .bytes
            .fetch_add(buffer.len() as u64, std::sync::atomic::Ordering::Relaxed);
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some((most, query)) = &self.ends
            && before + buffer.len() as u64 > *most
        {
            let Some(query) = query else {
                return Err(std::io::ErrorKind::ConnectionReset.into());
            };
            query.cancel();
        }
        leani_retro_bal::RangeRead::read_exact_at(&self.file, buffer, offset)
    }
}

/// The logs corpus in `directory` read through [`Counted`] files, and the
/// bytes they took so far.
fn counted(
    directory: &std::path::Path,
    ends: Option<(u64, Option<CancellationToken>)>,
) -> (LogsSource, std::sync::Arc<std::sync::atomic::AtomicU64>) {
    let manifest = leani_retro_bal::Manifest::read_logs(directory)
        .expect("manifest")
        .expect("a manifest");
    let bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (base, counter) = (directory.to_owned(), bytes.clone());
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest,
        directory.to_owned(),
        Box::new(move |name| {
            let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(Counted {
                    file: std::fs::File::open(base.join(name))?,
                    bytes: counter.clone(),
                    reads: std::sync::Arc::default(),
                    ends: ends.clone(),
                });
            Ok(file)
        }),
        1,
    )
    .expect("source");
    (source, bytes)
}

/// An emitter whose logs fill many units answers a query for one block's
/// logs, whatever their topics, from the fragments that hold the block.
#[tokio::test]
async fn a_busy_emitters_logs_of_one_block_take_its_fragments_only() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let busy = |number: u64| -> Vec<Log> {
        (0..30_u32)
            .map(|index| Log {
                address: TOKEN,
                topics: vec![
                    if index % 2 == 0 { TRANSFER } else { SWAP },
                    word(u64::from(index)),
                ],
                data: vec![u8::try_from(number % 251).expect("byte"); 64],
                transaction_hash: Some(TransactionHash::new(word(number * 100 + u64::from(index)))),
                transaction_index: index,
                log_index: index,
            })
            .collect()
    };
    let (first, last) = (BLOCKS_PER_ERA, BLOCKS_PER_ERA + 1_999);
    for number in first..=last {
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: 1_700_000_000 + number,
                state_root: BlockHash::ZERO,
                logs: busy(number),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let (source, bytes) = counted(directory.path(), None);
    let block = first + 1_234;
    let only = request(
        block,
        block,
        FilterScope {
            addresses: vec![TOKEN],
            ..FilterScope::default()
        },
    );
    let answered = logs_of(&frames(&source, &only).await);
    assert_eq!(
        answered,
        busy(block)
            .into_iter()
            .map(|log| (block, log))
            .collect::<Vec<_>>()
    );
    let file_bytes: u64 = std::fs::read_dir(directory.path())
        .expect("files")
        .map(|file| file.expect("file").metadata().expect("metadata").len())
        .sum();
    let read = bytes.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        read * 10 < file_bytes,
        "one block's logs took {read} of the corpus's {file_bytes} bytes"
    );
}

/// A walk takes the headers of its blocks with one read, not one for each
/// chunk that holds them: over a mirror, each would wait for a request of
/// its own.
#[tokio::test]
async fn a_walk_reads_the_headers_of_its_blocks_at_once() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let (first, last) = (BLOCKS_PER_ERA, BLOCKS_PER_ERA + 999);
    for number in first..=last {
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: 1_700_000_000 + number,
                state_root: BlockHash::ZERO,
                logs: if number == first {
                    logs(number)
                } else {
                    Vec::new()
                },
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let manifest = writer.manifest().clone();
    let reads_of = async |to: u64| {
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (base, counter) = (directory.path().to_owned(), reads.clone());
        let source = LogsSource::with_files(
            SourceId::new("logs").expect("id"),
            manifest.clone(),
            directory.path().to_owned(),
            Box::new(move |name| {
                let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                    std::sync::Arc::new(Counted {
                        file: std::fs::File::open(base.join(name))?,
                        bytes: std::sync::Arc::default(),
                        reads: counter.clone(),
                        ends: None,
                    });
                Ok(file)
            }),
            1,
        )
        .expect("source");
        let scope = FilterScope {
            addresses: vec![TOKEN],
            ..FilterScope::default()
        };
        let walked = frames(&source, &request(first, to, scope)).await;
        assert_eq!(walked.len() as u64, to - first + 1);
        assert!(
            walked
                .iter()
                .all(|frame| frame.block.hash == hash(frame.block.number.0))
        );
        reads.load(std::sync::atomic::Ordering::Relaxed)
    };
    // The first 256 blocks are one chunk of headers, all 1,000 are four.
    let (one_chunk, four_chunks) = (reads_of(first + 255).await, reads_of(last).await);
    assert_eq!(four_chunks, one_chunk, "reads of the longer walk");
}

/// Blocks with a log that lie far apart leave the hashes of those between
/// them unlisted, and their headers unread.
#[tokio::test]
async fn a_sparse_request_reads_no_headers_between_blocks_far_apart() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let (first, last) = (BLOCKS_PER_ERA, 2 * BLOCKS_PER_ERA - 1);
    let logged = [first + 10, first + 10 + 512, first + 10 + 512 + 513];
    for number in first..=last {
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: 1_700_000_000 + number,
                state_root: BlockHash::ZERO,
                logs: if logged.contains(&number) {
                    logs(number)
                } else {
                    Vec::new()
                },
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (base, counter) = (directory.path().to_owned(), bytes.clone());
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        writer.manifest().clone(),
        directory.path().to_owned(),
        Box::new(move |name| {
            let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(Counted {
                    file: std::fs::File::open(base.join(name))?,
                    bytes: counter.clone(),
                    reads: std::sync::Arc::default(),
                    ends: None,
                });
            Ok(file)
        }),
        1,
    )
    .expect("source");
    let scope = FilterScope {
        addresses: vec![TOKEN],
        ..FilterScope::default()
    };
    let sparse = DataRequest {
        sparse: true,
        ..request(first, last, scope)
    };
    let chunk = source.plan(&sparse).await.expect("plan").chunks.remove(0);
    let budget = SourceBudget {
        max_input_bytes: 64 << 20,
        max_frame_bytes: 1 << 20,
        max_frames: BLOCKS_PER_ERA,
        max_buffered_frames: 16,
        max_in_flight_requests: 1,
        temporary_disk_bytes: 1,
        max_resident_bytes: 64 << 20,
    };
    let stream = source.open(&chunk, budget, CancellationToken::new()).await;
    let sent = stream.expect("open").try_collect::<Vec<_>>().await;
    let sent = sent.expect("frames");
    let gaps = sent
        .iter()
        .map(|frame| (frame.block.number.0, frame.skipped.len(), frame.unlisted));
    assert_eq!(
        gaps.collect::<Vec<_>>(),
        [
            (first, 0, 0),
            (logged[0], 9, 0),
            (logged[1], 511, 0),
            (logged[2], 0, 512),
            (last, 0, last - logged[2] - 1),
        ]
    );
    for frame in &sent {
        assert_eq!(frame.block.hash, hash(frame.block.number.0));
        assert_eq!(frame.block.parent_hash, hash(frame.block.number.0 - 1));
        // The first frame has none before it.
        let checked = frame.unlisted == 0 && frame.block.number.0 != first;
        let continuity = &frame.verification.parent_continuity;
        assert_eq!(*continuity != VerificationCheck::NOT_CHECKED, checked);
    }
    let read = bytes.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        read < BLOCKS_PER_ERA * 72 / 2,
        "five blocks took {read} bytes"
    );
}

/// Reads of a file that, once `armed`, are answered when two have come, and
/// the threads that made them before.
#[derive(Debug)]
struct Together {
    file: std::fs::File,
    armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    came: std::sync::Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>,
    threads: std::sync::Arc<std::sync::Mutex<HashSet<std::thread::ThreadId>>>,
}

impl leani_retro_bal::RangeRead for Together {
    fn size(&self) -> std::io::Result<u64> {
        leani_retro_bal::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        if self.armed.load(std::sync::atomic::Ordering::Relaxed) {
            let (came, more) = &*self.came;
            let mut came = came.lock().expect("lock");
            *came += 1;
            more.notify_all();
            let limit = std::time::Duration::from_secs(10);
            let waited = more.wait_timeout_while(came, limit, |came| *came < 2);
            if waited.expect("lock").1.timed_out() {
                return Err(std::io::Error::other("no read came beside this one"));
            }
        } else {
            let mut threads = self.threads.lock().expect("lock");
            threads.insert(std::thread::current().id());
        }
        leani_retro_bal::RangeRead::read_exact_at(&self.file, buffer, offset)
    }
}

/// A walk reads its emitters' logs side by side, as far as its budget allows
/// requests: over a mirror one after the other would each wait for its own.
#[tokio::test]
async fn a_walk_reads_its_emitters_side_by_side() {
    let directory = tempfile::tempdir().expect("directory");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let (first, last) = (BLOCKS_PER_ERA, BLOCKS_PER_ERA + 999);
    let emitters = [TOKEN, POOL].map(|address| {
        move |number: u64, index: u32| Log {
            address,
            topics: vec![TRANSFER, word(number)],
            data: hash(number * 7 + u64::from(index)).0.repeat(8),
            transaction_hash: Some(TransactionHash::new(word(number))),
            transaction_index: 0,
            log_index: index,
        }
    });
    for number in first..=last {
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: 1_700_000_000 + number,
                state_root: BlockHash::ZERO,
                logs: vec![emitters[0](number, 0), emitters[1](number, 1)],
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (base, arm) = (directory.path().to_owned(), armed.clone());
    let came = std::sync::Arc::default();
    let threads = std::sync::Arc::<std::sync::Mutex<HashSet<_>>>::default();
    let readers = threads.clone();
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        writer.manifest().clone(),
        directory.path().to_owned(),
        Box::new(move |name| {
            let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(Together {
                    file: std::fs::File::open(base.join(name))?,
                    armed: arm.clone(),
                    came: std::sync::Arc::clone(&came),
                    threads: readers.clone(),
                });
            Ok(file)
        }),
        1,
    )
    .expect("source");
    // The file is open and its index read before two reads must meet.
    let absent = FilterScope {
        addresses: (0x71..0x90)
            .step_by(4)
            .map(|byte| Address::new([byte; 20]))
            .collect(),
        ..FilterScope::default()
    };
    let one_at_a_time = frames(&source, &request(first, last, absent)).await;
    assert!(logs_of(&one_at_a_time).is_empty());
    assert_eq!(threads.lock().expect("lock").len(), 1);
    armed.store(true, std::sync::atomic::Ordering::Relaxed);
    let both = FilterScope {
        addresses: vec![TOKEN, POOL],
        ..FilterScope::default()
    };
    let chunk = source.plan(&request(first, last, both)).await;
    let chunk = chunk.expect("plan").chunks.remove(0);
    let budget = SourceBudget {
        max_input_bytes: 64 << 20,
        max_frame_bytes: 1 << 20,
        max_frames: 1_024,
        max_buffered_frames: 16,
        max_in_flight_requests: 2,
        temporary_disk_bytes: 1,
        max_resident_bytes: 64 << 20,
    };
    let stream = source.open(&chunk, budget, CancellationToken::new()).await;
    let read = stream.expect("open").try_collect::<Vec<_>>().await;
    let read = logs_of(&read.expect("frames"));
    let written = (first..=last).flat_map(|number| {
        [
            (number, emitters[0](number, 0)),
            (number, emitters[1](number, 1)),
        ]
    });
    assert_eq!(read, written.collect::<Vec<_>>());
}

/// Reads of a file that fail once `left` of them were answered.
#[derive(Debug)]
struct FailsAfter {
    file: std::fs::File,
    left: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl leani_retro_bal::RangeRead for FailsAfter {
    fn size(&self) -> std::io::Result<u64> {
        leani_retro_bal::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        let relaxed = std::sync::atomic::Ordering::Relaxed;
        self.left
            .try_update(relaxed, relaxed, |left| left.checked_sub(1))
            .map_err(|_| std::io::Error::other("the mirror is away"))?;
        leani_retro_bal::RangeRead::read_exact_at(&self.file, buffer, offset)
    }
}

/// The logs of `directory`, whose reads fail once `left` were answered.
fn failing_after(
    directory: &std::path::Path,
    manifest: &leani_retro_bal::Manifest,
    left: std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> LogsSource {
    let base = directory.to_owned();
    LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest.clone(),
        directory.to_owned(),
        Box::new(move |name| {
            let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(FailsAfter {
                    file: std::fs::File::open(base.join(name))?,
                    left: left.clone(),
                });
            Ok(file)
        }),
        1,
    )
    .expect("source")
}

/// A read that fails, whichever it is, leaves the source unavailable, which
/// another source or a retry can make up for: the files are not corrupt.
#[tokio::test]
async fn a_failed_read_is_no_corrupt_file() {
    let directory = tempfile::tempdir().expect("directory");
    let whole = corpus(directory.path());
    let manifest = LogsWriter::open(directory.path(), "mainnet", 1)
        .expect("writer")
        .manifest()
        .clone();
    let absent = Address::new([0x33; 20]);
    for emitters in [vec![TOKEN], vec![absent], vec![absent, POOL, TOKEN]] {
        let scope = FilterScope {
            addresses: emitters.clone(),
            ..FilterScope::default()
        };
        let sparse = DataRequest {
            sparse: true,
            ..request(BLOCKS_PER_ERA, LAST, scope)
        };
        // Planned by another source: what a plan read, its walk need not.
        let chunk = whole.plan(&sparse).await.expect("plan").chunks.remove(0);
        let mut answered = 0;
        loop {
            let left = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(answered));
            let source = failing_after(directory.path(), &manifest, left);
            let budget = SourceBudget {
                max_input_bytes: 64 << 20,
                max_frame_bytes: 1 << 20,
                max_frames: 1_024,
                max_buffered_frames: 16,
                max_in_flight_requests: 1,
                temporary_disk_bytes: 1,
                max_resident_bytes: 64 << 20,
            };
            let stream = source.open(&chunk, budget, CancellationToken::new()).await;
            match stream.expect("open").try_collect::<Vec<_>>().await {
                Ok(_) => break,
                Err(SourceError::Unavailable(_)) => answered += 1,
                Err(error) => panic!("read {answered} of {emitters:?}: {error}"),
            }
        }
        assert!(answered > 0, "the walk of {emitters:?} reads its file");
    }
}

/// An era whose lookup fails, whichever read it is, is read as one that may
/// hold logs: its own chunk tells whether the file is away.
#[tokio::test]
async fn an_era_whose_lookup_fails_is_not_taken_for_empty() {
    let directory = tempfile::tempdir().expect("directory");
    corpus(directory.path());
    let manifest = LogsWriter::open(directory.path(), "mainnet", 1)
        .expect("writer")
        .manifest()
        .clone();
    let scope = FilterScope {
        addresses: vec![Address::new([0x33; 20])],
        ..FilterScope::default()
    };
    let sparse = DataRequest {
        sparse: true,
        ..request(FIRST, LAST, scope)
    };
    let left = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1_000));
    let source = failing_after(directory.path(), &manifest, left.clone());
    let plan = source.plan(&sparse).await.expect("plan");
    assert_eq!(plan.chunks.len(), 1, "two eras without a log");
    let reads = 1_000 - left.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        reads > 2,
        "the plan opens two sidecars and reads their filters"
    );
    for answered in 0..reads {
        left.store(answered, std::sync::atomic::Ordering::Relaxed);
        let source = failing_after(directory.path(), &manifest, left.clone());
        let plan = source.plan(&sparse).await.expect("plan");
        assert_eq!(plan.chunks.len(), 2, "{answered} reads answered");
    }
}

/// A plan whose lookups keep failing says that its source is away, instead of
/// waiting for each of the files.
#[tokio::test]
async fn a_plan_whose_lookups_keep_failing_leaves_the_source_unavailable() {
    let directory = tempfile::tempdir().expect("directory");
    corpus(directory.path());
    let mut manifest = LogsWriter::open(directory.path(), "mainnet", 1)
        .expect("writer")
        .manifest()
        .clone();
    let blocks = LAST + 1 - BLOCKS_PER_ERA;
    for _ in 0..1_000 {
        let mut file = manifest.files[manifest.files.len() - 1].clone();
        file.first_block += blocks;
        file.last_block += blocks;
        manifest.files.push(file);
    }
    let last = manifest.files[manifest.files.len() - 1].last_block;
    let opened = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let asked = opened.clone();
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest,
        directory.path().to_owned(),
        Box::new(move |_| {
            asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(std::io::Error::other("the mirror is away"))
        }),
        1,
    )
    .expect("source");
    let scope = FilterScope {
        addresses: vec![TOKEN],
        ..FilterScope::default()
    };
    let sparse = DataRequest {
        sparse: true,
        ..request(FIRST, last, scope)
    };
    let error = source.plan(&sparse).await.expect_err("no file opens");
    assert!(matches!(error, SourceError::Unavailable(_)), "{error}");
    let opened = opened.load(std::sync::atomic::Ordering::Relaxed);
    assert!(opened < 500, "{opened} files were asked for");
}

/// A query reads on only as long as it may answer with more, and not once
/// its caller is gone.
#[tokio::test]
async fn a_query_reads_no_more_than_its_answer_takes() {
    let directory = tempfile::tempdir().expect("directory");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    // The end of an era, a whole one and the start of a third, with a log
    // that fills a unit in every thirteenth block.
    let (first, last) = (BLOCKS_PER_ERA - 80, 2 * BLOCKS_PER_ERA + 80);
    let marked = |number: u64| number.is_multiple_of(13);
    for number in first..=last {
        let mut state = number;
        let data = std::iter::repeat_with(|| {
            state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            u32::try_from(state >> 32).expect("half").to_be_bytes()
        });
        let log = marked(number).then(|| Log {
            address: TOKEN,
            topics: vec![TRANSFER],
            data: data.take(4 << 10).flatten().collect(),
            transaction_hash: Some(TransactionHash::new(word(number))),
            transaction_index: 0,
            log_index: 0,
        });
        writer
            .push(&LogBlock {
                number,
                hash: hash(number),
                parent_hash: hash(number - 1),
                timestamp: number,
                state_root: BlockHash::ZERO,
                logs: log.into_iter().collect(),
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    let query = request(
        first,
        last,
        FilterScope {
            addresses: vec![TOKEN],
            topics: vec![TopicFilter {
                position: 0,
                alternatives: vec![TRANSFER],
            }],
            ..FilterScope::default()
        },
    );
    let log_bytes = 16 << 10;
    let all = (first..=last).filter(|number| marked(*number)).count();
    for (most, units) in [(3, 300), (300, 560), (usize::MAX, 700)] {
        let (source, bytes) = counted(directory.path(), None);
        let answered = matching(&source, &query, most, BUDGET).await;
        let logs = logs_of(&answered.expect("answer")).len();
        assert_eq!(logs, all.min(most.saturating_add(1)));
        let read = bytes.load(std::sync::atomic::Ordering::Relaxed) / log_bytes;
        assert!(
            (logs as u64..units).contains(&read),
            "{read} units' bytes for {logs} logs"
        );
    }

    let caller = CancellationToken::new();
    let (source, bytes) = counted(
        directory.path(),
        Some((20 * log_bytes, Some(caller.clone()))),
    );
    assert!(matches!(
        source
            .matching_logs(&query, usize::MAX, BUDGET, caller)
            .await,
        Err(SourceError::Cancelled)
    ));
    let read = bytes.load(std::sync::atomic::Ordering::Relaxed) / log_bytes;
    assert!(read < 300, "{read} units' bytes after its caller left");

    let (source, _) = counted(directory.path(), Some((20 * log_bytes, None)));
    let answered = matching(&source, &query, usize::MAX, BUDGET).await;
    assert!(
        matches!(answered, Err(SourceError::Unavailable(_))),
        "a read that fails may not the next time"
    );

    let later = &writer.manifest().files[2].name;
    std::fs::remove_file(directory.path().join(later)).expect("the last era goes away");
    let (source, _) = counted(directory.path(), None);
    assert!(matching(&source, &query, 300, BUDGET).await.is_ok());
    assert!(matches!(
        matching(&source, &query, usize::MAX, BUDGET).await,
        Err(SourceError::Unavailable(_))
    ));
}

/// What a query leaves out is vouched for by the files' ends, so files that
/// do not follow one another answer none that spans both.
#[tokio::test]
async fn files_of_two_chains_answer_no_query_across_them() {
    let one = tempfile::tempdir().expect("directory");
    let mut manifest = {
        corpus(one.path());
        leani_retro_bal::Manifest::read_logs(one.path())
            .expect("manifest")
            .expect("a manifest")
    };
    let other = tempfile::tempdir().expect("directory");
    let mut writer = LogsWriter::open(other.path(), "mainnet", 1).expect("writer");
    writer
        .push(&LogBlock {
            number: BLOCKS_PER_ERA,
            hash: hash(BLOCKS_PER_ERA),
            parent_hash: hash(1),
            timestamp: 1,
            state_root: BlockHash::ZERO,
            logs: logs(BLOCKS_PER_ERA),
        })
        .expect("push");
    writer.flush().expect("flush");
    manifest.files[1] = writer.manifest().files[0].clone();
    let directories = [one.path().to_owned(), other.path().to_owned()];
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest,
        one.path().to_owned(),
        Box::new(move |name| {
            let file = (directories.iter()).find_map(|at| std::fs::File::open(at.join(name)).ok());
            let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(file.ok_or(std::io::ErrorKind::NotFound)?);
            Ok(file)
        }),
        1,
    )
    .expect("source");
    let scope = FilterScope {
        addresses: vec![TOKEN],
        ..FilterScope::default()
    };
    let query = |from, to| request(from, to, scope.clone());
    for (from, to) in [
        (BLOCKS_PER_ERA, BLOCKS_PER_ERA),
        (FIRST, BLOCKS_PER_ERA - 1),
    ] {
        let answered = matching(&source, &query(from, to), usize::MAX, BUDGET).await;
        assert!(!logs_of(&answered.expect("one file's")).is_empty());
    }
    let across = matching(&source, &query(FIRST, BLOCKS_PER_ERA), usize::MAX, BUDGET).await;
    assert!(
        matches!(&across, Err(SourceError::CorruptFrame(reason)) if reason.contains("does not follow")),
        "{across:?}"
    );
}

/// A corpus may list any block a number names.
#[tokio::test]
async fn a_query_may_end_at_the_last_block_of_all() {
    let directory = tempfile::tempdir().expect("directory");
    corpus(directory.path());
    let mut manifest = leani_retro_bal::Manifest::read_logs(directory.path())
        .expect("manifest")
        .expect("a manifest");
    manifest.files[1].last_block = u64::MAX;
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest,
        directory.path().to_owned(),
        Box::new(|_| Err(std::io::ErrorKind::NotFound.into())),
        1,
    )
    .expect("source");
    let query = request(
        LAST,
        u64::MAX,
        FilterScope {
            addresses: vec![TOKEN],
            ..FilterScope::default()
        },
    );
    assert_eq!(source.plan(&query).await.expect("plan").chunks.len(), 1);
}

/// The writer refuses a block that does not continue the one before it,
/// and one with two logs at one log index, whatever their emitters.
#[test]
fn a_logs_writer_refuses_a_broken_link_and_a_repeated_log_index() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let block = |number: u64, parent_hash: BlockHash, logs: Vec<Log>| LogBlock {
        number,
        hash: hash(number),
        parent_hash,
        timestamp: 1_700_000_000 + number,
        state_root: BlockHash::ZERO,
        logs,
    };
    writer
        .push(&block(1, hash(0), logs(1)))
        .expect("the first block");
    assert!(
        writer.push(&block(2, hash(7), logs(2))).is_err(),
        "a parent that is not the block before"
    );
    // Block 5's logs: the token's transfer at index 0, the pool's swap at 1.
    let mut repeated = logs(5);
    repeated[1].log_index = 0;
    assert!(
        writer.push(&block(2, hash(1), repeated)).is_err(),
        "two emitters' logs at one index"
    );
    writer
        .push(&block(2, hash(1), logs(2)))
        .expect("the block that continues");
}

/// A logs corpus goes on at the block a state resumes from as one written
/// in one go: its partial era is read back as far as the block before, the
/// file past that block goes, and a corpus that ends before it refuses.
#[test]
fn a_logs_corpus_goes_on_where_its_state_resumes() {
    let block = |number: u64| LogBlock {
        number,
        hash: hash(number),
        parent_hash: hash(number - 1),
        timestamp: 1_700_000_000 + number,
        state_root: BlockHash::ZERO,
        logs: logs(number),
    };
    let (first, last) = (BLOCKS_PER_ERA, 2 * BLOCKS_PER_ERA - 1);
    let whole = tempfile::tempdir().expect("tempdir");
    let mut writer = LogsWriter::open(whole.path(), "mainnet", 1).expect("writer");
    for number in first..=last {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    let expected = writer.manifest().files.clone();

    // What a run left whose logs went past its state's last commit: its
    // era and the start of the next.
    let resumed = tempfile::tempdir().expect("tempdir");
    let mut writer = LogsWriter::open(resumed.path(), "mainnet", 1).expect("writer");
    for number in first..=last + 10 {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    assert!(
        LogsWriter::open_at(resumed.path(), "mainnet", 1, last + 20).is_err(),
        "the logs end before the block the state resumes at"
    );
    let mut writer =
        LogsWriter::open_at(resumed.path(), "mainnet", 1, first + 200).expect("resume");
    for number in first + 200..=last {
        writer.push(&block(number)).expect("push");
    }
    writer.flush().expect("flush");
    assert_eq!(writer.manifest().files, expected);
    let names = |directory: &std::path::Path| {
        let mut names: Vec<String> = std::fs::read_dir(directory)
            .expect("read")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        names.sort();
        names
    };
    assert_eq!(
        names(resumed.path()),
        names(whole.path()),
        "the file past it went"
    );
}
