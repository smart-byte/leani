//! A logs corpus written block by block answers log requests that name
//! their emitters through the history source.

use futures::TryStreamExt as _;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId,
    FilterScope, Finality, Log, LogFieldSet, Material, SourceId, TopicFilter, TransactionHash,
};
use leani_retro_bal::{BLOCKS_PER_ERA, LogBlock, LogsSource, LogsWriter};
use leani_source_api::{
    DataRequest, FieldProjection, FilterSet, HistorySource as _, SourceBudget, VerificationPolicy,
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

async fn frames(source: &LogsSource, request: &DataRequest) -> Vec<BlockFrame> {
    let plan = source.plan(request).await.expect("plan");
    let mut frames = Vec::new();
    for chunk in &plan.chunks {
        let budget = SourceBudget {
            max_input_bytes: 64 << 20,
            max_frame_bytes: 1 << 20,
            max_frames: 1_024,
            max_buffered_frames: 16,
            max_in_flight_requests: 1,
            temporary_disk_bytes: 1,
            max_resident_bytes: 64 << 20,
        };
        let stream = source
            .open(chunk, budget, CancellationToken::new())
            .await
            .expect("open");
        frames.extend(stream.try_collect::<Vec<_>>().await.expect("frames"));
    }
    frames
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
            matches!(result, Err(leani_source_api::SourceError::BudgetExceeded {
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
        Err(leani_source_api::SourceError::Cancelled)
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
    let sparse = DataRequest {
        sparse: true,
        ..transfers.clone()
    };
    assert!(source.plan(&sparse).await.is_err(), "a sparse request");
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

/// A file read through it counts the bytes it takes.
#[derive(Debug)]
struct Counted {
    file: std::fs::File,
    bytes: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl leani_retro_bal::RangeRead for Counted {
    fn size(&self) -> std::io::Result<u64> {
        leani_retro_bal::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        self.bytes
            .fetch_add(buffer.len() as u64, std::sync::atomic::Ordering::Relaxed);
        leani_retro_bal::RangeRead::read_exact_at(&self.file, buffer, offset)
    }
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
    let manifest = writer.manifest().clone();
    let bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (base, counter) = (directory.path().to_owned(), bytes.clone());
    let source = LogsSource::with_files(
        SourceId::new("logs").expect("id"),
        manifest,
        directory.path().to_owned(),
        Box::new(move |name| {
            let file: std::sync::Arc<dyn leani_retro_bal::RangeRead> =
                std::sync::Arc::new(Counted {
                    file: std::fs::File::open(base.join(name))?,
                    bytes: counter.clone(),
                });
            Ok(file)
        }),
        1,
    )
    .expect("source");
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
