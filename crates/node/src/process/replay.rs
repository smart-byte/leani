//! `leani archive generate corpus`: re-execute mainnet history from genesis on a flat state,
//! writing each block's regenerated access list to a corpus that a
//! `retro_bal` history source reads.

use std::{
    collections::{BTreeSet, VecDeque},
    fs,
    io::{BufRead as _, BufReader, BufWriter, Write as _},
    num::NonZeroUsize,
    ops::RangeInclusive,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicUsize, Ordering},
        mpsc::{Receiver, SyncSender, TryRecvError, sync_channel},
    },
    time::{Duration, Instant},
};

use alloy_primitives::B256;
use anyhow::{Context, Result, bail, ensure};
use futures::StreamExt as _;
use leani_primitives::{Address, BlockHash, BlockNumber, BlockRange};
use leani_retro_bal::{
    BLOCKS_PER_ERA, CorpusWriter, EraFile, LogBlock, LogsWriter, Manifest, RecordCache, RetroBlock,
};
use leani_source_erae::EraeSource;
use leani_state_replay::{
    Batch, BlockStats, ExecutedBlock, FlatState, OwnedSlots, Replay, ReplayError, UncheckedBlock,
    genesis_diffs, recover_senders,
};
use reth_primitives_traits::{RecoveredBlock, SealedBlock};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::Exit;

/// Blocks fetched, recovered and executed together.
const WINDOW_BLOCKS: u64 = 256;
/// Windows fetched, and windows recovered, ahead of execution.
const PREFETCH_WINDOWS: usize = 4;
/// Windows that download at once.
const FETCHES_IN_FLIGHT: usize = 3;
/// Blocks executed ahead of their checks and writes: enough to execute on
/// while the writes of an era's last block write the era's files.
const UNCHECKED_BLOCKS: usize = 2048;
/// Blocks checked at once on the pool, ahead of the one written next.
const CHECKS_IN_FLIGHT: usize = 8;
/// Blocks the execution's workers know at a time: the one that executes and
/// those after it, on which they start when it leaves them idle.
const ANNOUNCED_BLOCKS: usize = 3;
/// Accounts and slots a batch changes before it commits mid-era, which bounds
/// the memory a batch holds.
const MAX_BATCH_CHANGES: usize = 4_000_000;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

pub(super) struct ReplayOptions {
    pub state: PathBuf,
    pub corpus: PathBuf,
    /// A base a new state starts from instead of genesis.
    pub base: Option<PathBuf>,
    /// The newest finalized block when absent.
    pub to_block: Option<u64>,
    /// The hash `to_block` must have, which anchors the corpus at it.
    pub to_hash: Option<B256>,
    pub owners: Vec<String>,
    pub contracts: Vec<String>,
    pub erae_endpoint: Option<url::Url>,
    /// Where to write one line per executed block with what its whole
    /// access list held.
    pub stats: Option<PathBuf>,
    /// The logs corpus to write beside the corpus, from the receipts each
    /// block's execution checked against its header.
    pub logs: Option<PathBuf>,
    /// The locator to add each executed block's hash and its transactions'
    /// hashes to, sealed whenever the state commits.
    pub locator: Option<PathBuf>,
    pub repack: bool,
    /// Threads that recover senders and execute transactions, the available
    /// cores when `None`.
    pub threads: Option<NonZeroUsize>,
    /// The node configuration whose verified finality and execution P2P
    /// settings fetch the blocks the eraE mirror lacks.
    pub config: PathBuf,
    /// The chain the corpus holds: its execution rules, genesis, file names
    /// and eraE mirror.
    pub chain: std::sync::Arc<leani_chain::Chain>,
}

/// `state` without a trailing separator, and the directory next to it
/// that a base import fills: the finished state takes `state`'s place by a
/// rename, which needs both under one parent.
fn staged(state: &Path) -> Result<(PathBuf, PathBuf)> {
    let name = state
        .file_name()
        .with_context(|| format!("{} names no directory", state.display()))?;
    let mut importing = name.to_owned();
    importing.push(".importing");
    Ok((state.with_file_name(name), state.with_file_name(importing)))
}

/// Fill a new state at `state` from the base at `base`, and return the entry
/// that lists the base with its root in the `periods.json` next to it, as
/// [`import_state`] fills it. A state still at the base's head, which an
/// import left before the replay wrote a block, is kept; one at that height
/// on another branch is refused, as is a base of another chain than
/// `chain_id`.
fn import_base(base: &Path, state: &Path, chain_id: u64) -> Result<leani_retro_bal::ManifestBase> {
    let directory = base.parent().unwrap_or(Path::new("."));
    let name = base
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let periods = leani_archive::Periods::read(directory)?;
    let listed = periods
        .files
        .iter()
        .find(|file| file.name == name)
        .cloned()
        .with_context(|| format!("{} lists no base {name}", directory.display()))?;
    ensure!(
        periods.chain_id == chain_id,
        "{name} is a base of chain {}, not of chain {chain_id} the replay follows",
        periods.chain_id
    );
    ensure!(
        periods.checked.contains(&name),
        "{name} is listed without a checked state root: build it again with `leani archive generate base`"
    );
    let continued = leani_retro_bal::ManifestBase {
        name: name.clone(),
        last_block: listed.last_block,
        last_hash: listed.last_hash,
        content_root: listed
            .content_root
            .with_context(|| format!("{name} is listed without its content root"))?,
    };
    let base = leani_retro_bal::EraFile::open_local(
        directory,
        &listed,
        leani_retro_bal::Listing::Periods,
        periods.chain_id,
    )?;
    if state.exists() {
        let head = base.base_head()?;
        let at = leani_state_replay::Snapshot::head_of(state).context("read the state's head")?;
        ensure!(
            at.number == head.number && at.recent.back() == head.hashes.last(),
            "{} holds a state at block {} that is not the base's last block {}: continue it \
             without --base",
            state.display(),
            at.number,
            head.number
        );
        return Ok(continued);
    }
    import_state(&base, state, rayon::current_num_threads(), &|| false)?;
    Ok(continued)
}

/// Fill a new state at `state` with what `base` holds, which `threads`
/// threads read ahead, until `stopped` says so. The state fills a directory
/// beside it named after it, moved into place once whole. An import of the
/// same base that was interrupted goes on there; what one of another base
/// left is cleared, and a directory that holds no replay state is refused.
pub(super) fn import_state(
    base: &leani_retro_bal::EraFile,
    state: &Path,
    threads: usize,
    stopped: &(dyn Fn() -> bool + Sync),
) -> Result<()> {
    let head = base.base_head()?;
    let head = leani_state_replay::Head {
        number: head.number,
        recent: head.hashes.into_iter().collect(),
    };
    let (state, importing) = staged(state)?;
    let state = state.as_path();
    if importing.exists() {
        ensure!(
            leani_state_replay::FlatState::holds_state(&importing),
            "{} holds no replay state, so it is no interrupted import of {} to clear: move it \
             away",
            importing.display(),
            state.display()
        );
        // Its lock refuses an import another process still runs.
        let interrupted = leani_state_replay::FlatState::open(&importing)
            .with_context(|| format!("open the interrupted import {}", importing.display()))?;
        if interrupted.imported().as_ref() != Some(&head) {
            std::fs::remove_dir_all(&importing)
                .with_context(|| format!("remove {}", importing.display()))?;
        }
        drop(interrupted);
    }
    let started = Instant::now();
    let flat = leani_state_replay::FlatState::open(&importing)?;
    let import = flat.import(head)?;
    let whole = base.base_parts()?;
    let mut parts: Vec<_> = import
        .parts()
        .into_iter()
        .map(|part| (whole.keys(&part), part))
        .collect();
    info!(
        base = %base.path().display(),
        block = base.last_block(),
        parts = parts.len(),
        "importing the base"
    );
    // The largest go first, so that no thread ends long after the others.
    parts.sort_by_key(|(keys, _)| std::cmp::Reverse(*keys));
    let progress = ImportProgress {
        keys: parts.iter().map(|(keys, _)| keys).sum(),
        read: Mutex::new((Counts::default(), started)),
    };
    let writers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .min(IMPORT_WRITERS);
    let next = AtomicUsize::new(0);
    let failed = OnceLock::new();
    let stopped = || stopped() || failed.get().is_some();
    std::thread::scope(|scope| {
        for _ in 0..writers {
            scope.spawn(|| {
                while let Some((keys, part)) = parts.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let written = import
                        .part(part, *keys)
                        .map_err(Into::into)
                        .and_then(|into| {
                            let readers = threads.div_ceil(writers);
                            import_part(&whole, part, into, readers, &progress, &stopped)
                        });
                    if let Err(error) = written {
                        // The first one: the others end because of it.
                        let _ = failed.set(error);
                        return;
                    }
                }
            });
        }
    });
    if let Some(error) = failed.into_inner() {
        return Err(error);
    }
    let head = import.finish()?;
    let (read, _) = progress
        .read
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    drop(flat);
    std::fs::rename(&importing, state)
        .with_context(|| format!("move {} into place", importing.display()))?;
    info!(
        head = head.number,
        accounts = read.accounts,
        slots = read.slots,
        seconds = started.elapsed().as_secs(),
        "imported the base"
    );
    Ok(())
}

/// Threads that write an import's parts, each of which holds some 100 MB.
const IMPORT_WRITERS: usize = 16;

/// Keys a thread reads before it adds them to what an import has read.
const COUNTED_KEYS: u64 = 1 << 16;

#[derive(Default)]
struct Counts {
    keys: u64,
    accounts: u64,
    slots: u64,
}

struct ImportProgress {
    /// Keys of the parts to read.
    keys: u64,
    /// What all threads have read, and when that was last logged.
    read: Mutex<(Counts, Instant)>,
}

/// Read `part` of `base` into `into`.
fn import_part(
    base: &leani_retro_bal::BaseParts<'_>,
    part: &RangeInclusive<u8>,
    mut into: leani_state_replay::ImportPart<'_>,
    readers: usize,
    progress: &ImportProgress,
    stopped: &(dyn Fn() -> bool + Sync),
) -> Result<()> {
    let mut counts = Counts::default();
    base.read(part, readers, |item| -> Result<()> {
        ensure!(!stopped(), "the import was stopped");
        match item {
            leani_retro_bal::BaseItem::Code(hash, code) => {
                into.code(&hash, &code)?;
                counts.keys += 1;
            }
            leani_retro_bal::BaseItem::Record(record) => {
                let address: alloy_primitives::Address = record.address.0.into();
                let slots = record.storage.len() as u64;
                counts.slots += slots;
                counts.keys += slots;
                if let Some((balance, nonce, code_hash)) = record.account {
                    into.account(&address, balance, nonce, code_hash)?;
                    counts.accounts += 1;
                    counts.keys += u64::from(!balance.is_zero())
                        + u64::from(nonce > 0)
                        + u64::from(code_hash != alloy_primitives::KECCAK256_EMPTY);
                }
                for (slot, value) in &record.storage {
                    into.slot(&address, slot, value)?;
                }
            }
        }
        if counts.keys >= COUNTED_KEYS {
            progress.add(&counts);
            counts = Counts::default();
        }
        Ok(())
    })?;
    progress.add(&counts);
    into.finish()?;
    Ok(())
}

impl ImportProgress {
    fn add(&self, counts: &Counts) {
        let mut read = self.read.lock().unwrap_or_else(PoisonError::into_inner);
        let (all, logged) = &mut *read;
        all.keys += counts.keys;
        all.accounts += counts.accounts;
        all.slots += counts.slots;
        if logged.elapsed() >= PROGRESS_INTERVAL {
            info!(
                percent = (all.keys * 100 / self.keys.max(1)).min(99),
                accounts = all.accounts,
                slots = all.slots,
                "importing the base"
            );
            *logged = Instant::now();
        }
    }
}

/// The corpus at `corpus` a replay writes from `next_block` on: one that
/// continues the base it started from, when it did.
fn open_corpus(
    corpus: &Path,
    chain: &leani_chain::Chain,
    owners: &BTreeSet<Address>,
    contracts: &BTreeSet<Address>,
    next_block: u64,
    continued: Option<&leani_retro_bal::ManifestBase>,
) -> Result<CorpusWriter> {
    let network = super::erae_network(chain);
    match continued {
        Some(base) => {
            CorpusWriter::open_at_base(corpus, network, chain.chain_id, owners, contracts, base)
        }
        None => CorpusWriter::open(
            corpus,
            network,
            chain.chain_id,
            owners,
            contracts,
            next_block,
        ),
    }
    .context("open the corpus")
}

#[allow(clippy::too_many_lines)]
pub(super) async fn run(options: ReplayOptions) -> Result<Exit> {
    let owners = addresses("--owner", &options.owners)?;
    let contracts = addresses("--contract", &options.contracts)?;
    if let Some(owner) = owners
        .iter()
        .find(|owner| !leani_primitives::Preimages::can_attribute(**owner))
    {
        bail!(
            "--owner {owner} is too small a number to attribute slots to: mapping positions \
             hash the same word"
        );
    }
    let erae = EraeSource::new(super::erae_config_for(
        &options.chain,
        options.erae_endpoint.as_ref(),
    )?)?;
    let mut p2p = P2pBlocks {
        config: options.config.clone(),
        chain_id: options.chain.chain_id,
        anchored: None,
    };
    let (to_block, anchor) = target(options.to_block, options.to_hash, &mut p2p).await?;
    let spec = leani_chain::ethereum_chain_spec(&options.chain)?;
    let chain = spec.clone();
    let state = options.state.clone();
    // Recovering senders takes about half the time executing does.
    let threads = options
        .threads
        .or_else(|| std::thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);
    let recovering = (threads / 3).max(1);
    let executing = threads.saturating_sub(recovering).max(1);
    let (base, chain_id) = (options.base.clone(), options.chain.chain_id);
    let (continued, replay) = tokio::task::spawn_blocking(move || -> Result<_> {
        let continued =
            base.map(|base| import_base(&base, &state, chain_id).context("import the base"));
        let continued = continued.transpose()?;
        let replay = Replay::open(&state, chain, executing).context("open the replay state")?;
        Ok((continued, replay))
    })
    .await??;
    let head = replay.head()?;
    // A state at genesis starts the corpus at block 0, whose diffs are the
    // genesis allocation.
    let next_block = if head.number == 0 { 0 } else { head.number + 1 };
    if next_block > to_block {
        // The finalized block a run without --to-block names may lie before
        // what an earlier run reached: only a hash asked for anchors here.
        if let Some(anchor) = anchor.filter(|_| options.to_hash.is_some()) {
            let mut writer = open_corpus(
                &options.corpus,
                &options.chain,
                &owners,
                &contracts,
                next_block,
                continued.as_ref(),
            )?;
            anchor_end(&mut writer, anchor)?;
            info!(
                block = anchor.0,
                "anchored the corpus at --to-block, which the state had reached"
            );
        } else {
            info!(head = head.number, "the state is already past --to-block");
        }
        drop(replay);
        return repack(options.repack, options.state).await;
    }
    let mut writer = open_corpus(
        &options.corpus,
        &options.chain,
        &owners,
        &contracts,
        next_block,
        continued.as_ref(),
    )?;
    let mut owned =
        owned_slots(&options.corpus, &owners, &contracts, next_block).context("read the corpus")?;
    let block_stats = options
        .stats
        .as_deref()
        .map(|path| StatsWriter::open(path, next_block))
        .transpose()
        .context("open the statistics")?;
    let mut block_logs = options
        .logs
        .as_deref()
        .map(|directory| {
            LogsWriter::open_at(
                directory,
                super::erae_network(&options.chain),
                options.chain.chain_id,
                next_block,
            )
        })
        .transpose()
        .context("open the logs corpus")?;
    if head.number > 0
        && writer.next_block().is_none()
        && continued.as_ref().map(|base| base.last_block) != Some(head.number)
    {
        bail!(
            "the state has executed through block {} but the corpus holds no block: replay into \
             the corpus this state wrote, or start a new state",
            head.number
        );
    }
    if head.number == 0 {
        let genesis = spec.genesis_header().clone();
        let diffs = genesis_diffs(&spec);
        writer.push(&RetroBlock {
            number: 0,
            hash: BlockHash::from(head.hash()),
            parent_hash: BlockHash::ZERO,
            timestamp: genesis.timestamp,
            state_root: BlockHash::from(genesis.state_root),
            diffs: match &mut owned {
                Some(owned) => owned.keep(diffs)?,
                None => diffs,
            },
        })?;
        if let Some(logs) = &mut block_logs {
            logs.push(&LogBlock {
                number: 0,
                hash: BlockHash::from(head.hash()),
                parent_hash: BlockHash::ZERO,
                timestamp: genesis.timestamp,
                state_root: BlockHash::ZERO,
                logs: Vec::new(),
            })?;
        }
    }
    let outputs = Outputs {
        corpus: writer,
        stats: block_stats,
        logs: block_logs,
        locator: options.locator.clone(),
        located: if head.number == 0 {
            vec![(0, head.hash(), Vec::new())]
        } else {
            Vec::new()
        },
        owned,
        anchor,
    };
    let first = head.number + 1;
    let (head, blocks, elapsed, stages) =
        pipeline(erae, p2p, replay, outputs, first, to_block, recovering).await?;
    stages.report(head, blocks, elapsed);
    repack(options.repack, options.state).await
}

/// Fetch blocks `first..=to_block`, recover their senders and execute them,
/// each stage working ahead of the next.
async fn pipeline(
    erae: EraeSource,
    p2p: P2pBlocks,
    replay: Replay,
    outputs: Outputs,
    first: u64,
    to_block: u64,
    recovering: usize,
) -> Result<(u64, u64, Duration, Stages)> {
    let (fetched, to_recover) = tokio::sync::mpsc::channel(PREFETCH_WINDOWS);
    let (recovered, received) = tokio::sync::mpsc::channel(PREFETCH_WINDOWS);
    let cancellation = CancellationToken::new();
    let fetch = tokio::spawn(fetch_windows(
        erae,
        p2p,
        first,
        to_block,
        fetched,
        cancellation.clone(),
    ));
    let recover = tokio::spawn(recover_windows(to_recover, recovered, recovering));
    let (unchecked, to_check) = sync_channel(UNCHECKED_BLOCKS);
    let written = Arc::new(Mutex::new(Stages::default()));
    let write = {
        let written = written.clone();
        tokio::task::spawn_blocking(move || check_and_write(outputs, &to_check, &written))
    };
    let executed = tokio::task::spawn_blocking(move || {
        execute(&replay, received, &unchecked, &written, to_block)
    })
    .await?;
    cancellation.cancel();
    let fetched = fetch.await?;
    let recovered = recover.await?;
    // A block that fails its check stops the execution after it, whose
    // error then only says so.
    write.await??;
    let executed = executed?;
    fetched?;
    recovered?;
    Ok(executed)
}

async fn repack(requested: bool, state: PathBuf) -> Result<Exit> {
    if requested {
        let (before, after) = tokio::task::spawn_blocking(move || FlatState::repack(&state))
            .await?
            .context("repack the state")?;
        info!(before, after, "repacked the state");
    }
    Ok(Exit::Success)
}

type Window = Result<Vec<SealedBlock<reth_ethereum_primitives::Block>>>;
type Recovered = Result<Vec<RecoveredBlock<reth_ethereum_primitives::Block>>>;

/// Recover the senders of each fetched window on `threads` threads while
/// earlier windows execute.
async fn recover_windows(
    mut fetched: tokio::sync::mpsc::Receiver<Window>,
    recovered: tokio::sync::mpsc::Sender<Recovered>,
    threads: usize,
) -> Result<()> {
    while let Some(window) = fetched.recv().await {
        let window = match window {
            Ok(blocks) => tokio::task::spawn_blocking(move || recover_senders(blocks, threads))
                .await?
                .map_err(anyhow::Error::from),
            Err(error) => Err(error),
        };
        let failed = window.is_err();
        if recovered.send(window).await.is_err() || failed {
            break;
        }
    }
    Ok(())
}

/// How long the replay keeps asking a mirror that does not answer before it
/// stops: a replay runs for days, a mirror's outage rarely for an hour.
const FETCH_PATIENCE: Duration = Duration::from_hours(1);

/// Run `fetch` again while its source is unavailable, waiting between tries
/// from a second up to a minute, for `patience` at most or until
/// `cancellation`. Any other outcome returns at once.
async fn patiently<T, F>(
    patience: Duration,
    cancellation: &CancellationToken,
    mut fetch: impl FnMut() -> F,
) -> Result<T, leani_source_api::SourceError>
where
    F: Future<Output = Result<T, leani_source_api::SourceError>>,
{
    let started = tokio::time::Instant::now();
    let mut pause = Duration::from_secs(1);
    loop {
        match fetch().await {
            Err(leani_source_api::SourceError::Unavailable(reason))
                if started.elapsed() < patience && !cancellation.is_cancelled() =>
            {
                warn!(
                    reason,
                    seconds = pause.as_secs(),
                    "the source is unavailable: trying again"
                );
                tokio::select! {
                    () = tokio::time::sleep(pause) => {}
                    () = cancellation.cancelled() => {}
                }
                pause = (pause * 2).min(Duration::from_mins(1));
            }
            outcome => return outcome,
        }
    }
}

const FETCH_BUDGET: leani_source_api::SourceBudget = leani_source_api::SourceBudget {
    // Covers the 32-byte hash of every block from the first P2P block to the
    // finalized anchor that proves it.
    max_input_bytes: 4 << 30,
    max_frame_bytes: 64 << 20,
    max_frames: BLOCKS_PER_ERA,
    max_buffered_frames: 64,
    max_in_flight_requests: 4,
    temporary_disk_bytes: 1,
    max_resident_bytes: 512 << 20,
};

/// Fetch verified blocks window by window, each inside one eraE object,
/// and every block after the last the eraE mirror holds over execution P2P.
async fn fetch_windows(
    erae: EraeSource,
    mut p2p: P2pBlocks,
    first: u64,
    last: u64,
    windows: tokio::sync::mpsc::Sender<Window>,
    cancellation: CancellationToken,
) -> Result<()> {
    let mut ranges = Vec::new();
    let mut next = first;
    while next <= last {
        let era_end = (next / BLOCKS_PER_ERA + 1) * BLOCKS_PER_ERA - 1;
        let end = last.min(era_end).min(next + WINDOW_BLOCKS - 1);
        ranges.push(BlockRange::new(BlockNumber(next), BlockNumber(end))?);
        next = end + 1;
    }
    // One window's requests leave the link idle between them, so several
    // windows download at once, and arrive in order.
    let mut fetched = futures::stream::iter(ranges)
        .map(|range| {
            let (erae, cancellation) = (&erae, &cancellation);
            async move {
                let blocks = patiently(FETCH_PATIENCE, cancellation, || {
                    erae.execution_blocks(range, FETCH_BUDGET, cancellation)
                })
                .await;
                (range, blocks)
            }
        })
        .buffered(FETCHES_IN_FLIGHT);
    while let Some((range, blocks)) = fetched.next().await {
        let window = match blocks {
            Ok(blocks) => Ok(blocks.into_iter().map(SealedBlock::seal_slow).collect()),
            Err(leani_source_api::SourceError::MissingRange(_)) => {
                drop(fetched);
                let from = range.start().0;
                info!(
                    block = from,
                    "the eraE mirror ends: fetching the rest over P2P"
                );
                if let Err(error) = p2p.forward(from, last, &windows, &cancellation).await {
                    let _ = windows.send(Err(error)).await;
                }
                return Ok(());
            }
            Err(error) => Err(error.into()),
        };
        let failed = window.is_err();
        if windows.send(window).await.is_err() || failed {
            return Ok(());
        }
    }
    Ok(())
}

/// Blocks over execution P2P, whose header chain is proven backwards from a
/// finalized execution block that the configuration's verified finality
/// names.
struct P2pBlocks {
    config: PathBuf,
    /// The chain the corpus holds, which the configuration must follow.
    chain_id: u64,
    anchored: Option<(crate::config::Config, leani_source_p2p::P2pHistoryAnchor)>,
}

impl P2pBlocks {
    /// The configuration and the newest finalized execution block, resolved
    /// once.
    async fn anchored(
        &mut self,
    ) -> Result<&(crate::config::Config, leani_source_p2p::P2pHistoryAnchor)> {
        if self.anchored.is_none() {
            let config = crate::config::Config::load(&self.config).with_context(|| {
                format!(
                    "blocks the eraE mirror lacks come over execution P2P, anchored by the \
                     verified finality of the node configuration {}",
                    self.config.display()
                )
            })?;
            anyhow::ensure!(
                config.chain.chain_id == self.chain_id,
                "the node configuration {} follows chain {}, not the corpus's chain {}",
                self.config.display(),
                config.chain.chain_id,
                self.chain_id
            );
            let anchor = super::verified_p2p_history_anchor(&config).await?;
            info!(
                finalized = anchor.block.number.0,
                "verified the finalized execution block"
            );
            self.anchored = Some((config, anchor));
        }
        Ok(self.anchored.as_ref().expect("resolved above"))
    }

    /// Send blocks `first..=last` to `windows`, one window per fetched chunk.
    async fn forward(
        &mut self,
        first: u64,
        last: u64,
        windows: &tokio::sync::mpsc::Sender<Window>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let (config, anchor) = self.anchored().await?;
        if anchor.block.number.0 < last {
            bail!(
                "block {last} is not finalized yet: the newest finalized block is {}",
                anchor.block.number.0
            );
        }
        let persistent = super::execution_p2p_source(
            config,
            leani_source_api::NetworkTelemetry::default(),
            None,
        )?;
        let history = leani_source_p2p::RethP2pHistorySource::from_persistent_source(
            persistent.as_ref().clone(),
            BlockRange::new(BlockNumber(first), anchor.block.number)?,
            anchor.clone(),
        )?;
        let mut batches = history
            .execution_blocks(
                BlockRange::new(BlockNumber(first), BlockNumber(last))?,
                FETCH_BUDGET,
                cancellation.clone(),
            )
            .await?;
        while let Some(batch) = batches.next().await {
            let window = batch?.into_iter().map(SealedBlock::seal_slow).collect();
            if windows.send(Ok(window)).await.is_err() {
                break;
            }
        }
        Ok(())
    }
}

/// The parsed addresses `values` of the CLI option `option` names.
fn addresses(option: &str, values: &[String]) -> Result<BTreeSet<Address>> {
    values
        .iter()
        .map(|value| {
            value
                .parse::<alloy_primitives::Address>()
                .map(|address| Address::new(address.into_array()))
                .with_context(|| format!("{option} {value:?} is not an address"))
        })
        .collect()
}

/// What a corpus that keeps `owners` and `contracts` keeps, with the slots
/// it kept for the owners before `next_block`, which their later writes
/// keep; `None` for a corpus that keeps everything.
fn owned_slots(
    corpus: &Path,
    owners: &BTreeSet<Address>,
    contracts: &BTreeSet<Address>,
    next_block: u64,
) -> Result<Option<OwnedSlots>> {
    if owners.is_empty() && contracts.is_empty() {
        return Ok(None);
    }
    let mut owned = OwnedSlots::new(owners.clone(), contracts.clone());
    let Some(manifest) = Manifest::read(corpus)? else {
        return Ok(Some(owned));
    };
    let filter_chunks = RecordCache::new(1 << 20);
    for file in manifest
        .files
        .iter()
        .filter(|file| file.first_block < next_block)
    {
        let era = EraFile::open(&corpus.join(&file.name), &file.root)?;
        let mut holds_an_owner = false;
        for owner in owners {
            if era.may_contain(owner, &filter_chunks)? {
                holds_an_owner = true;
                break;
            }
        }
        if !holds_an_owner {
            continue;
        }
        for block in era.read_blocks(usize::MAX)? {
            if block.number < next_block {
                owned.learn(&block.diffs)?;
            }
        }
    }
    Ok(Some(owned))
}

/// What a replay writes besides its state.
struct Outputs {
    corpus: CorpusWriter,
    stats: Option<StatsWriter>,
    logs: Option<LogsWriter>,
    locator: Option<PathBuf>,
    /// Blocks no execution writes, for the locator: genesis.
    located: Vec<(u64, B256, Vec<B256>)>,
    owned: Option<OwnedSlots>,
    /// The block and hash the run must end at, checked independently of the
    /// blocks fetched.
    anchor: Option<(u64, B256)>,
}

/// Where a replay's time goes: waiting for blocks fetched with their senders
/// recovered, executing them, of which looking up the state's keys, and
/// committing the state, which waits for the thread that meanwhile checks
/// each block against its header, keeps what concerns the owners and
/// contracts, and writes the corpus and the statistics. Of the transactions
/// executed, `reused` took their result from an execution ahead of their
/// turn.
#[derive(Clone, Copy, Debug, Default)]
struct Stages {
    wait: Duration,
    execute: Duration,
    transactions: u64,
    reused: u64,
    /// Waiting for a transaction that a worker was executing.
    ahead: Duration,
    /// Executing transactions whose result no worker gave.
    in_order: Duration,
    /// Transactions whose result the execution waited for.
    waits: u64,
    /// How often workers executed the transactions whose result the
    /// execution took.
    speculated: u64,
    lookups: u64,
    lookup: Duration,
    check: Duration,
    keep: Duration,
    corpus: Duration,
    stats: Duration,
    commit: Duration,
}

impl Stages {
    fn report(&self, head: u64, blocks: u64, elapsed: Duration) {
        info!(
            head,
            blocks,
            seconds = elapsed.as_secs(),
            wait_ms = self.wait.as_millis(),
            execute_ms = self.execute.as_millis(),
            transactions = self.transactions,
            reused = self.reused,
            ahead_ms = self.ahead.as_millis(),
            in_order_ms = self.in_order.as_millis(),
            waits = self.waits,
            speculated = self.speculated,
            lookups = self.lookups,
            lookup_ms = self.lookup.as_millis(),
            check_ms = self.check.as_millis(),
            keep_ms = self.keep.as_millis(),
            corpus_ms = self.corpus.as_millis(),
            stats_ms = self.stats.as_millis(),
            commit_ms = self.commit.as_millis(),
            "replayed and wrote the corpus"
        );
    }

    /// Log the stages since the last progress line, with the rates since
    /// the replay began `elapsed` ago.
    fn progress(&self, block: u64, blocks: u64, gas: u64, elapsed: Duration) {
        let milliseconds = elapsed.as_millis().max(1);
        info!(
            block,
            blocks_per_second = u128::from(blocks) * 1_000 / milliseconds,
            mgas_per_second = u128::from(gas) / milliseconds / 1_000,
            wait_ms = self.wait.as_millis(),
            execute_ms = self.execute.as_millis(),
            transactions = self.transactions,
            reused = self.reused,
            ahead_ms = self.ahead.as_millis(),
            in_order_ms = self.in_order.as_millis(),
            waits = self.waits,
            speculated = self.speculated,
            lookups = self.lookups,
            lookup_ms = self.lookup.as_millis(),
            check_ms = self.check.as_millis(),
            keep_ms = self.keep.as_millis(),
            corpus_ms = self.corpus.as_millis(),
            stats_ms = self.stats.as_millis(),
            commit_ms = self.commit.as_millis(),
            "replaying"
        );
    }

    fn add(&mut self, other: &Self) {
        self.wait += other.wait;
        self.execute += other.execute;
        self.transactions += other.transactions;
        self.reused += other.reused;
        self.ahead += other.ahead;
        self.in_order += other.in_order;
        self.waits += other.waits;
        self.speculated += other.speculated;
        self.lookups += other.lookups;
        self.lookup += other.lookup;
        self.check += other.check;
        self.keep += other.keep;
        self.corpus += other.corpus;
        self.stats += other.stats;
        self.commit += other.commit;
    }
}

/// What the executing thread hands to the one that checks and writes.
enum Executed {
    Block(
        Box<(
            RecoveredBlock<reth_ethereum_primitives::Block>,
            UncheckedBlock,
        )>,
    ),
    /// Write what the corpus and the statistics hold of the blocks so far,
    /// then say so.
    Flush(SyncSender<()>),
}

/// Execute every window in order, committing the state where the corpus
/// has just written a file, so a restart resumes at a block both hold.
/// Each block goes to `unchecked` once executed; `written` holds the time
/// its checks and writes took since the last look.
fn execute(
    replay: &Replay,
    mut windows: tokio::sync::mpsc::Receiver<Recovered>,
    unchecked: &SyncSender<Executed>,
    written: &Mutex<Stages>,
    to_block: u64,
) -> Result<(u64, u64, Duration, Stages)> {
    let started = Instant::now();
    let mut progress = Instant::now();
    let mut batch = replay.batch()?;
    let mut flushing = Flushing::default();
    let mut executed_blocks = 0_u64;
    let mut gas = 0_u64;
    let (mut total, mut stages) = (Stages::default(), Stages::default());
    loop {
        let timer = Instant::now();
        let Some(window) = windows.blocking_recv() else {
            break;
        };
        stages.wait += timer.elapsed();
        let mut blocks = VecDeque::from(window?);
        // Blocks at the front that the batch has announced. Nothing is
        // announced past a block that ends an era, where the batch commits.
        let mut announced = 0_usize;
        let mut commits = false;
        loop {
            while announced < ANNOUNCED_BLOCKS
                && !commits
                && let Some(next) = blocks.get(announced)
            {
                batch.announce(next)?;
                let number = next.header().number;
                commits = number % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1 || number == to_block;
                announced += 1;
            }
            let Some(block) = blocks.pop_front() else {
                break;
            };
            announced = announced.saturating_sub(1);
            let timer = Instant::now();
            let (lookups, lookup) = batch.lookups();
            let before = batch.ahead();
            let executed = batch.execute_unchecked(&block)?;
            stages.execute += timer.elapsed();
            stages.transactions += block.body().transactions.len() as u64;
            let ahead = batch.ahead();
            stages.reused += ahead.reused - before.reused;
            stages.ahead += ahead.waited.saturating_sub(before.waited);
            stages.in_order += ahead.in_order.saturating_sub(before.in_order);
            stages.waits += ahead.waits - before.waits;
            stages.speculated += ahead.executions - before.executions;
            let (after, looked) = batch.lookups();
            stages.lookups += after - lookups;
            stages.lookup += looked.saturating_sub(lookup);
            gas += block.header().gas_used;
            let number = block.header().number;
            unchecked
                .send(Executed::Block(Box::new((block, executed))))
                .map_err(|_| stopped())?;
            executed_blocks += 1;
            flushing.poll(replay)?;
            // The corpus and the statistics write before the state's commit
            // lasts: after a crash they hold blocks the state lacks, which
            // they cut back. Every block of the batch has then passed its
            // check. Until then the commit is pending, and the next batch
            // executes on it.
            let ends_era = number % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1;
            if ends_era || number == to_block || batch.changes() > MAX_BATCH_CHANGES {
                let timer = Instant::now();
                batch = commit(replay, batch, unchecked, &mut flushing, number == to_block)?;
                (announced, commits) = (0, false);
                stages.commit += timer.elapsed();
            }
            if progress.elapsed() >= PROGRESS_INTERVAL {
                let behind =
                    std::mem::take(&mut *written.lock().unwrap_or_else(PoisonError::into_inner));
                stages.add(&behind);
                stages.progress(number, executed_blocks, gas, started.elapsed());
                total.add(&stages);
                stages = Stages::default();
                progress = Instant::now();
            }
        }
    }
    flushing.release(replay)?;
    total.add(&stages);
    total.add(&written.lock().unwrap_or_else(PoisonError::into_inner));
    let head = replay.head()?;
    if head.number != to_block {
        bail!(
            "the replay stopped at block {} before block {to_block}",
            head.number
        );
    }
    Ok((head.number, executed_blocks, started.elapsed(), total))
}

/// The thread that checks and writes stopped: its error says why.
fn stopped() -> anyhow::Error {
    anyhow::anyhow!("the replay's checks or writes failed")
}

/// The corpus flush the state's pending commit waits for, which then
/// becomes the state's.
#[derive(Default)]
struct Flushing(Option<Receiver<()>>);

impl Flushing {
    /// Release the pending commit if its flush is done, without waiting.
    fn poll(&mut self, replay: &Replay) -> Result<()> {
        match self.0.as_ref().map(Receiver::try_recv) {
            Some(Ok(())) => {
                self.0 = None;
                Ok(replay.release()?)
            }
            Some(Err(TryRecvError::Disconnected)) => Err(stopped()),
            Some(Err(TryRecvError::Empty)) | None => Ok(()),
        }
    }

    /// Wait for the flush, then release the pending commit.
    fn release(&mut self, replay: &Replay) -> Result<()> {
        if let Some(done) = self.0.take() {
            done.recv().map_err(|_| stopped())?;
            replay.release()?;
        }
        Ok(())
    }
}

/// Commit `batch` behind the corpus flush that goes to `unchecked`: at the
/// run's `last` block once the flush is done, else pending, for the next
/// batch to execute on while the corpus writes. Returns that next batch.
fn commit<'a>(
    replay: &'a Replay,
    batch: Batch<'a>,
    unchecked: &SyncSender<Executed>,
    flushing: &mut Flushing,
    last: bool,
) -> Result<Batch<'a>> {
    flushing.release(replay)?;
    let (flushed, done) = sync_channel(1);
    unchecked
        .send(Executed::Flush(flushed))
        .map_err(|_| stopped())?;
    if last {
        done.recv().map_err(|_| stopped())?;
        batch.commit()?;
    } else {
        batch.commit_pending()?;
        flushing.0 = Some(done);
    }
    Ok(replay.batch()?)
}

/// A block on its way from its check to its writes: the block, its check's
/// outcome, and the time the check took.
type Checked = (
    RecoveredBlock<reth_ethereum_primitives::Block>,
    Result<ExecutedBlock, ReplayError>,
    Duration,
);

/// Check each executed block against its header, keep what concerns the
/// owners and contracts, and write the corpus and the statistics, in order,
/// until the executing thread is done. `written` takes the time each step
/// took.
fn check_and_write(
    mut outputs: Outputs,
    executed: &Receiver<Executed>,
    written: &Mutex<Stages>,
) -> Result<()> {
    let locator = outputs.locator.as_deref().map(leani_archive::Locator::open);
    let mut adding = locator
        .as_ref()
        .map(|locator| locator.adding(super::archive::LOCATOR_RUN_BYTES))
        .transpose()?;
    if let Some(adding) = &mut adding {
        adding.add(&std::mem::take(&mut outputs.located))?;
    }
    let report = |stages: &Stages| {
        written
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .add(stages);
    };
    // A check reads no state: the next blocks' checks run on the pool while
    // the ones before them are written here.
    let mut checking = VecDeque::with_capacity(CHECKS_IN_FLIGHT);
    for executed in executed {
        let mut stages = Stages::default();
        match executed {
            Executed::Block(executed) => {
                let (block, unchecked) = *executed;
                let (checked, done) = sync_channel(1);
                rayon::spawn(move || {
                    let timer = Instant::now();
                    let executed = unchecked.check(&block);
                    // The writing thread may have failed meanwhile.
                    let _ = checked.send((block, executed, timer.elapsed()));
                });
                checking.push_back(done);
                if checking.len() == CHECKS_IN_FLIGHT
                    && let Some(done) = checking.pop_front()
                {
                    stages = write_checked(&mut outputs, adding.as_mut(), &done)?;
                }
            }
            Executed::Flush(flushed) => {
                while let Some(done) = checking.pop_front() {
                    report(&write_checked(&mut outputs, adding.as_mut(), &done)?);
                }
                let timer = Instant::now();
                outputs.corpus.flush()?;
                if let Some(logs) = &mut outputs.logs {
                    logs.flush()?;
                }
                if let Some(adding) = &mut adding {
                    adding.seal()?;
                }
                stages.corpus = timer.elapsed();
                if let Some(stats) = &mut outputs.stats {
                    let timer = Instant::now();
                    stats.flush()?;
                    stages.stats = timer.elapsed();
                }
                // The executing thread may have failed meanwhile.
                let _ = flushed.send(());
            }
        }
        report(&stages);
    }
    while let Some(done) = checking.pop_front() {
        report(&write_checked(&mut outputs, adding.as_mut(), &done)?);
    }
    // Genesis alone executes no block that would write its file.
    outputs.corpus.flush()?;
    if let Some(logs) = &mut outputs.logs {
        logs.flush()?;
    }
    if let Some(adding) = adding {
        adding.finish()?;
    }
    if let Some(stats) = &mut outputs.stats {
        stats.flush()?;
    }
    if let Some((block, hash)) = outputs.anchor
        && outputs.corpus.next_block() == Some(block + 1)
    {
        outputs.corpus.anchor(block, BlockHash::from(hash))?;
    }
    Ok(())
}

/// Write the next block once `done` hands it over checked: what concerns
/// the owners and contracts to the corpus, and its statistics, logs and
/// transactions. Returns the time its check and each write took.
fn write_checked(
    outputs: &mut Outputs,
    adding: Option<&mut leani_archive::Adding<'_>>,
    done: &Receiver<Checked>,
) -> Result<Stages> {
    let (block, executed, check) = done.recv().context("a block's check panicked")?;
    check_anchor(block.header().number, block.hash(), outputs.anchor)?;
    let executed = executed?;
    let mut stages = Stages {
        check,
        ..Stages::default()
    };
    let timer = Instant::now();
    let diffs = match &mut outputs.owned {
        Some(owned) => owned.keep(executed.diffs)?,
        None => executed.diffs,
    };
    stages.keep = timer.elapsed();
    if let Some(stats) = &mut outputs.stats {
        let timer = Instant::now();
        stats.push(executed.number, block.header().timestamp, &executed.stats)?;
        stages.stats = timer.elapsed();
    }
    let timer = Instant::now();
    let retro = RetroBlock {
        number: executed.number,
        hash: BlockHash::from(executed.hash),
        parent_hash: BlockHash::from(block.header().parent_hash),
        timestamp: block.header().timestamp,
        state_root: BlockHash::from(executed.state_root),
        diffs,
    };
    let logged = outputs.logs.as_mut().map(|logs| {
        let block = LogBlock {
            number: executed.number,
            hash: BlockHash::from(executed.hash),
            parent_hash: BlockHash::from(block.header().parent_hash),
            timestamp: block.header().timestamp,
            state_root: BlockHash::ZERO,
            logs: executed.logs,
        };
        (logs, block)
    });
    // An era's last block writes the era's file in both, which takes seconds.
    let (corpus, logs) = rayon::join(
        || outputs.corpus.push(&retro),
        || logged.map(|(logs, block)| logs.push(&block)).transpose(),
    );
    corpus?;
    logs?;
    if let Some(adding) = adding {
        let transactions = block
            .body()
            .transactions
            .iter()
            .map(|transaction| *transaction.tx_hash())
            .collect();
        adding.add(&[(executed.number, executed.hash, transactions)])?;
    }
    stages.corpus = timer.elapsed();
    Ok(stages)
}

/// The last block a run executes and the anchor it ends on: `to_block` with
/// `to_hash`, which leaves the run unanchored without one, or else the newest
/// finalized block the verified light client names.
async fn target(
    to_block: Option<u64>,
    to_hash: Option<B256>,
    p2p: &mut P2pBlocks,
) -> Result<(u64, Option<(u64, B256)>)> {
    if let Some(block) = to_block {
        return Ok((block, to_hash.map(|hash| (block, hash))));
    }
    let anchored = &p2p.anchored().await?.1.block;
    let number = anchored.number.0;
    Ok((
        number,
        Some((number, B256::from(*anchored.hash.as_array()))),
    ))
}

/// Refuse block `number` of hash `hash` when `anchor` names another hash
/// for it: blocks that descend from each other up to an anchor are that
/// chain's, and a fetch of another branch's stops before it is written.
/// Anchor the corpus `writer` writes at `block`, which must be its last
/// block, with `hash`, which must be that block's.
fn anchor_end(writer: &mut CorpusWriter, (block, hash): (u64, B256)) -> Result<()> {
    ensure!(
        writer.next_block() == Some(block + 1),
        "the corpus does not end at --to-block {block}, so --to-hash cannot anchor it there"
    );
    writer.anchor(block, BlockHash::from(hash))?;
    Ok(())
}

fn check_anchor(number: u64, hash: B256, anchor: Option<(u64, B256)>) -> Result<()> {
    if let Some((block, anchored)) = anchor {
        ensure!(
            number != block || hash == anchored,
            "block {number} has hash {hash}, not the anchored {anchored}: its source serves \
             another chain"
        );
    }
    Ok(())
}

/// One CSV line per executed block: what its whole access list held
/// ([`BlockStats`]).
struct StatsWriter {
    file: BufWriter<fs::File>,
}

impl StatsWriter {
    const HEADER: &'static str = "block,timestamp,transactions,gas_used,list_bytes,accounts,\
        slots_written,slots_read,balance_changes,nonce_changes,code_changes,preimages,\
        contended_slots,write_groups,largest_write_group";

    /// Open `path` to continue at `next_block`, cutting the lines of later
    /// blocks, which a replay wrote before it last committed its state, and
    /// a last line a crash cut short.
    fn open(path: &Path, next_block: u64) -> Result<Self> {
        let mut keep = 0_u64;
        match fs::File::open(path) {
            Ok(file) => {
                let mut reader = BufReader::new(file);
                let mut line = String::new();
                while reader.read_line(&mut line)? > 0 {
                    let block = line
                        .split(',')
                        .next()
                        .and_then(|block| block.parse::<u64>().ok());
                    if !line.ends_with('\n') || block.is_some_and(|block| block >= next_block) {
                        break;
                    }
                    keep += u64::try_from(line.len())?;
                    line.clear();
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        file.set_len(keep)?;
        let mut file = BufWriter::new(file);
        if keep == 0 {
            writeln!(file, "{}", Self::HEADER)?;
        }
        Ok(Self { file })
    }

    fn push(&mut self, number: u64, timestamp: u64, stats: &BlockStats) -> Result<()> {
        writeln!(
            self.file,
            "{number},{timestamp},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            stats.transactions,
            stats.gas_used,
            stats.list_bytes,
            stats.accounts,
            stats.slots_written,
            stats.slots_read,
            stats.balance_changes,
            stats.nonce_changes,
            stats.code_changes,
            stats.preimages,
            stats.contended_slots,
            stats.write_groups,
            stats.largest_write_group,
        )?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        self.file.get_ref().sync_data()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    /// A trailing separator names the same state directory, not one whose
    /// import is staged inside it.
    #[test]
    fn a_base_import_is_staged_next_to_its_state() {
        for state in ["./state", "./state/"] {
            let (state, importing) = super::staged(std::path::Path::new(state)).expect("staged");
            assert_eq!(state, std::path::Path::new("./state"));
            assert_eq!(importing, std::path::Path::new("./state.importing"));
        }
        assert!(super::staged(std::path::Path::new("/")).is_err());
    }

    use leani_primitives::{
        Preimages, StateDiff,
        alloy::eip7928::{AccountChanges, BlockAccessIndex, SlotChanges, StorageChange},
    };

    use super::*;

    fn write(slot: alloy_primitives::U256, value: u64) -> AccountChanges {
        let mut token = AccountChanges::new(alloy_primitives::Address::repeat_byte(0x33));
        token.storage_changes = vec![SlotChanges {
            slot,
            changes: vec![StorageChange {
                block_access_index: BlockAccessIndex(1),
                new_value: alloy_primitives::U256::from(value),
            }],
        }];
        token
    }

    /// The locator a replay writes finds genesis, which no execution
    /// writes.
    #[tokio::test]
    async fn a_replay_to_genesis_writes_its_corpus() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = directory.path().join("corpus");
        let locator = directory.path().join("locator");
        run(ReplayOptions {
            state: directory.path().join("state"),
            corpus: corpus.clone(),
            base: None,
            to_block: Some(0),
            to_hash: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            erae_endpoint: None,
            stats: None,
            logs: None,
            locator: Some(locator.clone()),
            repack: false,
            threads: None,
            config: directory.path().join("leani.toml"),
            chain: leani_chain::ChainRegistry::standard()
                .get("ethereum-mainnet")
                .expect("mainnet"),
        })
        .await
        .expect("replay");
        let manifest = Manifest::read(&corpus).expect("manifest").expect("written");
        let files: Vec<(u64, u64)> = manifest
            .files
            .iter()
            .map(|file| (file.first_block, file.last_block))
            .collect();
        assert_eq!(files, [(0, 0)]);
        assert_eq!(
            leani_archive::Locator::open(&locator)
                .locate(&manifest.files[0].last_hash)
                .expect("locate"),
            [leani_archive::Located::Block { block: 0 }]
        );
    }

    /// A replay from a base starts a new state at the base's head holding
    /// every account the base holds, one with storage only, which execution
    /// must find, one whose slots span several records and its code; run
    /// again, it continues that state, and it refuses a state at another
    /// block.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn a_replay_from_a_base_starts_its_state_at_the_base() {
        use crate::process::archive::tests::{hash, head, header_rlp};
        use leani_primitives::alloy::eip7928::{BalanceChange, CodeChange};

        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = directory.path().join("corpus");
        let (contract, holder) = (
            alloy_primitives::Address::repeat_byte(0x33),
            alloy_primitives::Address::repeat_byte(0x44),
        );
        let code = alloy_primitives::Bytes::from_static(&[0x60, 0x01, 0x60, 0x00, 0x55]);
        let slot = |slot: u64| SlotChanges {
            slot: alloy_primitives::U256::from(slot),
            changes: vec![StorageChange {
                block_access_index: BlockAccessIndex(1),
                new_value: alloy_primitives::U256::from(slot * 7),
            }],
        };
        let last = BLOCKS_PER_ERA - 1;
        let storage = |slots: Vec<(u64, u64)>| {
            alloy_trie::root::storage_root_unhashed(slots.into_iter().map(|(slot, value)| {
                (
                    alloy_primitives::B256::from(alloy_primitives::U256::from(slot)),
                    alloy_primitives::U256::from(value),
                )
            }))
        };
        let root = alloy_trie::root::state_root_unhashed([
            (
                contract,
                alloy_trie::TrieAccount {
                    nonce: 0,
                    balance: alloy_primitives::U256::from(5),
                    storage_root: storage((1..=2_000).map(|slot| (slot, slot * 7)).collect()),
                    code_hash: alloy_primitives::keccak256(&code),
                },
            ),
            (
                holder,
                alloy_trie::TrieAccount {
                    storage_root: storage(vec![(2, 14)]),
                    ..alloy_trie::TrieAccount::default()
                },
            ),
        ]);
        // The last block's header holds the state's root, so the base checks.
        let last_hash =
            BlockHash::new(alloy_primitives::keccak256(header_rlp(last, BlockHash::new(root.0))).0);
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        for number in 0..BLOCKS_PER_ERA {
            let mut diffs = Vec::new();
            if number == 0 {
                let mut deployed = AccountChanges::new(contract);
                deployed.balance_changes = vec![BalanceChange {
                    block_access_index: BlockAccessIndex(1),
                    post_balance: alloy_primitives::U256::from(5),
                }];
                deployed.code_changes = vec![CodeChange::new(BlockAccessIndex(1), code.clone())];
                deployed.storage_changes = (1..=2_000).map(slot).collect();
                let mut stored = AccountChanges::new(holder);
                stored.storage_changes = vec![slot(2)];
                diffs = vec![
                    StateDiff::retro_account(deployed, &[]),
                    StateDiff::retro_account(stored, &[]),
                ];
            }
            writer
                .push(&RetroBlock {
                    number,
                    hash: if number == last {
                        last_hash
                    } else {
                        hash(number)
                    },
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        drop(writer);
        let periods = directory.path().join("periods");
        let checked_root = move |number| {
            if number == last {
                BlockHash::new(root.0)
            } else {
                BlockHash::ZERO
            }
        };
        super::super::archive::base(&corpus, &periods, Some(0), &head(checked_root)).expect("base");
        let base_name = leani_archive::Periods::read(&periods)
            .expect("periods")
            .files[0]
            .name
            .clone();
        let options = |state: &str, base: bool| ReplayOptions {
            state: directory.path().join(state),
            corpus: directory.path().join(format!("{state}-corpus")),
            base: base.then(|| periods.join(&base_name)),
            to_block: Some(if base { last } else { 0 }),
            to_hash: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            erae_endpoint: None,
            stats: None,
            logs: None,
            locator: None,
            repack: false,
            threads: None,
            config: directory.path().join("leani.toml"),
            chain: leani_chain::ChainRegistry::standard()
                .get("ethereum-mainnet")
                .expect("mainnet"),
        };
        run(options("state", true))
            .await
            .expect("replay from the base");
        {
            let state =
                leani_state_replay::Snapshot::open(&directory.path().join("state")).expect("state");
            let recent: Vec<alloy_primitives::B256> = state.head().recent.iter().copied().collect();
            let hashes: Vec<alloy_primitives::B256> = (last + 1 - 256..=last)
                .map(|number| {
                    if number == last {
                        last_hash
                    } else {
                        hash(number)
                    }
                })
                .map(|hash| alloy_primitives::B256::from(hash.0))
                .collect();
            assert_eq!((state.head().number, recent), (last, hashes));
            let deployed = state.account(&contract).expect("read").expect("account");
            assert_eq!(
                (deployed.balance, deployed.nonce, deployed.code_hash),
                (
                    alloy_primitives::U256::from(5),
                    0,
                    alloy_primitives::keccak256(&code)
                )
            );
            assert_eq!(
                state
                    .code(&deployed.code_hash)
                    .expect("code")
                    .original_bytes(),
                code
            );
            for number in 1..=2_000 {
                assert_eq!(
                    state
                        .storage(&contract, &alloy_primitives::U256::from(number))
                        .expect("slot"),
                    alloy_primitives::U256::from(number * 7)
                );
            }
            let stored = state.account(&holder).expect("read");
            assert_eq!(
                stored.map(|account| account.code_hash),
                Some(alloy_primitives::KECCAK256_EMPTY),
                "an account with storage only exists"
            );
            assert_eq!(
                state
                    .storage(&holder, &alloy_primitives::U256::from(2))
                    .expect("slot"),
                alloy_primitives::U256::from(14)
            );
        }
        run(options("state", true))
            .await
            .expect("run again, it continues the state");
        run(options("genesis", false))
            .await
            .expect("replay to genesis");
        assert!(
            run(options("genesis", true)).await.is_err(),
            "a state at another block takes no base"
        );
        {
            let forked = leani_state_replay::FlatState::open(&directory.path().join("forked"))
                .expect("state");
            let import = forked
                .import(leani_state_replay::Head {
                    number: last,
                    recent: std::collections::VecDeque::from([
                        alloy_primitives::B256::repeat_byte(9),
                    ]),
                })
                .expect("import");
            for part in import.parts() {
                import
                    .part(&part, 0)
                    .and_then(leani_state_replay::ImportPart::finish)
                    .expect("empty part");
            }
            import.finish().expect("finish");
        }
        assert!(
            run(options("forked", true)).await.is_err(),
            "a state at the base's height on another branch takes no base"
        );
        let unrelated = directory.path().join("other.importing");
        std::fs::create_dir_all(&unrelated).expect("directory");
        std::fs::write(unrelated.join("note"), b"kept").expect("file");
        assert!(
            run(options("other", true)).await.is_err(),
            "a directory where the import would fill its state, not an import's, is not cleared"
        );
        assert_eq!(
            std::fs::read(unrelated.join("note")).expect("note"),
            b"kept"
        );
        drop(
            leani_state_replay::FlatState::open(&directory.path().join("resumed.importing"))
                .expect("an interrupted import"),
        );
        run(options("resumed", true))
            .await
            .expect("an interrupted import of its own is cleared");
    }

    /// A base a `periods.json` lists without its state root checked starts
    /// no replay: what it lacks would change what blocks execute.
    #[tokio::test]
    async fn a_replay_starts_from_no_base_listed_unchecked() {
        use crate::process::archive::tests::{corpus_of, head, holder_root};

        let directory = tempfile::tempdir().expect("tempdir");
        let root = |number| holder_root(number, &[]);
        let corpus = corpus_of(directory.path(), "mainnet", 1, root);
        let periods = directory.path().join("periods");
        super::super::archive::base(&corpus, &periods, Some(0), &head(root)).expect("base");
        let base_name = leani_archive::Periods::read(&periods)
            .expect("periods")
            .files[0]
            .name
            .clone();
        let listing = periods.join(leani_archive::PERIODS_MANIFEST);
        let mut json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&listing).expect("listing")).expect("json");
        json["checked"] = serde_json::json!([]);
        std::fs::write(&listing, serde_json::to_vec(&json).expect("json")).expect("unchecked");
        let refused = run(ReplayOptions {
            state: directory.path().join("state"),
            corpus: directory.path().join("state-corpus"),
            base: Some(periods.join(&base_name)),
            to_block: Some(BLOCKS_PER_ERA - 1),
            to_hash: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            erae_endpoint: None,
            stats: None,
            logs: None,
            locator: None,
            repack: false,
            threads: None,
            config: directory.path().join("leani.toml"),
            chain: leani_chain::ChainRegistry::standard()
                .get("ethereum-mainnet")
                .expect("mainnet"),
        })
        .await;
        assert!(refused.is_err(), "{refused:?}");
        assert!(
            !directory.path().join("state").exists(),
            "nothing was imported"
        );
    }

    /// A base of another chain starts no replay: its state is not the
    /// chain's.
    #[tokio::test]
    async fn a_replay_starts_from_no_base_of_another_chain() {
        use crate::process::archive::tests::{corpus_of, head, holder_root};

        let directory = tempfile::tempdir().expect("tempdir");
        let root = |number| holder_root(number, &[]);
        let corpus = corpus_of(directory.path(), "mainnet", 1, root);
        let periods = directory.path().join("periods");
        super::super::archive::base(&corpus, &periods, Some(0), &head(root)).expect("base");
        let base_name = leani_archive::Periods::read(&periods)
            .expect("periods")
            .files[0]
            .name
            .clone();
        let refused = run(ReplayOptions {
            state: directory.path().join("state"),
            corpus: directory.path().join("state-corpus"),
            base: Some(periods.join(&base_name)),
            to_block: Some(BLOCKS_PER_ERA - 1),
            to_hash: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            erae_endpoint: None,
            stats: None,
            logs: None,
            locator: None,
            repack: false,
            threads: None,
            config: directory.path().join("leani.toml"),
            chain: leani_chain::ChainRegistry::standard()
                .get("ethereum-sepolia")
                .expect("sepolia"),
        })
        .await;
        let error = refused.expect_err("a mainnet base under Sepolia");
        assert!(format!("{error:#}").contains("chain 1"), "{error:#}");
        assert!(
            !directory.path().join("state").exists(),
            "nothing was imported"
        );
    }

    /// A corpus written to `--to-block` before is anchored there by
    /// `--to-hash` once its last block has that hash; another hash, or a
    /// block the corpus does not end at, is refused.
    #[test]
    fn a_finished_corpus_is_anchored_at_its_last_block() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = directory.path().join("corpus");
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        let hash = |number: u64| B256::from(alloy_primitives::U256::from(number + 1));
        for number in 0..=2 {
            writer
                .push(&RetroBlock {
                    number,
                    hash: BlockHash::from(hash(number)),
                    parent_hash: number
                        .checked_sub(1)
                        .map_or(BlockHash::ZERO, |parent| BlockHash::from(hash(parent))),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs: Vec::new(),
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        assert!(
            anchor_end(&mut writer, (2, B256::repeat_byte(9))).is_err(),
            "another hash"
        );
        assert!(
            anchor_end(&mut writer, (1, hash(1))).is_err(),
            "not its last block"
        );
        anchor_end(&mut writer, (2, hash(2))).expect("anchor");
        let anchor = Manifest::read(&corpus)
            .expect("manifest")
            .expect("written")
            .anchor
            .map(|anchor| (anchor.block, anchor.hash));
        assert_eq!(anchor, Some((2, hash(2))));
    }

    /// A block at the anchor's number counts only with the anchored hash;
    /// other blocks pass.
    #[test]
    fn a_block_off_its_anchor_stops_the_replay() {
        let anchor = Some((7, B256::repeat_byte(7)));
        assert!(check_anchor(7, B256::repeat_byte(7), anchor).is_ok());
        assert!(check_anchor(7, B256::repeat_byte(8), anchor).is_err());
        assert!(check_anchor(6, B256::repeat_byte(8), anchor).is_ok());
        assert!(check_anchor(7, B256::repeat_byte(8), None).is_ok());
    }

    /// A mirror that drops two requests and answers the third costs the
    /// replay the waits between them, not its run; one that stays away
    /// longer than the patience ends it with its error.
    #[tokio::test(start_paused = true)]
    async fn a_fetch_is_tried_again_while_its_source_is_unavailable() {
        use leani_source_api::SourceError;

        let cancellation = CancellationToken::new();
        let mut tries = 0;
        let fetched = patiently(Duration::from_mins(1), &cancellation, || {
            tries += 1;
            let outcome = if tries < 3 {
                Err(SourceError::Unavailable("connection reset".to_owned()))
            } else {
                Ok(tries)
            };
            async move { outcome }
        })
        .await;
        assert!(matches!(fetched, Ok(3)), "{fetched:?}");

        let mut tries = 0;
        let fetched: Result<(), _> = patiently(Duration::from_mins(1), &cancellation, || {
            tries += 1;
            async { Err(SourceError::Unavailable("gone".to_owned())) }
        })
        .await;
        assert!(
            matches!(fetched, Err(SourceError::Unavailable(_))),
            "{fetched:?}"
        );
        // Waits of 1, 2, 4, 8, 16 and 32 seconds pass the minute.
        assert_eq!(tries, 7);

        let mut tries = 0;
        let fetched: Result<(), _> = patiently(Duration::from_mins(1), &cancellation, || {
            tries += 1;
            async { Err(SourceError::Protocol("a bad frame".to_owned())) }
        })
        .await;
        assert!(
            matches!(fetched, Err(SourceError::Protocol(_))),
            "{fetched:?}"
        );
        assert_eq!(tries, 1);
    }

    #[test]
    fn a_resumed_replay_cuts_the_statistics_of_blocks_its_state_lacks() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("stats.csv");
        let mut stats = StatsWriter::open(&path, 1).expect("open");
        for number in 1..=4 {
            let block = BlockStats {
                transactions: number,
                ..BlockStats::default()
            };
            stats.push(number, 12 * number, &block).expect("push");
        }
        stats.flush().expect("flush");
        drop(stats);
        let mut resumed = StatsWriter::open(&path, 3).expect("reopen");
        resumed.push(3, 36, &BlockStats::default()).expect("push");
        resumed.flush().expect("flush");
        let text = fs::read_to_string(&path).expect("read");
        let blocks: Vec<&str> = text
            .lines()
            .filter_map(|line| line.split(',').next())
            .collect();
        assert_eq!(blocks, ["block", "1", "2", "3"]);
        assert!(
            text.lines()
                .nth(3)
                .is_some_and(|line| line.starts_with("3,36,0,"))
        );
    }

    #[test]
    fn a_resumed_replay_cuts_a_statistics_line_a_crash_cut_short() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("stats.csv");
        let mut stats = StatsWriter::open(&path, 10).expect("open");
        for number in 10..=11 {
            stats
                .push(number, 12 * number, &BlockStats::default())
                .expect("push");
        }
        stats.flush().expect("flush");
        drop(stats);
        let mut torn = fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open");
        torn.write_all(b"1")
            .expect("a line cut within its block number");
        drop(torn);
        let mut resumed = StatsWriter::open(&path, 12).expect("reopen");
        resumed.push(12, 144, &BlockStats::default()).expect("push");
        resumed.flush().expect("flush");
        let text = fs::read_to_string(&path).expect("read");
        let blocks: Vec<&str> = text
            .lines()
            .filter_map(|line| line.split(',').next())
            .collect();
        assert_eq!(blocks, ["block", "10", "11", "12"]);
    }

    #[test]
    fn a_resumed_replay_keeps_the_slots_its_corpus_kept() {
        let directory = tempfile::tempdir().expect("tempdir");
        let owner = Address::new([0x55; 20]);
        let owners = BTreeSet::from([owner]);
        let preimage = alloy_primitives::Bytes::from(
            [[0; 12].as_slice(), owner.0.as_slice(), [0; 32].as_slice()].concat(),
        );
        let slot = alloy_primitives::U256::from_be_bytes(alloy_primitives::keccak256(&preimage).0);
        let mut writer =
            CorpusWriter::open(directory.path(), "mainnet", 1, &owners, &BTreeSet::new(), 0)
                .expect("writer");
        writer
            .push(&RetroBlock {
                number: 0,
                hash: BlockHash::new([0xab; 32]),
                parent_hash: BlockHash::ZERO,
                timestamp: 0,
                state_root: BlockHash::ZERO,
                diffs: vec![StateDiff::retro_account(write(slot, 9), &[preimage])],
            })
            .expect("push");
        writer.flush().expect("flush");
        drop(writer);

        let mut resumed = owned_slots(directory.path(), &owners, &BTreeSet::new(), 1)
            .expect("owned slots")
            .expect("a corpus that keeps an owner");
        let kept = resumed
            .keep(vec![StateDiff::retro_account(write(slot, 0), &[])])
            .expect("keep");
        let (changes, preimages) = kept[0].account_writes().expect("decode");
        assert_eq!(changes.storage_changes[0].slot, slot);
        assert!(Preimages::new(preimages).attributes(slot, owner));
    }
}
