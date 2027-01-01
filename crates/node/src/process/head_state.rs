//! The chain's newest state on the node's own disk: a flat state that an
//! earlier replay left or a base of the archive fills, which the node brings
//! to the chain's head and keeps there.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context as _, Result, ensure};
use futures::{TryStreamExt as _, stream::BoxStream};
use leani_archive::Corpus;
use leani_primitives::{BlockFrame, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId};
use leani_retro_bal::RecordCache;
use leani_source_api::{ChainEvent, SourceError};
use leani_source_p2p::P2pHistoryAnchor;
use leani_state_replay::{Follower, HeadState, execution_block, recover_senders};
use leani_store_sqlite::SqliteStore;
use reth_chainspec::ChainSpec;
use reth_ethereum_primitives::Block;
use reth_primitives_traits::SealedBlock;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::archive_tail::PeerTailBlocks;

/// What executing a block takes of it.
pub(super) const EXECUTED: CapabilitySet = CapabilitySet::of(Capability::Header)
    .with(Capability::Transactions)
    .with(Capability::Withdrawals);

/// The blocks the node followed that one round reads at most, and their bytes.
const ROUND_BLOCKS: u64 = 256;
const ROUND_BYTES: u64 = 1 << 30;
/// How long the follower waits for an event of the chain before it looks for
/// itself, which also asks peers again that did not answer.
const LOOK_AGAIN: Duration = Duration::from_secs(5);
/// How often catching up says how far it is.
const REPORT_EVERY: Duration = Duration::from_secs(30);

/// How long an import of the archive's base that failed waits for another
/// try, which goes on where it stopped.
const IMPORT_AGAIN: Duration = Duration::from_secs(30);
/// Blocks the state must be behind for the archive's files to be read: an
/// era's file is read whole, and executing fewer blocks takes less.
const ARCHIVE_BLOCKS: u64 = 1_024;
/// Threads that read an archive's file ahead. They mostly wait for the
/// network.
const READERS: usize = 32;
/// Memory for decoded headers of an era's file.
const HEADER_CACHE_BYTES: u64 = 16 << 20;

/// Opens the archive's corpus, of the newest release the node knows.
pub(super) type OpenCorpus = Arc<dyn Fn() -> Result<Corpus> + Send + Sync>;

/// A head state the node was started with.
pub(super) struct Opened {
    directory: PathBuf,
    spec: Arc<ChainSpec>,
    state: HeadState,
    /// `None` when the directory holds no state yet.
    follower: Option<Follower>,
    archive: OpenCorpus,
}

impl Opened {
    /// What readers read, which holds no block before the state is there.
    pub(super) const fn state(&self) -> &HeadState {
        &self.state
    }

    /// The follower on the directory's state, which `archive`'s newest base
    /// fills first when there is none: `None` when `cancellation` came before.
    async fn follower(&mut self, cancellation: &CancellationToken) -> Option<Follower> {
        let mut failed = None;
        loop {
            if let Some(follower) = self.follower.take() {
                return Some(follower);
            }
            match self.import(cancellation).await {
                Ok(follower) => self.follower = Some(follower),
                Err(_) if cancellation.is_cancelled() => return None,
                Err(error) => {
                    let error = format!("{error:#}");
                    if failed.as_ref() != Some(&error) {
                        warn!(
                            error,
                            "cannot take the head state from the archive: trying again"
                        );
                        failed = Some(error);
                    }
                    tokio::select! {
                        () = tokio::time::sleep(IMPORT_AGAIN) => {}
                        () = cancellation.cancelled() => return None,
                    }
                }
            }
        }
    }

    async fn import(&self, cancellation: &CancellationToken) -> Result<Follower> {
        let (directory, spec) = (self.directory.clone(), self.spec.clone());
        let (state, archive) = (self.state.clone(), self.archive.clone());
        let cancellation = cancellation.clone();
        tokio::task::spawn_blocking(move || {
            if !leani_state_replay::FlatState::holds_state(&directory) {
                let base = archive()?.whole_state()?.context(
                    "the archive lists no base to start from: give --head-state the state of a \
                     replay",
                )?;
                super::replay::import_state(&base, &directory, READERS, &|| {
                    cancellation.is_cancelled()
                })?;
            }
            Ok(Follower::open(&directory, spec, threads(), state)?)
        })
        .await?
    }
}

/// The head state of `chain` in `directory`, which `archive` fills when the
/// directory holds none.
pub(super) async fn open(
    directory: &Path,
    chain: &leani_chain::Chain,
    archive: OpenCorpus,
) -> Result<Opened> {
    let spec = leani_chain::ethereum_chain_spec(chain)?;
    let state = HeadState::default();
    let empty = match directory.read_dir() {
        Ok(mut entries) => entries.next().is_none(),
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    };
    let follower = if empty {
        None
    } else {
        let (path, spec, state) = (directory.to_owned(), spec.clone(), state.clone());
        let follower =
            tokio::task::spawn_blocking(move || Follower::open(&path, spec, threads(), state))
                .await?
                .with_context(|| format!("open the head state in {}", directory.display()))?;
        info!(
            block = follower.finalized()?.number,
            "opened the head state"
        );
        Some(follower)
    };
    Ok(Opened {
        directory: directory.to_owned(),
        spec,
        state,
        follower,
        archive,
    })
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

/// Bring `follower` to the end of the era of its next block with what the
/// era's file in `corpus` says its blocks left: `false` when the corpus holds
/// no such file that ends at `last` or before.
fn take_era(follower: &mut Follower, corpus: &Corpus, last: u64) -> Result<bool> {
    let mut head = follower.finalized()?;
    let Some(era) = corpus
        .file_of(head.number + 1)
        .filter(|position| corpus.files()[*position].last_block <= last)
    else {
        return Ok(false);
    };
    let era = corpus.file(era)?;
    let cache = RecordCache::new(HEADER_CACHE_BYTES);
    let hash = |number| -> Result<alloy_primitives::B256> {
        let (hash, ..) = era
            .header(number, &cache)?
            .with_context(|| format!("the archive lacks block {number}"))?;
        Ok(hash.into())
    };
    let before = if era.first_block() > head.number {
        era.first_parent()
    } else {
        hash(head.number)?
    };
    ensure!(
        before == head.hash(),
        "the head state's block {} is not the archive's: replay it anew",
        head.number
    );
    for number in head.number + 1..=era.last_block() {
        head.advance(hash(number)?);
    }
    follower.revert_to(follower.finalized()?.number)?;
    follower.advance(head, threads(), |changes| -> Result<()> {
        era.for_each_end(READERS, |account| -> Result<()> {
            let address = account.address.0.into();
            changes.account(
                &address,
                account.balance,
                account.nonce,
                account.code.as_deref(),
                account.exists,
            )?;
            for (slot, value) in &account.storage {
                changes.slot(&address, slot, value);
            }
            Ok(())
        })
    })?;
    Ok(true)
}

/// Where the final blocks come from that the node did not follow.
#[async_trait::async_trait]
pub(super) trait FinalBlocks: Send + Sync {
    /// The newest block verified as final.
    async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>>;

    /// The blocks from `first` up to `finalized`'s, in order.
    async fn blocks(
        &self,
        first: BlockNumber,
        finalized: &P2pHistoryAnchor,
        cancellation: &CancellationToken,
    ) -> Result<BoxStream<'static, Result<Vec<Block>, SourceError>>>;
}

#[async_trait::async_trait]
impl FinalBlocks for PeerTailBlocks {
    async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>> {
        super::archive_tail::TailBlocks::finalized(self).await
    }

    async fn blocks(
        &self,
        first: BlockNumber,
        finalized: &P2pHistoryAnchor,
        cancellation: &CancellationToken,
    ) -> Result<BoxStream<'static, Result<Vec<Block>, SourceError>>> {
        self.execution_blocks(first, finalized, cancellation).await
    }
}

/// Keep `opened` on the canonical chain of `store` until `cancellation`, once
/// the archive filled it. Every round compares the two anew, so a reorg, a
/// missed event and a start hours behind take the same way.
pub(super) async fn follow(
    mut opened: Opened,
    store: SqliteStore,
    chain_id: ChainId,
    blocks: impl FinalBlocks,
    mut events: broadcast::Receiver<ChainEvent>,
    cancellation: CancellationToken,
) {
    let Some(follower) = opened.follower(&cancellation).await else {
        return;
    };
    let mut driver = Driver {
        follower: Some(follower),
        store,
        chain_id,
        blocks,
        archive: opened.archive,
        cancellation: cancellation.clone(),
    };
    let mut failed = None;
    loop {
        // What arrived up to here is seen by the round that follows.
        while !matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed)
        ) {}
        let round = tokio::select! {
            round = driver.round() => round,
            () = cancellation.cancelled() => return,
        };
        match round {
            Ok(true) => {
                failed = None;
                continue;
            }
            Ok(false) => failed = None,
            Err(error) => {
                let error = format!("{error:#}");
                if failed.as_ref() != Some(&error) {
                    warn!(
                        error,
                        "the head state did not follow the chain: trying again"
                    );
                    failed = Some(error);
                }
                if driver.follower.is_none() {
                    warn!("the head state stopped: the node reads the newest state elsewhere");
                    // The end of a background task ends the node.
                    return cancellation.cancelled().await;
                }
            }
        }
        tokio::select! {
            event = events.recv() => if matches!(event, Err(RecvError::Closed)) {
                return;
            },
            () = tokio::time::sleep(LOOK_AGAIN) => {}
            () = cancellation.cancelled() => return,
        }
    }
}

struct Driver<B> {
    /// `None` after a step on it panicked.
    follower: Option<Follower>,
    store: SqliteStore,
    chain_id: ChainId,
    blocks: B,
    archive: OpenCorpus,
    cancellation: CancellationToken,
}

impl<B: FinalBlocks> Driver<B> {
    /// Move one step towards the canonical chain, and say whether there may be
    /// another.
    async fn round(&mut self) -> Result<bool> {
        let (finalized, mut newest) = self.held()?;
        // The newest block both chains hold. One the state has written is
        // final, and the store may have dropped it long ago.
        let mut common = newest;
        while common > finalized && self.canonical(common).await? != self.hash(common)? {
            common -= 1;
        }
        if common == finalized
            && let Some(canonical) = self.canonical(finalized).await?
        {
            ensure!(
                Some(canonical) == self.hash(finalized)?,
                "the head state's block {finalized} is not the chain's: replay it anew"
            );
        }
        if common < newest {
            self.step(move |follower| follower.revert_to(common))
                .await?;
            newest = common;
        }

        // Before the next block, which the held ones may leave no room for.
        let head = self
            .store
            .finalized_canonical_head(self.chain_id)
            .await?
            .map_or(0, |head| head.number.0);
        let head = head.min(newest);
        if head > finalized {
            // A reorg may have come since the blocks were compared: none
            // replaces this one now that it is final.
            if self.canonical(head).await? != self.hash(head)? {
                return Ok(true);
            }
            self.step(move |follower| follower.finalize(head)).await?;
        }

        let followed = self.followed(newest + 1).await?;
        if followed.is_empty() {
            return self.catch_up(newest).await;
        }
        for frame in followed {
            self.step(move |follower| follower.apply(&execution_block(&frame)?))
                .await?;
        }
        Ok(true)
    }

    /// Take the final blocks up to one after `newest` that the node did not
    /// follow: what they left from the archive's files when there are many,
    /// and the others by executing them.
    async fn catch_up(&mut self, newest: u64) -> Result<bool> {
        let Some(finalized) = self.blocks.finalized().await? else {
            return Ok(false);
        };
        let last = finalized.block.number.0;
        if last <= newest {
            return Ok(false);
        }
        // From the last final block on: whether the ones held are ancestors of
        // `last` is not known.
        let mut next = self.held()?.0 + 1;
        if last - next >= ARCHIVE_BLOCKS {
            if let Err(error) = self.take_eras(last).await {
                warn!(
                    error = format!("{error:#}"),
                    "cannot bring the head state forward from the archive: executing the blocks"
                );
            }
            next = self.held()?.0 + 1;
            if last < next {
                return Ok(true);
            }
        }
        info!(from = next, to = last, "bringing the head state forward");
        let mut batches = self
            .blocks
            .blocks(BlockNumber(next), &finalized, &self.cancellation)
            .await
            .with_context(|| format!("ask peers for the blocks from {next} on"))?;
        let mut reported = Instant::now();
        while let Some(batch) = batches.try_next().await.context("read blocks from peers")? {
            self.step(move |follower| {
                let blocks = batch.into_iter().map(SealedBlock::seal_slow).collect();
                let blocks = recover_senders(blocks, threads())?;
                follower.revert_to(follower.finalized()?.number)?;
                follower.replay(&blocks)
            })
            .await?;
            if reported.elapsed() >= REPORT_EVERY {
                let (block, _) = self.held()?;
                info!(
                    block,
                    behind = last - block,
                    "bringing the head state forward"
                );
                reported = Instant::now();
            }
        }
        let (block, _) = self.held()?;
        ensure!(block == last, "peers sent no block after {block}");
        info!(block, "the head state holds the last final block");
        Ok(true)
    }

    /// Bring the state forward with the archive's era files that end at `last`
    /// or before.
    async fn take_eras(&mut self, last: u64) -> Result<()> {
        let archive = self.archive.clone();
        let corpus = Arc::new(tokio::task::spawn_blocking(move || archive()).await??);
        while !self.cancellation.is_cancelled() {
            let corpus = corpus.clone();
            if !self
                .step(move |follower| take_era(follower, &corpus, last))
                .await?
            {
                break;
            }
            let (block, _) = self.held()?;
            info!(
                block,
                behind = last - block,
                "brought the head state forward from the archive"
            );
        }
        Ok(())
    }

    /// The canonical blocks from `next` on that the node retains whole, each
    /// the child of the one before.
    async fn followed(&self, next: u64) -> Result<Vec<BlockFrame>> {
        let range = BlockRange::new(BlockNumber(next), BlockNumber(next + ROUND_BLOCKS - 1))?;
        let frames = self
            .store
            .recent_frames(self.chain_id, range, ROUND_BYTES)
            .await?;
        Ok((next..)
            .zip(frames)
            .take_while(|(number, frame)| {
                frame.block.number.0 == *number && frame.transactions.as_complete().is_some()
            })
            .map(|(_, frame)| frame)
            .collect())
    }

    async fn canonical(&self, number: u64) -> Result<Option<alloy_primitives::B256>> {
        Ok(self
            .store
            .canonical_block(self.chain_id, BlockNumber(number))
            .await?
            .map(|(block, _)| block.hash.into()))
    }

    fn follower(&self) -> Result<&Follower> {
        self.follower.as_ref().context("the head state stopped")
    }

    fn hash(&self, number: u64) -> Result<Option<alloy_primitives::B256>> {
        Ok(self.follower()?.hash(number))
    }

    /// The numbers of the last block the state wrote and of the newest held.
    fn held(&self) -> Result<(u64, u64)> {
        let follower = self.follower()?;
        let finalized = follower.finalized()?.number;
        let newest = follower
            .state()
            .newest()
            .map_or(finalized, |(newest, _)| newest);
        Ok((finalized, newest))
    }

    /// Run `step` on a thread that may compute and wait for the disk.
    async fn step<T: Send + 'static, E: Into<anyhow::Error> + Send + 'static>(
        &mut self,
        step: impl FnOnce(&mut Follower) -> Result<T, E> + Send + 'static,
    ) -> Result<T> {
        let mut follower = self.follower.take().context("the head state stopped")?;
        let (follower, result) = tokio::task::spawn_blocking(move || {
            let result = step(&mut follower);
            (follower, result)
        })
        .await
        .context("a step of the head state failed")?;
        self.follower = Some(follower);
        result.map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::StreamExt as _;
    use leani_primitives::{BlockRef, ConsensusAnchor, Finality};
    use leani_state_replay::{
        HeadState, Replay, Snapshot,
        testing::{
            Act::{self, Store},
            Chain, frame,
        },
    };

    use reth_primitives_traits::RecoveredBlock;

    use super::*;

    const ACTS: [&[Act]; 5] = [
        &[Store(1, 10)],
        &[Store(1, 11)],
        &[Store(1, 12)],
        &[Store(1, 13)],
        &[Store(1, 14)],
    ];

    /// Peers that hold `blocks`, whose last is final, and note the first block
    /// of each request.
    #[derive(Clone, Default)]
    struct Peers {
        blocks: Vec<RecoveredBlock<Block>>,
        asked: Arc<Mutex<Vec<u64>>>,
    }

    #[async_trait::async_trait]
    impl FinalBlocks for Peers {
        async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>> {
            Ok(self.blocks.last().map(|last| {
                let block = frame(last).block;
                P2pHistoryAnchor {
                    block,
                    consensus: ConsensusAnchor {
                        finality: Finality::Finalized,
                        execution_block_hash: block.hash,
                        beacon_slot: 1,
                        beacon_block_root: [5; 32],
                    },
                }
            }))
        }

        async fn blocks(
            &self,
            first: BlockNumber,
            _finalized: &P2pHistoryAnchor,
            _cancellation: &CancellationToken,
        ) -> Result<BoxStream<'static, Result<Vec<Block>, SourceError>>> {
            self.asked.lock().expect("asked").push(first.0);
            let blocks: Vec<_> = self
                .blocks
                .iter()
                .filter(|block| block.number >= first.0)
                .map(|block| block.clone_block())
                .collect();
            let batches: Vec<_> = blocks.chunks(3).map(|batch| Ok(batch.to_vec())).collect();
            Ok(futures::stream::iter(batches).boxed())
        }
    }

    struct Node {
        driver: Driver<Peers>,
        state: HeadState,
        directory: tempfile::TempDir,
    }

    impl Node {
        /// A node on the chain's genesis state.
        async fn new(chain: &Chain, blocks: Peers) -> Self {
            let directory = tempfile::tempdir().expect("tempdir");
            let path = directory.path().join("state");
            drop(Replay::open(&path, chain.spec.clone(), 1).expect("genesis"));
            let follower = Follower::open(&path, chain.spec.clone(), 1, HeadState::default())
                .expect("follower");
            let store = SqliteStore::open(leani_store_sqlite::StoreConfig::new(
                directory.path().join("leani.sqlite"),
            ))
            .await
            .expect("store");
            Self {
                state: follower.state().clone(),
                driver: Driver {
                    follower: Some(follower),
                    store,
                    chain_id: ChainId(1),
                    blocks,
                    archive: Arc::new(|| anyhow::bail!("no archive")),
                    cancellation: CancellationToken::new(),
                },
                directory,
            }
        }

        /// The node follows blocks `numbers` of `chain`.
        async fn retain(&self, chain: &Chain, numbers: std::ops::RangeInclusive<u64>) {
            for number in numbers {
                let frame = frame(chain.block(number));
                self.driver
                    .store
                    .store_recent_frame(&frame)
                    .await
                    .expect("frame");
            }
        }

        async fn finalize(&self, block: BlockRef) {
            self.driver
                .store
                .mark_recent_finalized(ChainId(1), block.number, block.hash)
                .await
                .expect("finalized");
        }

        async fn settle(&mut self) {
            while self.driver.round().await.expect("round") {}
        }

        fn finalized(&self) -> u64 {
            self.driver.held().expect("held").0
        }

        fn newest(&self) -> (u64, alloy_primitives::B256) {
            self.state.newest().expect("newest")
        }
    }

    fn chain(acts: &[&[Act]]) -> (tempfile::TempDir, Chain) {
        let directory = tempfile::tempdir().expect("tempdir");
        let chain = Chain::new(directory.path(), acts);
        (directory, chain)
    }

    fn head(chain: &Chain, number: u64) -> (u64, alloy_primitives::B256) {
        (number, chain.block(number).hash())
    }

    #[tokio::test]
    async fn the_state_follows_the_blocks_the_node_retains_and_writes_final_ones() {
        let (_directory, chain) = chain(&ACTS);
        let mut node = Node::new(&chain, Peers::default()).await;
        node.retain(&chain, 1..=3).await;
        node.settle().await;
        assert_eq!((node.finalized(), node.newest()), (0, head(&chain, 3)));

        node.retain(&chain, 4..=6).await;
        node.finalize(frame(chain.block(4)).block).await;
        node.settle().await;
        assert_eq!((node.finalized(), node.newest()), (4, head(&chain, 6)));
    }

    #[tokio::test]
    async fn a_reorg_takes_the_state_to_the_new_branch() {
        let (_old, old) = chain(&ACTS);
        let (_new, new) = chain(&[ACTS[0], ACTS[1], &[Store(1, 99)], &[], &[]]);
        let mut node = Node::new(&old, Peers::default()).await;
        node.retain(&old, 1..=5).await;
        node.settle().await;
        assert_eq!(node.newest(), head(&old, 5));

        let reverted: Vec<_> = [5, 4].map(|number| frame(old.block(number)).block).into();
        let applied: Vec<_> = (4..=6).map(|number| frame(new.block(number))).collect();
        node.driver
            .store
            .reorg_recent_frames(ChainId(1), &reverted, &applied)
            .await
            .expect("reorg");
        node.settle().await;
        assert_eq!(node.newest(), head(&new, 6));
    }

    /// The corpus of `chain`'s blocks in `directory`.
    fn corpus(directory: &Path, chain: &Chain) -> Corpus {
        use leani_primitives::BlockHash;

        let none = std::collections::BTreeSet::new();
        let mut writer =
            leani_retro_bal::CorpusWriter::open(directory, "mainnet", 1, &none, &none, 0)
                .expect("writer");
        let genesis = chain.spec.genesis_hash();
        let mut push = |number, hash, parent, diffs| {
            writer
                .push(&leani_retro_bal::RetroBlock {
                    number,
                    hash: BlockHash::from(hash),
                    parent_hash: BlockHash::from(parent),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        };
        push(0, genesis, alloy_primitives::B256::ZERO, Vec::new());
        for (block, diffs) in chain.blocks.iter().zip(&chain.diffs) {
            push(block.number, block.hash(), block.parent_hash, diffs.clone());
        }
        writer.flush().expect("flush");
        Corpus::open(directory).expect("corpus")
    }

    /// Slots written, overwritten, zeroed, and taken by a destruction, with
    /// the state at any block before.
    #[tokio::test]
    async fn an_eras_file_leaves_the_state_that_its_blocks_leave() {
        let written = |node: &Node, follower: Follower, contract| {
            drop(follower);
            let state = Snapshot::open(&node.directory.path().join("state")).expect("state");
            let slots: Vec<_> = (0..8)
                .map(|slot| {
                    let slot = alloy_primitives::U256::from(slot);
                    state.storage(&contract, &slot).expect("slot")
                })
                .collect();
            let account = state.account(&contract).expect("account");
            (state.head().clone(), account, slots)
        };
        let acts: [&[Act]; 4] = [
            &[Store(1, 10), Store(2, 20)],
            &[Store(1, 11), Store(3, 30)],
            &[Store(2, 0)],
            &[Store(4, 40), Act::Destroy],
        ];
        for last in 1..=acts.len() {
            let (_directory, chain) = chain(&acts[..last]);
            let directory = tempfile::tempdir().expect("tempdir");
            let corpus = corpus(directory.path(), &chain);
            let end = chain.blocks.len() as u64;
            let mut executed = None;
            for held in (0..=end).rev() {
                let mut node = Node::new(&chain, Peers::default()).await;
                let mut follower = node.driver.follower.take().expect("follower");
                let blocks: Vec<_> = (1..=held).map(|number| chain.block(number)).collect();
                follower
                    .replay(&blocks.into_iter().cloned().collect::<Vec<_>>())
                    .expect("replay");
                assert!(!take_era(&mut follower, &corpus, end - 1).expect("not final"));
                let taken = take_era(&mut follower, &corpus, end).expect("the era");
                assert_eq!(taken, held < end);
                assert_eq!(node.newest(), head(&chain, end));
                let state = written(&node, follower, chain.contract);
                let executed = executed.get_or_insert_with(|| state.clone());
                assert_eq!(&state, executed, "from block {held}");
            }
        }
    }

    #[tokio::test]
    async fn an_eras_file_of_another_chain_is_refused() {
        let (_old, old) = chain(&ACTS);
        let (_new, new) = chain(&[&[Store(1, 99)], &[], &[]]);
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus(directory.path(), &new);
        let mut node = Node::new(&old, Peers::default()).await;
        let mut follower = node.driver.follower.take().expect("follower");
        follower
            .replay(&[old.block(1).clone(), old.block(2).clone()])
            .expect("replay");
        let error = take_era(&mut follower, &corpus, 4).expect_err("another chain's");
        assert!(error.to_string().contains("replay it anew"), "{error:#}");
        assert_eq!(node.newest(), head(&old, 2));
    }

    #[tokio::test]
    async fn an_empty_directory_takes_the_archives_base_and_then_its_eras() {
        use crate::process::archive::tests::{corpus_of, head, holder_root};

        let directory = tempfile::tempdir().expect("tempdir");
        let root = |number| holder_root(number, &[]);
        let files = corpus_of(directory.path(), "mainnet", 1, root);
        let periods = directory.path().join("periods");
        crate::process::archive::base(&files, &periods, Some(0), &head(root)).expect("base");
        let archive: OpenCorpus = Arc::new(move || {
            Ok(Corpus::open(&files)?
                .with_periods(&periods, leani_archive::Periods::read(&periods)?)?)
        });
        let chain = leani_chain::ChainRegistry::standard()
            .get("ethereum-mainnet")
            .expect("mainnet");
        let mut opened = open(&directory.path().join("state"), &chain, archive.clone())
            .await
            .expect("open");
        let state = opened.state().clone();
        assert_eq!(state.newest(), None);
        let mut follower = opened
            .follower(&CancellationToken::new())
            .await
            .expect("follower");
        let base = leani_retro_bal::BLOCKS_PER_ERA - 1;
        assert_eq!(state.newest().map(|(number, _)| number), Some(base));
        let corpus = archive().expect("corpus");
        assert!(take_era(&mut follower, &corpus, base + 10).expect("era"));
        drop(follower);
        let state = Snapshot::open(&directory.path().join("state")).expect("state");
        let holder = alloy_primitives::Address::repeat_byte(0x55);
        let account = state.account(&holder).expect("read").expect("account");
        assert_eq!(
            (state.head().number, account.balance),
            (base + 10, alloy_primitives::U256::from(base + 11))
        );
    }

    #[tokio::test]
    async fn a_state_far_behind_takes_the_final_blocks_from_peers_and_then_follows() {
        let (_directory, chain) = chain(&ACTS);
        let peers = Peers {
            blocks: (1..=4).map(|number| chain.block(number).clone()).collect(),
            ..Peers::default()
        };
        let mut node = Node::new(&chain, peers.clone()).await;
        node.retain(&chain, 5..=6).await;
        node.settle().await;
        assert_eq!((node.finalized(), node.newest()), (4, head(&chain, 6)));
        assert_eq!(*peers.asked.lock().expect("asked"), [1]);
    }

    /// Finality that names another branch than the one the node still
    /// follows comes before the reorg does.
    #[tokio::test]
    async fn held_blocks_that_no_final_block_descends_from_are_not_written() {
        let (_old, old) = chain(&ACTS);
        let (_new, new) = chain(&[ACTS[0], ACTS[1], &[Store(1, 99)], &[], &[]]);
        let peers = Peers {
            blocks: (1..=6).map(|number| new.block(number).clone()).collect(),
            ..Peers::default()
        };
        let mut node = Node::new(&old, peers).await;
        node.retain(&old, 1..=5).await;
        node.settle().await;
        assert_eq!((node.finalized(), node.newest()), (6, head(&new, 6)));
    }

    /// A node on another chain's state would answer from it at every block it
    /// finalized before.
    #[tokio::test]
    async fn a_state_whose_last_block_is_not_the_chains_is_refused() {
        let (_old, old) = chain(&ACTS);
        let (_new, new) = chain(&[&[Store(1, 99)], &[]]);
        let mut node = Node::new(&old, Peers::default()).await;
        node.retain(&old, 1..=2).await;
        node.finalize(frame(old.block(2)).block).await;
        node.settle().await;
        assert_eq!(node.finalized(), 2);

        let mut other = Node::new(&new, Peers::default()).await;
        other.retain(&new, 1..=2).await;
        other.driver.follower = node.driver.follower.take();
        let error = other.driver.round().await.expect_err("another chain's");
        assert!(error.to_string().contains("replay it anew"), "{error:#}");
    }

    #[tokio::test]
    async fn a_block_that_cannot_be_executed_leaves_the_state_where_it_was() {
        let (_directory, chain) = chain(&ACTS);
        let mut node = Node::new(&chain, Peers::default()).await;
        node.retain(&chain, 1..=2).await;
        let mut broken = frame(chain.block(3));
        if let leani_primitives::Material::Complete(transactions) = &mut broken.transactions {
            transactions[0].encoded = None;
        }
        node.driver
            .store
            .store_recent_frame(&broken)
            .await
            .expect("frame");
        let error = node.driver.round().await.expect_err("no transactions");
        assert!(
            format!("{error:#}").contains("no encoded transactions"),
            "{error:#}"
        );
        assert_eq!(node.newest(), head(&chain, 2));

        // The blocks before it still become final: at the limit of held
        // blocks, nothing else makes room for the next one.
        node.finalize(frame(chain.block(1)).block).await;
        node.driver.round().await.expect_err("no transactions");
        assert_eq!((node.finalized(), node.newest()), (1, head(&chain, 2)));
    }
}
