//! The tail a node keeps past its archive's release: the blocks the chain
//! finalized after the release's head, built from the block access lists
//! of the blocks the node followed and of those execution peers send, so
//! the node reads state between its release and the newest finalized block
//! until a newer release covers them.

use std::{sync::Arc, time::Duration};

use anyhow::{Context as _, Result, bail};
use futures::{TryStreamExt as _, stream::BoxStream};
use leani_archive::Tail;
use leani_finality_beacon_api::VerifiedFinalityAnchor;
use leani_primitives::{
    BlockFrame, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId, Finality, Material,
};
use leani_retro_bal::RetroBlock;
use leani_source_api::{HistorySource as _, SourceError};
use leani_source_p2p::P2pHistoryAnchor;
use reth_ethereum_primitives::Block;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Blocks one round asks for at most.
const FEED_BLOCKS: u64 = 1_024;
/// How long a fed tail waits before it asks whether finality moved on.
const FEED_INTERVAL: Duration = Duration::from_secs(30);
/// What one round may read: about 50 KB of access list a block on Sepolia.
const FEED_BUDGET: leani_source_api::SourceBudget = leani_source_api::SourceBudget {
    max_input_bytes: 2 << 30,
    max_frame_bytes: 64 << 20,
    max_frames: FEED_BLOCKS,
    max_buffered_frames: 64,
    max_in_flight_requests: 4,
    temporary_disk_bytes: 1,
    max_resident_bytes: 2 << 30,
};

/// Where a tail's blocks come from.
#[async_trait::async_trait]
pub(crate) trait TailBlocks: Send + Sync {
    /// The newest verified finalized block, as the anchor its headers are
    /// proven back from: `None` before there is one.
    async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>>;

    /// The frames of `range`, which ends at or before `finalized`'s block,
    /// in order, with their headers, proven back from `finalized`, and
    /// their state diffs: a block's state diffs stay missing when no peer
    /// sent its access list.
    async fn frames(
        &self,
        range: BlockRange,
        finalized: &P2pHistoryAnchor,
        cancellation: &CancellationToken,
    ) -> Result<Vec<BlockFrame>>;
}

/// `archive`, the release whose corpus `corpus` lists, read with the tail
/// in `directory` past its head: the tail `kept` holds, or else the tail
/// opened there. With `moved`, a tail on an older head is moved onto it;
/// without, it is only checked to move, which [`rebase`] does once the node
/// recorded the release: a node that cannot record it starts again on the
/// release it recorded, with its tail.
///
/// # Errors
///
/// Returns an error when the tail cannot be opened, or holds blocks or
/// changes the release does not: the node then keeps its tail and the
/// release it reads.
pub(crate) fn attach(
    archive: leani_archive::Archive,
    kept: &std::sync::OnceLock<Arc<Tail>>,
    directory: &std::path::Path,
    corpus: &leani_retro_bal::Manifest,
    chain_id: u64,
    moved: bool,
) -> Result<leani_archive::Archive> {
    let base = release_base(corpus)?;
    let tail = if let Some(tail) = kept.get() {
        tail.clone()
    } else {
        let network = base
            .name
            .split_once('-')
            .map(|(network, _)| network)
            .context("the release's file names name no network")?;
        let opened = Arc::new(Tail::open(directory, network, chain_id, &base)?);
        kept.get_or_init(|| opened).clone()
    };
    if moved {
        tail.rebase(&base, archive.corpus())
    } else {
        tail.check_rebase(&base, archive.corpus())
    }
    .context("the release does not hold the blocks of the archive's tail")?;
    Ok(archive.with_tail(tail))
}

/// Move the tail `kept` holds onto the head of `archive`, the release whose
/// corpus `corpus` lists, as [`attach`] checked it would.
///
/// # Errors
///
/// As [`attach`], the tail then left on the head it continued.
pub(crate) fn rebase(
    kept: &std::sync::OnceLock<Arc<Tail>>,
    archive: &leani_archive::Archive,
    corpus: &leani_retro_bal::Manifest,
) -> Result<()> {
    if let Some(tail) = kept.get() {
        tail.rebase(&release_base(corpus)?, archive.corpus())
            .context("the release does not hold the blocks of the archive's tail")?;
    }
    Ok(())
}

/// The base a tail continues on the release whose corpus `corpus` lists:
/// its newest file, a run of the era its publisher is writing included. A
/// tail on the last whole era would take that era's blocks from peers a
/// second time, and none while the era starts before Amsterdam.
fn release_base(corpus: &leani_retro_bal::Manifest) -> Result<leani_retro_bal::ManifestBase> {
    let last = corpus
        .files
        .last()
        .context("the release lists no corpus files")?;
    Ok(leani_retro_bal::ManifestBase {
        name: last.name.clone(),
        last_block: last.last_block,
        last_hash: last.last_hash,
        content_root: last
            .content_root
            .context("the release's last file names no content root")?,
    })
}

/// Feed `tail` the finalized blocks after its head, round after round,
/// waiting [`FEED_INTERVAL`] once it holds them all, until `cancellation`;
/// then write what it holds in memory. `amsterdam` is the chain's Amsterdam
/// activation time, `None` when none is scheduled: a tail whose next block
/// is older waits, without asking peers, until a newer release moves it.
pub(crate) async fn feed_tail(
    tail: Arc<Tail>,
    blocks: Arc<dyn TailBlocks>,
    amsterdam: Option<u64>,
    cancellation: CancellationToken,
) {
    // The next block a round found before the fork: no later round can
    // give it a list.
    let mut waiting = None;
    loop {
        let next = tail.next_block();
        if waiting != Some(next) {
            match feed_round(&tail, blocks.as_ref(), amsterdam, &cancellation).await {
                Ok(Round::Pushed(0)) => {}
                Ok(Round::Pushed(pushed)) => {
                    info!(
                        head = tail.head().0,
                        pushed, "took finalized blocks into the archive's tail"
                    );
                    continue;
                }
                Ok(Round::BeforeFork) => {
                    waiting = Some(next);
                    info!(
                        next,
                        "the archive's tail waits for a release that reaches the Amsterdam fork: \
                         only blocks after it carry access lists"
                    );
                }
                Err(error) => warn!(
                    error = format!("{error:#}"),
                    next, "could not take finalized blocks into the archive's tail: trying again"
                ),
            }
        }
        tokio::select! {
            () = tokio::time::sleep(FEED_INTERVAL) => {}
            () = cancellation.cancelled() => break,
        }
    }
    if let Err(error) = tail.write() {
        warn!(
            error = format!("{error:#}"),
            "could not write the archive's tail"
        );
    }
}

/// What a round of [`feed_round`] did.
#[derive(Debug, Eq, PartialEq)]
enum Round {
    /// It pushed this many blocks.
    Pushed(u64),
    /// The tail's next block is from before the Amsterdam fork.
    BeforeFork,
}

/// Push the finalized blocks after `tail`'s head, at most [`FEED_BLOCKS`],
/// up to the first a peer sent without its access list, which a later round
/// asks for again, or the tail's next block when it is older than
/// `amsterdam`.
async fn feed_round(
    tail: &Tail,
    blocks: &dyn TailBlocks,
    amsterdam: Option<u64>,
    cancellation: &CancellationToken,
) -> Result<Round> {
    let Some(finalized) = blocks.finalized().await? else {
        return Ok(Round::Pushed(0));
    };
    let next = tail.next_block();
    if finalized.block.number.0 < next {
        return Ok(Round::Pushed(0));
    }
    // No block up to a finalized one from before the fork has a list, and
    // peers refuse to plan one there.
    if amsterdam.is_none_or(|amsterdam| finalized.block.timestamp < amsterdam) {
        return Ok(Round::BeforeFork);
    }
    let last = finalized.block.number.0.min(next + FEED_BLOCKS - 1);
    let range = BlockRange::new(BlockNumber(next), BlockNumber(last))?;
    let frames = blocks.frames(range, &finalized, cancellation).await?;
    if frames.first().is_some_and(|frame| {
        frame.block.number.0 == next
            && amsterdam.is_none_or(|amsterdam| frame.block.timestamp < amsterdam)
    }) {
        return Ok(Round::BeforeFork);
    }
    let mut pushed = 0;
    for frame in &frames {
        let Some(block) = retro_block(frame)? else {
            break;
        };
        tail.push(&block)?;
        pushed += 1;
    }
    Ok(Round::Pushed(pushed))
}

/// `frame` as a tail takes it: the access list a peer sent, as the frame's
/// state diffs, and the state root of its header. `None` for a frame
/// without its list, such as one from before Amsterdam.
pub(super) fn retro_block(frame: &BlockFrame) -> Result<Option<RetroBlock>> {
    let number = frame.block.number.0;
    let Material::Complete(diffs) = &frame.state_diffs else {
        return Ok(None);
    };
    let Material::Complete(header) = &frame.header else {
        bail!("block {number} came without its header");
    };
    let Some(state_root) = header.state_root(&frame.block) else {
        bail!("block {number} came with another block's header, or none");
    };
    Ok(Some(RetroBlock {
        number,
        hash: frame.block.hash,
        parent_hash: frame.block.parent_hash,
        timestamp: frame.block.timestamp,
        state_root,
        diffs: diffs.clone(),
    }))
}

/// When `chain` activates Amsterdam, in Unix seconds: `None` when it has
/// not scheduled it.
///
/// # Errors
///
/// Returns an error when the chain has no execution schedule.
pub(crate) fn amsterdam(chain: &leani_chain::Chain) -> Result<Option<u64>> {
    use reth_chainspec::{EthereumHardfork, ForkCondition, Hardforks as _};

    Ok(
        match leani_chain::execution_chain_spec(chain)?.fork(EthereumHardfork::Amsterdam) {
            ForkCondition::Timestamp(timestamp) => Some(timestamp),
            _ => None,
        },
    )
}

/// The finalized blocks the node holds since it followed them, and else
/// those execution peers send, each header chain proven back from the newest
/// block the chain follower's verified finality named.
pub(crate) struct PeerTailBlocks {
    pub(crate) source: Arc<leani_source_p2p::RethP2pSource>,
    pub(crate) store: leani_store_sqlite::SqliteStore,
    pub(crate) anchors: tokio::sync::watch::Receiver<Option<VerifiedFinalityAnchor>>,
    pub(crate) chain_id: ChainId,
}

/// The frames of `retained`, from block `start` on, that the tail takes as
/// the store holds them: each finalized, the child of the one before, and
/// with the access list its own header commits to. They end before the
/// first that is not.
fn verified_retained_prefix(retained: Vec<BlockFrame>, start: u64) -> Vec<BlockFrame> {
    let mut prefix: Vec<BlockFrame> = Vec::new();
    for (expected, frame) in (start..).zip(retained) {
        let (Material::Complete(header), Material::Complete(diffs)) =
            (&frame.header, &frame.state_diffs)
        else {
            break;
        };
        // A header from before Amsterdam commits to no list, so nothing
        // checks the diffs its frame came with.
        let Some(Some(committed)) = header.block_access_list_hash(&frame.block) else {
            break;
        };
        if frame.block.number.0 != expected
            || !frame.finality.satisfies(Finality::Finalized)
            || prefix
                .last()
                .is_some_and(|parent| frame.block.parent_hash != parent.block.hash)
            || alloy_primitives::keccak256(leani_primitives::StateDiff::block_access_list(diffs))
                != committed
        {
            break;
        }
        prefix.push(frame);
    }
    prefix
}

impl PeerTailBlocks {
    /// What peers hold from `first` up to `finalized`'s block.
    fn history(
        &self,
        first: BlockNumber,
        finalized: &P2pHistoryAnchor,
    ) -> Result<leani_source_p2p::RethP2pHistorySource> {
        // The live session's peers, as the processors' history bridge borrows
        // them: a session of its own would advertise the finalized block as
        // the node's head.
        Ok(leani_source_p2p::RethP2pHistorySource::from_live_source(
            self.source.as_ref().clone(),
            BlockRange::new(first, finalized.block.number)?,
            finalized.clone(),
        )?)
    }

    /// The blocks from `first` up to `finalized`'s, in order, to execute.
    pub(super) async fn execution_blocks(
        &self,
        first: BlockNumber,
        finalized: &P2pHistoryAnchor,
        cancellation: &CancellationToken,
    ) -> Result<BoxStream<'static, Result<Vec<Block>, SourceError>>> {
        Ok(self
            .history(first, finalized)?
            .execution_blocks(
                BlockRange::new(first, finalized.block.number)?,
                FEED_BUDGET,
                cancellation.clone(),
            )
            .await?)
    }

    /// The frames of `range` peers send, as [`TailBlocks::frames`] gives them.
    async fn peer_frames(
        &self,
        range: BlockRange,
        finalized: &P2pHistoryAnchor,
        cancellation: &CancellationToken,
    ) -> Result<Vec<BlockFrame>> {
        let history = self.history(range.start(), finalized)?;
        let request = leani_source_api::DataRequest {
            chain_id: self.chain_id,
            range,
            required: CapabilitySet::of(Capability::Header).with(Capability::StateDiffs),
            log_fields: leani_primitives::LogFieldSet::NONE,
            allow_filtered: false,
            projection: leani_source_api::FieldProjection::default(),
            filters: leani_source_api::FilterSet::default(),
            minimum_finality: Finality::Finalized,
            verification_policy: leani_source_api::VerificationPolicy::CompleteCryptographic,
            sparse: false,
        };
        let plan = history
            .plan(&request)
            .await
            .context("plan the tail's blocks")?;
        let mut frames = Vec::new();
        for chunk in &plan.chunks {
            frames.extend(
                history
                    .open(chunk, FEED_BUDGET, cancellation.clone())
                    .await
                    .context("read the tail's blocks")?
                    .try_collect::<Vec<_>>()
                    .await
                    .context("read the tail's blocks")?,
            );
        }
        Ok(frames)
    }
}

#[async_trait::async_trait]
impl TailBlocks for PeerTailBlocks {
    async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>> {
        Ok((*self.anchors.borrow()).map(super::chain_follower::history_anchor))
    }

    async fn frames(
        &self,
        range: BlockRange,
        finalized: &P2pHistoryAnchor,
        cancellation: &CancellationToken,
    ) -> Result<Vec<BlockFrame>> {
        let mut frames = match self
            .store
            .recent_frames(self.chain_id, range, FEED_BUDGET.max_input_bytes)
            .await
        {
            Ok(retained) => verified_retained_prefix(retained, range.start().0),
            Err(error) => {
                warn!(
                    error = %error,
                    start = range.start().0,
                    "could not read the blocks the node holds for the archive's tail: asking peers"
                );
                Vec::new()
            }
        };
        let Some(missing) = (range.start().0..=range.end().0).nth(frames.len()) else {
            return Ok(frames);
        };
        let missing = BlockRange::new(BlockNumber(missing), range.end())?;
        match self.peer_frames(missing, finalized, cancellation).await {
            Ok(sent) => frames.extend(sent),
            // The blocks the node held are taken: the round after asks peers
            // again, and reports what they fail with.
            Err(_) if !frames.is_empty() => {}
            Err(error) => return Err(error),
        }
        Ok(frames)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use leani_primitives::{BlockHash, BlockRef, ConsensusAnchor, HeaderEnvelope, StateDiff};
    use leani_retro_bal::ManifestBase;

    use super::*;

    /// A canonical RLP header of block `number` after `parent`, at its
    /// [`timestamp`], with the state root `[number as u8; 32]`.
    /// The header of block `number` after `parent`. With `list`, it commits
    /// to the access list of that hash, as a header from Amsterdam on does.
    fn header_rlp(number: u64, parent: BlockHash, list: Option<[u8; 32]>) -> Vec<u8> {
        let string = |bytes: &[u8]| -> Vec<u8> {
            match bytes {
                [byte] if *byte < 0x80 => vec![*byte],
                _ if bytes.len() <= 55 => {
                    let mut out = vec![0x80 + u8::try_from(bytes.len()).expect("short")];
                    out.extend_from_slice(bytes);
                    out
                }
                _ => {
                    let length = u16::try_from(bytes.len()).expect("length").to_be_bytes();
                    let mut out = vec![0xb9];
                    out.extend_from_slice(&length);
                    out.extend_from_slice(bytes);
                    out
                }
            }
        };
        let integer = |value: u64| {
            let bytes = value.to_be_bytes();
            string(&bytes[bytes.iter().position(|byte| *byte != 0).unwrap_or(8)..])
        };
        let state_root = [u8::try_from(number % 256).expect("byte"); 32];
        let fields = [
            string(parent.as_array()),
            string(&[0x1d; 32]),
            string(&[0; 20]),
            string(&state_root),
            string(&[0; 32]),
            string(&[0; 32]),
            string(&[0; 256]),
            integer(0),
            integer(number),
            integer(30_000_000),
            integer(0),
            integer(timestamp(number)),
            string(&[]),
            string(&[0; 32]),
            string(&[0; 8]),
        ]
        .into_iter()
        // The fields London to Prague added come before the list's hash.
        .chain(list.into_iter().flat_map(|list| {
            [
                integer(7),
                string(&[0; 32]),
                integer(0),
                integer(0),
                string(&[0; 32]),
                string(&[0; 32]),
                string(&list),
            ]
        }))
        .collect::<Vec<_>>()
        .concat();
        let length = u16::try_from(fields.len()).expect("length").to_be_bytes();
        let mut header = vec![0xf9];
        header.extend_from_slice(&length);
        header.extend(fields);
        header
    }

    fn timestamp(number: u64) -> u64 {
        1_700_000_000 + 12 * number
    }

    /// An empty access list: its block changed nothing.
    const EMPTY_LIST: [u8; 1] = [0xc0];

    /// Block `number`'s frame after `parent`, whose header commits to an
    /// empty access list: with that list unless `listed` is false.
    fn frame(number: u64, parent: BlockHash, listed: bool) -> BlockFrame {
        let committed = alloy_primitives::keccak256(EMPTY_LIST).0;
        let rlp = header_rlp(number, parent, Some(committed));
        let block = BlockRef {
            number: BlockNumber(number),
            hash: BlockHash::new(alloy_primitives::keccak256(&rlp).0),
            parent_hash: parent,
            timestamp: timestamp(number),
        };
        let mut frame = leani_testkit::fixture_frame(number, parent);
        frame.block = block;
        frame.header = Material::Complete(HeaderEnvelope {
            rlp: Some(rlp),
            transactions_root: None,
            receipts_root: None,
            withdrawals_root: None,
            fee_recipient: None,
            gas_limit: None,
            gas_used: None,
            base_fee_per_gas: None,
            blob_gas_used: None,
            excess_blob_gas: None,
            size_bytes: None,
            transaction_count: None,
            consensus_size_bytes: None,
        });
        frame.state_diffs = if listed {
            Material::Complete(StateDiff::from_block_access_list(&EMPTY_LIST).expect("list"))
        } else {
            Material::Missing(leani_primitives::MissingReason::TemporarilyUnavailable)
        };
        frame
    }

    /// The anchor verified finality names `block` with, at a beacon slot and
    /// root of its own.
    fn anchor(block: BlockRef) -> P2pHistoryAnchor {
        P2pHistoryAnchor {
            block,
            consensus: ConsensusAnchor {
                finality: Finality::Finalized,
                execution_block_hash: block.hash,
                beacon_slot: block.number.0 * 32,
                beacon_block_root: [5; 32],
            },
        }
    }

    /// Blocks after a release head, the frames the peers send of them, the
    /// newest finalized one, and the anchors their frames were asked from.
    #[derive(Default)]
    struct Scripted {
        frames: Mutex<Vec<BlockFrame>>,
        finalized: Mutex<Option<P2pHistoryAnchor>>,
        asked: Mutex<Vec<P2pHistoryAnchor>>,
    }

    #[async_trait::async_trait]
    impl TailBlocks for Scripted {
        async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>> {
            Ok(self.finalized.lock().expect("finalized").clone())
        }

        async fn frames(
            &self,
            range: BlockRange,
            finalized: &P2pHistoryAnchor,
            _: &CancellationToken,
        ) -> Result<Vec<BlockFrame>> {
            assert!(
                range.end() <= finalized.block.number,
                "finalized blocks only"
            );
            self.asked.lock().expect("asked").push(finalized.clone());
            Ok(self
                .frames
                .lock()
                .expect("frames")
                .iter()
                .filter(|frame| range.contains(frame.block.number))
                .cloned()
                .collect())
        }
    }

    /// The last block of a release that ends with a whole era.
    const HEAD: u64 = leani_retro_bal::BLOCKS_PER_ERA - 1;

    /// A tail continuing release head `head` in `directory`.
    fn tail_after(directory: &std::path::Path, head: &BlockFrame) -> Tail {
        Tail::open(
            directory,
            "sepolia",
            1,
            &ManifestBase {
                name: "sepolia-00000-aa.erarb".to_owned(),
                last_block: head.block.number.0,
                last_hash: alloy_primitives::B256::from(*head.block.hash.as_array()),
                content_root: alloy_primitives::B256::ZERO,
            },
        )
        .expect("tail")
    }

    /// Frames of blocks `first..=last`, each the child of the one before,
    /// the first the child of `parent`.
    fn chain(parent: BlockHash, first: u64, last: u64) -> Vec<BlockFrame> {
        let mut frames: Vec<BlockFrame> = Vec::new();
        for number in first..=last {
            let parent = frames.last().map_or(parent, |frame| frame.block.hash);
            frames.push(frame(number, parent, true));
        }
        frames
    }

    /// A tail takes the finalized blocks after its head in order, as far as
    /// finality goes, and a block whose list no peer sent waits for a later
    /// round, which takes it once a peer sends it.
    #[tokio::test]
    async fn a_tail_takes_finalized_blocks_and_waits_for_a_missing_list() {
        let directory = tempfile::tempdir().expect("tempdir");
        let head = frame(HEAD, BlockHash::new([9; 32]), true);
        let tail = tail_after(directory.path(), &head);
        let mut frames = chain(head.block.hash, HEAD + 1, HEAD + 11);
        frames[5].state_diffs =
            Material::Missing(leani_primitives::MissingReason::TemporarilyUnavailable);
        let scripted = Scripted {
            finalized: Mutex::new(Some(anchor(frames[8].block))),
            frames: Mutex::new(frames.clone()),
            ..Scripted::default()
        };
        let cancellation = CancellationToken::new();

        assert_eq!(
            feed_round(&tail, &scripted, Some(0), &cancellation)
                .await
                .expect("round"),
            Round::Pushed(5)
        );
        assert_eq!(tail.head(), (HEAD + 5, b256(&frames[4])));
        assert_eq!(
            feed_round(&tail, &scripted, Some(0), &cancellation)
                .await
                .expect("again"),
            Round::Pushed(0),
            "the sixth block's list is missing still"
        );
        scripted.frames.lock().expect("frames")[5] = frame(HEAD + 6, frames[4].block.hash, true);
        assert_eq!(
            feed_round(&tail, &scripted, Some(0), &cancellation)
                .await
                .expect("sent"),
            Round::Pushed(4),
            "up to the finalized ninth"
        );
        assert_eq!(tail.head(), (HEAD + 9, b256(&frames[8])));
        assert!(
            scripted
                .asked
                .lock()
                .expect("asked")
                .iter()
                .all(|asked| *asked == anchor(frames[8].block)),
            "each round's blocks are proven back from the anchor finality named"
        );
    }

    /// A tail whose next block is older than the Amsterdam fork can never
    /// take it, as only later blocks have access lists: it asks the peers
    /// nothing more while its head stays where it is.
    #[tokio::test(start_paused = true)]
    async fn a_tail_before_the_fork_waits_for_a_release_past_it() {
        let directory = tempfile::tempdir().expect("tempdir");
        let head = frame(HEAD, BlockHash::new([9; 32]), true);
        let tail = Arc::new(tail_after(directory.path(), &head));
        let mut frames = chain(head.block.hash, HEAD + 1, HEAD + 4);
        for frame in &mut frames[..2] {
            frame.state_diffs = Material::Missing(leani_primitives::MissingReason::Unsupported);
        }
        let fork = frames[2].block.timestamp;
        let scripted = Arc::new(Scripted {
            finalized: Mutex::new(Some(anchor(frames[3].block))),
            frames: Mutex::new(frames),
            ..Scripted::default()
        });
        assert_eq!(
            feed_round(
                &tail,
                scripted.as_ref(),
                Some(fork),
                &CancellationToken::new()
            )
            .await
            .expect("round"),
            Round::BeforeFork
        );
        assert_eq!(
            feed_round(&tail, scripted.as_ref(), None, &CancellationToken::new())
                .await
                .expect("round"),
            Round::BeforeFork,
            "a chain without Amsterdam has no lists at all"
        );
        let cancellation = CancellationToken::new();
        let feeding = tokio::spawn(feed_tail(
            tail.clone(),
            scripted.clone(),
            Some(fork),
            cancellation.clone(),
        ));
        while scripted.asked.lock().expect("asked").len() < 2 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(FEED_INTERVAL * 4).await;
        assert_eq!(
            scripted.asked.lock().expect("asked").len(),
            2,
            "nothing more is asked while the tail's next block is before the fork"
        );
        cancellation.cancel();
        feeding.await.expect("fed");
        assert_eq!(tail.head(), (HEAD, b256(&head)));
    }

    /// Peers refuse to plan access lists before the fork, as the P2P
    /// history bridge does: a tail whose newest finalized block is older
    /// than Amsterdam waits without asking them.
    #[tokio::test]
    async fn a_tail_asks_no_peer_while_finality_is_before_the_fork() {
        struct Refusing(P2pHistoryAnchor);

        #[async_trait::async_trait]
        impl TailBlocks for Refusing {
            async fn finalized(&self) -> Result<Option<P2pHistoryAnchor>> {
                Ok(Some(self.0.clone()))
            }

            async fn frames(
                &self,
                _: BlockRange,
                _: &P2pHistoryAnchor,
                _: &CancellationToken,
            ) -> Result<Vec<BlockFrame>> {
                bail!("the source lacks requested capabilities")
            }
        }

        let directory = tempfile::tempdir().expect("tempdir");
        let head = frame(HEAD, BlockHash::new([9; 32]), true);
        let tail = tail_after(directory.path(), &head);
        let finalized = chain(head.block.hash, HEAD + 1, HEAD + 4)[3].block;
        let refusing = Refusing(anchor(finalized));
        for amsterdam in [None, Some(finalized.timestamp + 1)] {
            assert_eq!(
                feed_round(&tail, &refusing, amsterdam, &CancellationToken::new())
                    .await
                    .expect("round"),
                Round::BeforeFork
            );
        }
    }

    /// A block of another branch than the tail's head is refused: the tail
    /// keeps its head.
    #[tokio::test]
    async fn a_block_of_another_branch_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let head = frame(HEAD, BlockHash::new([9; 32]), true);
        let tail = tail_after(directory.path(), &head);
        let other = chain(BlockHash::new([8; 32]), HEAD + 1, HEAD + 2);
        let scripted = Scripted {
            finalized: Mutex::new(Some(anchor(other[1].block))),
            frames: Mutex::new(other),
            ..Scripted::default()
        };
        assert!(
            feed_round(&tail, &scripted, Some(0), &CancellationToken::new())
                .await
                .is_err()
        );
        assert_eq!(tail.head(), (HEAD, b256(&head)));
    }

    /// A tail opens at the head of the first release a node reads and stays
    /// the one each newer release takes: a second would write the same
    /// directory.
    #[test]
    fn an_archive_keeps_the_tail_it_opened_with_its_first_release() {
        let directory = tempfile::tempdir().expect("tempdir");
        let published = super::super::archive::tests::corpus(directory.path(), 1);
        let mut release = leani_retro_bal::Manifest::read(&published)
            .expect("manifest")
            .expect("a corpus");
        release.files.retain(|file| {
            file.last_block - file.first_block + 1 == leani_retro_bal::BLOCKS_PER_ERA
        });
        let kept = std::sync::OnceLock::new();
        let at = directory.path().join("tail");
        let open = || {
            attach(
                leani_archive::Archive::open(&published).expect("archive"),
                &kept,
                &at,
                &release,
                1,
                true,
            )
            .expect("attach")
        };
        let first = open();
        let tail = kept.get().expect("kept").clone();
        assert_eq!(tail.head().0, HEAD);
        drop(open());
        assert!(
            Arc::ptr_eq(&tail, kept.get().expect("kept")),
            "the tail opened first"
        );
        drop(first);
    }

    /// A peer tail follows the anchors the chain follower publishes: none
    /// before its probe, then the probe's, then each newer finalized block,
    /// with its beacon slot and root.
    #[tokio::test(start_paused = true)]
    async fn a_peer_tail_follows_the_followers_anchors() {
        use super::super::chain_follower::tests::{
            Attempt, ROOT, ScriptedFinality, anchor, finalized, follower, probes, until,
        };

        // A paused clock runs out the wait for the store's first connection.
        tokio::time::resume();
        let directory = tempfile::tempdir().expect("tempdir");
        let store = leani_store_sqlite::SqliteStore::open(leani_store_sqlite::StoreConfig::new(
            directory.path().join("leani.sqlite"),
        ))
        .await
        .expect("store");
        tokio::time::pause();
        let cancellation = CancellationToken::new();
        let (upstream, events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, _) = probes(vec![upstream.clone()]);
        let follower = follower(probe, &cancellation);
        let blocks = PeerTailBlocks {
            source: follower.execution().clone(),
            store,
            anchors: follower.anchors().expect("verified finality"),
            chain_id: ChainId(1),
        };
        assert!(blocks.finalized().await.expect("finalized").is_none());

        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        until("the probe's anchor", || blocks.anchors.borrow().is_some()).await;
        let probed = blocks
            .finalized()
            .await
            .expect("finalized")
            .expect("the probe's");
        assert_eq!(
            (
                probed.block.number.0,
                probed.block.hash,
                probed.consensus.beacon_slot
            ),
            (10, anchor(10, 64, ROOT).execution_block_hash, 64)
        );
        events[0].send(Ok(finalized(20, 96, ROOT))).expect("event");
        until("a newer anchor", || {
            blocks
                .anchors
                .borrow()
                .is_some_and(|newest| newest.execution_block_number == 20)
        })
        .await;
        let newer = blocks
            .finalized()
            .await
            .expect("finalized")
            .expect("a newer one");
        assert_eq!(
            (
                newer.block.number.0,
                newer.consensus.beacon_slot,
                newer.consensus.beacon_block_root
            ),
            (20, 96, ROOT)
        );
        assert_eq!(newer.consensus.execution_block_hash, newer.block.hash);
        cancellation.cancel();
    }

    /// A header that is not the block's is refused.
    #[test]
    fn a_frame_with_another_blocks_header_is_refused() {
        let mut frame = frame(100, BlockHash::new([9; 32]), true);
        assert!(retro_block(&frame).expect("its header").is_some());
        frame.block.timestamp += 1;
        assert!(retro_block(&frame).is_err());
    }

    /// The tail of a release that publishes the runs of the era its
    /// publisher is writing continues after the newest of them.
    #[test]
    fn a_tail_continues_the_newest_run_of_a_release() {
        let directory = tempfile::tempdir().expect("tempdir");
        let published = super::super::archive::tests::corpus(directory.path(), 1);
        let release = leani_retro_bal::Manifest::read(&published)
            .expect("manifest")
            .expect("a corpus");
        let newest = release.files.last().expect("a run").last_block;
        assert!(
            newest > HEAD,
            "the release ends in the era after its whole one"
        );
        let kept = std::sync::OnceLock::new();
        let archive = attach(
            leani_archive::Archive::open(&published).expect("archive"),
            &kept,
            &directory.path().join("tail"),
            &release,
            1,
            true,
        )
        .expect("attach");
        assert_eq!(kept.get().expect("kept").next_block(), newest + 1);
        assert_eq!(archive.head(), newest);
    }

    /// The tail takes the blocks the node holds while each is finalized,
    /// follows the one before, and comes with the access list its header
    /// commits to: not one of another list, nor one whose header commits to
    /// none.
    #[test]
    fn a_held_block_is_taken_only_finalized_in_order_and_with_its_headers_list() {
        let finalized = |number: u64, parent: BlockHash| {
            let mut frame = frame(number, parent, true);
            frame.finality = Finality::Finalized;
            frame
        };
        let first = finalized(100, BlockHash::new([9; 32]));
        let second = finalized(101, first.block.hash);
        let third = finalized(102, second.block.hash);
        let taken = |third: BlockFrame, start: u64| {
            verified_retained_prefix(vec![first.clone(), second.clone(), third], start)
                .iter()
                .map(|frame| frame.block.number.0)
                .collect::<Vec<_>>()
        };
        assert_eq!(taken(third.clone(), 100), [100, 101, 102]);
        assert_eq!(taken(third.clone(), 99), [0_u64; 0], "another first block");

        let mut attested = third.clone();
        attested.finality = Finality::Attested;
        assert_eq!(taken(attested, 100), [100, 101]);

        assert_eq!(
            taken(finalized(102, first.block.hash), 100),
            [100, 101],
            "a block of another parent"
        );

        // A frame of block 102 whose header commits to `list`.
        let under = |list: Option<[u8; 32]>| {
            let mut frame = third.clone();
            let rlp = header_rlp(102, second.block.hash, list);
            frame.block.hash = BlockHash::new(alloy_primitives::keccak256(&rlp).0);
            let Material::Complete(header) = &mut frame.header else {
                unreachable!("a frame comes with its header");
            };
            header.rlp = Some(rlp);
            frame
        };
        assert_eq!(taken(under(Some([7; 32])), 100), [100, 101], "another list");
        assert_eq!(taken(under(None), 100), [100, 101], "no list");
    }

    fn b256(frame: &BlockFrame) -> alloy_primitives::B256 {
        alloy_primitives::B256::from(*frame.block.hash.as_array())
    }
}
