//! Follows the chain's newest blocks on the flat state: the state holds the
//! finalized ones, and each block after them is a layer in memory over it,
//! which a reorg drops and finality writes.

mod block;
mod hot;
#[cfg(test)]
mod tests;

use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, PoisonError, RwLock, RwLockReadGuard},
};

use alloy_consensus::Header;
use alloy_primitives::B256;
use reth_chainspec::ChainSpec;
use reth_ethereum_primitives::Block;
use reth_primitives_traits::RecoveredBlock;

use crate::{
    Head, Replay, ReplayError, StateReader,
    flat::{Changes, FlatState, Layer, View},
};

pub(crate) use hot::HotBlock;

use hot::Hot;

pub use block::execution_block;

/// Blocks held in memory while they wait for finality: about three and a half
/// hours of Mainnet's.
pub const MAX_UNFINALIZED_BLOCKS: usize = 1_024;

/// The state after the last finalized block and after each block since, for
/// readers on any thread. Cheap to clone. The default holds no block until a
/// [`Follower`] is opened with it.
#[derive(Clone, Debug, Default)]
pub struct HeadState(Arc<RwLock<Held>>);

#[derive(Debug, Default)]
struct Held {
    hot: Hot,
    /// The last block the flat state holds, and then each block after it.
    states: VecDeque<State>,
}

/// The state after one block.
#[derive(Clone, Debug)]
struct State {
    head: Arc<Head>,
    /// Unknown for the block a flat state was opened at.
    header: Option<Arc<Header>>,
    view: View,
}

/// A block whose state is held. Its reader keeps reading that state while
/// the chain moves on.
#[derive(Debug)]
pub struct HeldBlock {
    pub hash: B256,
    /// `None` for the block the flat state held when it was opened.
    pub header: Option<Arc<Header>>,
    pub state: StateReader,
}

impl HeadState {
    fn held(&self) -> RwLockReadGuard<'_, Held> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Block `number`, or `None` when it is from before the last finalized
    /// block or after the newest.
    #[must_use]
    pub fn block(&self, number: u64) -> Option<HeldBlock> {
        let held = self.held();
        let first = held.states.front()?.head.number;
        let index = usize::try_from(number.checked_sub(first)?).ok()?;
        let state = held.states.get(index)?;
        Some(HeldBlock {
            hash: state.head.hash(),
            header: state.header.clone(),
            state: state
                .view
                .reader(state.head.clone())
                .with_hot(held.hot.at(state.head.hash())),
        })
    }

    /// The number and hash of the newest block.
    #[must_use]
    pub fn newest(&self) -> Option<(u64, B256)> {
        let held = self.held();
        held.states
            .back()
            .map(|state| (state.head.number, state.head.hash()))
    }
}

/// Executes the chain's newest blocks and writes those that became final. An
/// error leaves it and its [`HeadState`] as they were.
#[derive(Debug)]
pub struct Follower {
    replay: Replay,
    /// The blocks after the flat state's head, oldest first.
    layers: VecDeque<Arc<Layer>>,
    state: HeadState,
}

impl Follower {
    /// Follow on the state under `path`, which a replay or an import left,
    /// executing on `threads` threads, and show readers of `state` its
    /// blocks.
    ///
    /// # Errors
    ///
    /// Returns an error when `path` holds no state or it cannot be opened.
    pub fn open(
        path: &Path,
        chain: Arc<ChainSpec>,
        threads: usize,
        state: HeadState,
    ) -> Result<Self, ReplayError> {
        if !FlatState::holds_state(path) {
            return Err(ReplayError::Corrupt(format!(
                "{} holds no state",
                path.display()
            )));
        }
        let follower = Self {
            replay: Replay::open(path, chain, threads)?,
            layers: VecDeque::new(),
            state,
        };
        follower.publish(&VecDeque::from([(follower.finalized()?, None)]))?;
        follower.restart_hot();
        Ok(follower)
    }

    /// What readers read.
    #[must_use]
    pub const fn state(&self) -> &HeadState {
        &self.state
    }

    /// The last block the flat state holds.
    ///
    /// # Errors
    ///
    /// Returns an error when the state holds no block.
    pub fn finalized(&self) -> Result<Head, ReplayError> {
        self.replay.head()
    }

    /// The hash held for block `number`, `None` outside the blocks held.
    #[must_use]
    pub fn hash(&self, number: u64) -> Option<B256> {
        self.state.block(number).map(|block| block.hash)
    }

    /// Execute `block`, the newest one's child, and check it against its
    /// header.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Discontinuous`] for another block,
    /// [`ReplayError::Unfinalized`] once [`MAX_UNFINALIZED_BLOCKS`] wait for
    /// finality, and the execution error of a block that does not match its
    /// header.
    pub fn apply(&mut self, block: &RecoveredBlock<Block>) -> Result<(), ReplayError> {
        if self.layers.len() >= MAX_UNFINALIZED_BLOCKS {
            return Err(ReplayError::Unfinalized);
        }
        let mut blocks = self.blocks();
        let (newest, _) = self
            .state
            .newest()
            .ok_or_else(|| ReplayError::Corrupt("the state holds no block".to_owned()))?;
        let newest = self
            .state
            .block(newest)
            .ok_or_else(|| ReplayError::Corrupt("the newest block is gone".to_owned()))?;
        let mut batch = self.replay.batch_on(newest.state);
        batch.execute(block)?;
        let (layer, head) = batch.into_layer()?;
        let (layer, hash) = (Arc::new(layer), head.hash());
        self.layers.push_back(layer.clone());
        blocks.push_back((head, Some(Arc::new(block.header().clone()))));
        self.publish(&blocks).inspect_err(|_| {
            self.layers.pop_back();
        })?;
        let hot = self.state.held().hot.clone();
        hot.advance(newest.hash, hash, &layer)
    }

    /// Execute `blocks`, which are final and follow the last finalized one,
    /// and write them to the flat state at once: for a node that catches up,
    /// whose readers see only the last of them.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Unfinalized`] while a block waits for finality,
    /// and else the errors of [`Self::apply`].
    pub fn replay(&mut self, blocks: &[RecoveredBlock<Block>]) -> Result<(), ReplayError> {
        if !self.layers.is_empty() {
            return Err(ReplayError::Unfinalized);
        }
        let Some(last) = blocks.last() else {
            return Ok(());
        };
        let mut batch = self.replay.batch()?;
        for block in blocks {
            batch.execute(block)?;
        }
        let head = batch.commit()?;
        self.publish(&VecDeque::from([(
            head,
            Some(Arc::new(last.header().clone())),
        )]))?;
        self.restart_hot();
        Ok(())
    }

    /// Write what the final blocks up to `head` left, as `fill` names it, in
    /// place of executing them: `head` is a later block of the same chain,
    /// and no block after the last finalized one may be held.
    ///
    /// # Errors
    ///
    /// Returns an error when a block after the finalized one is held, `head`
    /// is no later one, `fill` fails, or the state cannot be written.
    pub fn advance<E: From<ReplayError>>(
        &mut self,
        head: Head,
        threads: usize,
        fill: impl FnOnce(&mut Changes<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let finalized = self.replay.head()?.number;
        if !self.layers.is_empty() || head.number <= finalized {
            return Err(ReplayError::Discontinuous {
                number: head.number,
                head: finalized,
            }
            .into());
        }
        let mut changes = self.replay.state.changes();
        fill(&mut changes)?;
        changes.write(&head, threads)?;
        self.publish(&VecDeque::from([(head, None)]))?;
        self.restart_hot();
        Ok(())
    }

    /// Keep what is read of the newest block from here on.
    fn restart_hot(&self) {
        let held = self.state.held();
        if let Some(newest) = held.states.back() {
            held.hot.reset(newest.head.hash());
        }
    }

    /// Forget the blocks after `number`.
    ///
    /// # Errors
    ///
    /// Returns an error when `number` is from before the last finalized
    /// block, whose state is not held.
    pub fn revert_to(&mut self, number: u64) -> Result<(), ReplayError> {
        let finalized = self.replay.head()?.number;
        let kept = number
            .checked_sub(finalized)
            .and_then(|kept| usize::try_from(kept).ok())
            .ok_or(ReplayError::Discontinuous {
                number,
                head: finalized,
            })?;
        let mut blocks = self.blocks();
        blocks.truncate(kept + 1);
        self.publish(&blocks)?;
        self.layers.truncate(kept);
        self.restart_hot();
        Ok(())
    }

    /// Write the blocks through `number`, which are final, to the flat state.
    /// Nothing for a block it already holds.
    ///
    /// # Errors
    ///
    /// Returns an error when `number` is after the newest block, or the state
    /// cannot be written.
    pub fn finalize(&mut self, number: u64) -> Result<(), ReplayError> {
        let finalized = self.replay.head()?.number;
        let Some(count) = number.checked_sub(finalized).filter(|count| *count > 0) else {
            return Ok(());
        };
        let mut blocks = self.blocks();
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        let (head, _) = blocks
            .get(count)
            .cloned()
            .ok_or(ReplayError::Discontinuous {
                number,
                head: finalized,
            })?;
        let final_layers: Vec<_> = self.layers.range(..count).cloned().collect();
        self.replay.state.commit_layers(&final_layers, &head)?;
        self.layers.drain(..count);
        blocks.drain(..count);
        self.publish(&blocks)
    }

    /// The flat state's block and then each one after it.
    fn blocks(&self) -> VecDeque<(Head, Option<Arc<Header>>)> {
        self.state
            .held()
            .states
            .iter()
            .map(|state| (Head::clone(&state.head), state.header.clone()))
            .collect()
    }

    /// Show readers `blocks`: the flat state's, and then those its oldest
    /// layers reach. Every one reads the flat state's runs as they are now, so
    /// the files a compaction replaced are let go.
    fn publish(&self, blocks: &VecDeque<(Head, Option<Arc<Header>>)>) -> Result<(), ReplayError> {
        let flat = self.replay.state.reader()?;
        let mut layers = Vec::with_capacity(blocks.len());
        let mut added = self.layers.iter();
        let mut states = VecDeque::with_capacity(blocks.len());
        for (index, (head, header)) in blocks.iter().enumerate() {
            if index > 0 {
                layers.splice(0..0, added.next().cloned());
            }
            states.push_back(State {
                head: Arc::new(head.clone()),
                header: header.clone(),
                view: flat.over(layers.clone(), head.clone()).view(),
            });
        }
        self.state
            .0
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .states = states;
        Ok(())
    }
}
