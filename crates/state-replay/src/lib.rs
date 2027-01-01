//! Re-executes Ethereum history from genesis on a flat state to regenerate
//! each block's access list (`leani.retro-bal.account.v1`), for blocks no
//! header commits a list for.
//!
//! The state is only what executing the next block reads: the latest value
//! of every account and slot, without a trie, so state roots are taken from
//! headers, not recomputed. Each block is checked against its header's gas,
//! receipts root (from Byzantium), logs bloom, requests hash and, from
//! Amsterdam, access list hash.

mod codec;
mod execute;
mod flat;
mod head;
mod predict;
mod speculate;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod watch;

use std::{collections::VecDeque, path::Path, sync::Arc};

use reth_chainspec::ChainSpec;
use reth_ethereum_primitives::Block;
use reth_primitives_traits::{RecoveredBlock, SealedBlock};
use thiserror::Error;

use execute::Executor;

pub use codec::{Head, RECENT_BLOCKS};
pub use execute::{Ahead, BlockStats, ExecutedBlock, OwnedSlots, UncheckedBlock, genesis_diffs};
pub use flat::{Changes, FlatState, Import, ImportPart, Snapshot, StateReader, retry_busy};
pub use head::{Follower, HeadState, HeldBlock, MAX_UNFINALIZED_BLOCKS, execution_block};

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("state directory: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt state: {0}")]
    Corrupt(String),
    #[error("BLOCKHASH reads block {0}, which is not one of the last 256")]
    UnknownBlockHash(u64),
    #[error("block {number} does not follow the state's head {head}")]
    Discontinuous { number: u64, head: u64 },
    #[error("block {number}: {reason}")]
    Execution { number: u64, reason: String },
    #[error("block {0} has a transaction whose sender cannot be recovered")]
    Sender(u64),
    #[error("block {number} cannot be executed from its frame: {reason}")]
    Frame { number: u64, reason: &'static str },
    #[error("{MAX_UNFINALIZED_BLOCKS} blocks wait for finality")]
    Unfinalized,
}

/// A flat state and the chain whose blocks it executes.
#[derive(Debug)]
pub struct Replay {
    state: FlatState,
    executor: Executor,
}

impl Replay {
    /// Open the state under `path`, writing `chain`'s genesis on first use,
    /// to execute blocks on `threads` threads: one executes a block's
    /// transactions in order, the others execute them ahead of their turn,
    /// which changes how fast a block executes and nothing of its result.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be opened or written.
    pub fn open(path: &Path, chain: Arc<ChainSpec>, threads: usize) -> Result<Self, ReplayError> {
        let state = FlatState::open(path)?;
        match state.head() {
            Some(head) if head.number == 0 && head.hash() != chain.genesis_hash() => {
                return Err(ReplayError::Corrupt(format!(
                    "the state holds genesis {}, not this chain's",
                    head.hash()
                )));
            }
            Some(_) => {}
            None => {
                state.write_genesis(&chain)?;
            }
        }
        Ok(Self {
            state,
            executor: Executor::new(chain, threads),
        })
    }

    /// The last block whose writes the state holds.
    ///
    /// # Errors
    ///
    /// Returns an error when the state holds no block.
    pub fn head(&self) -> Result<Head, ReplayError> {
        self.state
            .head()
            .ok_or_else(|| ReplayError::Corrupt("the state holds no block".to_owned()))
    }

    /// Make the commit [`Batch::commit_pending`] wrote the state's head,
    /// durably; without one, nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be written.
    pub fn release(&self) -> Result<(), ReplayError> {
        self.state.release()
    }

    /// Start executing blocks after the head, a pending commit's included.
    /// The batch keeps every write in memory until [`Batch::commit`];
    /// dropping it keeps none.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be read.
    pub fn batch(&self) -> Result<Batch<'_>, ReplayError> {
        Ok(self.batch_on(self.state.reader()?))
    }

    /// Start executing blocks after the head of `reader`.
    fn batch_on(&self, reader: StateReader) -> Batch<'_> {
        let head = reader.head();
        let state = speculate::ReplayState::new(reader);
        Batch {
            replay: self,
            overlay: Arc::default(),
            announced: Announced {
                executor: &self.executor,
                jobs: VecDeque::new(),
                head: head.clone(),
            },
            head,
            state,
            ahead: Ahead::default(),
        }
    }
}

/// Blocks executed on one view of the state, committed together.
#[derive(Debug)]
pub struct Batch<'a> {
    replay: &'a Replay,
    head: Head,
    state: speculate::ReplayState,
    /// What the batch's executed blocks wrote, for the workers.
    overlay: Arc<speculate::Overlay>,
    announced: Announced<'a>,
    ahead: Ahead,
}

/// The blocks a batch announced and has not executed, which the workers
/// forget when the batch ends.
#[derive(Debug)]
struct Announced<'a> {
    executor: &'a Executor,
    jobs: VecDeque<Arc<speculate::Job>>,
    /// The batch's head once they are executed.
    head: Head,
}

impl Drop for Announced<'_> {
    fn drop(&mut self) {
        self.executor.forget(&self.jobs);
    }
}

impl Batch<'_> {
    /// The last block executed, committed or not.
    #[must_use]
    pub const fn head(&self) -> &Head {
        &self.head
    }

    /// How the batch's in-order execution went with its workers since the
    /// batch began.
    #[must_use]
    pub const fn ahead(&self) -> Ahead {
        self.ahead
    }

    /// The keys the batch's in-order execution looked up in the state's
    /// runs, each the first time it read them, and the time that took.
    #[must_use]
    pub fn lookups(&self) -> (u64, std::time::Duration) {
        self.state.reader().lookups()
    }

    /// Accounts and slots the batch changed, which it holds in memory until
    /// [`Batch::commit`].
    #[must_use]
    pub fn changes(&self) -> usize {
        self.state.bundle.size_hint()
    }

    /// Execute `block`, the head's child, and check it against its header.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Discontinuous`] for another block, and the
    /// execution error of a block that does not match its header, after
    /// which the batch must be dropped.
    pub fn execute(&mut self, block: &RecoveredBlock<Block>) -> Result<ExecutedBlock, ReplayError> {
        self.execute_unchecked(block)?.check(block)
    }

    /// Let the workers start on `block` before its turn: it follows the
    /// blocks executed and announced so far, and executes after them. Call
    /// it from the thread that executes the batch's blocks.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Discontinuous`] for another block.
    pub fn announce(&mut self, block: &RecoveredBlock<Block>) -> Result<(), ReplayError> {
        let after = &self.announced.head;
        if block.number != after.number + 1 || block.parent_hash != after.hash() {
            return Err(ReplayError::Discontinuous {
                number: block.number,
                head: after.number,
            });
        }
        let flat = self.state.reader().view();
        let before = self.announced.jobs.iter().cloned().collect();
        let job = self
            .replay
            .executor
            .job(block, after.clone(), &self.overlay, flat, before);
        self.replay.executor.announce(&job);
        self.announced.head.advance(block.hash());
        self.announced.jobs.push_back(job);
        Ok(())
    }

    /// Execute `block`, the head's child, which becomes the batch's head
    /// before [`UncheckedBlock::check`] holds it against its header: the
    /// check may run on another thread while the batch executes on. Commit
    /// only once every block of the batch passed its check.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayError::Discontinuous`] for another block than the
    /// head's child or the first one announced, and an execution error for
    /// a block that cannot execute, after which the batch must be dropped.
    pub fn execute_unchecked(
        &mut self,
        block: &RecoveredBlock<Block>,
    ) -> Result<UncheckedBlock, ReplayError> {
        if self.announced.jobs.is_empty() {
            self.announce(block)?;
        }
        let job = self
            .announced
            .jobs
            .pop_front()
            .filter(|job| job.number == block.number && job.hash == block.hash())
            .ok_or(ReplayError::Discontinuous {
                number: block.number,
                head: self.head.number,
            })?;
        let (unchecked, ahead) = self.replay.executor.execute(&mut self.state, block, &job)?;
        self.state.reader().advance(block.hash());
        self.head.advance(block.hash());
        self.ahead.add(&ahead);
        Ok(unchecked)
    }

    /// Write every executed block's changes and make the last one the head.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be written; it then keeps the
    /// previous head.
    pub fn commit(mut self) -> Result<Head, ReplayError> {
        let bundle = std::mem::take(&mut self.state.bundle);
        drop(self.state);
        self.replay.state.commit(&bundle, &self.head)?;
        Ok(self.head)
    }

    /// Every executed block's changes, for readers over the batch's.
    fn into_layer(mut self) -> Result<(flat::Layer, Head), ReplayError> {
        let bundle = std::mem::take(&mut self.state.bundle);
        Ok((flat::Layer::of(&bundle)?, self.head))
    }

    /// Write every executed block's changes for the next batch to execute
    /// on at once, with the last one the head it continues; it becomes the
    /// state's head with [`Replay::release`], before which a restart resumes
    /// at the previous one.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be written or a commit is
    /// pending; it then keeps the previous head.
    pub fn commit_pending(mut self) -> Result<Head, ReplayError> {
        let bundle = std::mem::take(&mut self.state.bundle);
        drop(self.state);
        self.replay.state.commit_pending(&bundle, &self.head)?;
        Ok(self.head)
    }
}

/// Recover every transaction's sender, spreading blocks over `threads`
/// threads. Signatures are not held to EIP-2's low `s`, which blocks before
/// Homestead did not require: the blocks are canonical, their transactions
/// committed to by their headers.
///
/// # Errors
///
/// Returns [`ReplayError::Sender`] for the first block with an invalid
/// signature.
pub fn recover_senders(
    blocks: Vec<SealedBlock<Block>>,
    threads: usize,
) -> Result<Vec<RecoveredBlock<Block>>, ReplayError> {
    let per_worker = blocks.len().div_ceil(threads.max(1)).max(1);
    let mut chunks = Vec::new();
    let mut blocks = blocks.into_iter();
    loop {
        let chunk: Vec<_> = blocks.by_ref().take(per_worker).collect();
        if chunk.is_empty() {
            break;
        }
        chunks.push(chunk);
    }
    std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|chunk| {
                scope.spawn(move || {
                    chunk
                        .into_iter()
                        .map(|block| {
                            let number = block.number;
                            block
                                .try_recover_unchecked()
                                .map_err(|_| ReplayError::Sender(number))
                        })
                        .collect::<Result<Vec<_>, _>>()
                })
            })
            .collect();
        let mut recovered = Vec::new();
        for handle in handles {
            recovered.extend(
                handle
                    .join()
                    .map_err(|_| ReplayError::Corrupt("sender recovery panicked".to_owned()))??,
            );
        }
        Ok(recovered)
    })
}
