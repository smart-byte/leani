//! Bounded speculative reads between mapping and ordered reduction.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use leani_primitives::{Address, BlockFrame, BlockHash, BlockNumber};
use leani_processor_api::{
    ChainAccount, ChainState, EncodedDelta, Processor, ProcessorError, ReducedBlockChainState,
};
use tokio::sync::Semaphore;

use super::PRELOAD_READS;

/// How long a frame may warm, once it has its slot. A processor may run
/// its whole reduce here, and what a longer one read is held already when
/// the reducer repeats it.
const PRELOAD_WAIT: Duration = Duration::from_secs(60);
const MAX_FRAME_READS: usize = 1024;
// Most reads of calls run ahead are of state the chain already holds, and
// a block that reads many pools takes thousands of them.
const MAX_HINTED_READS: usize = 1 << 16;

#[derive(Debug)]
pub(super) struct Budget {
    frames: Semaphore,
}

impl Budget {
    pub(super) fn new(parallel: usize) -> Self {
        Self {
            frames: Semaphore::new(parallel),
        }
    }

    pub(super) fn available_permits(&self) -> usize {
        self.frames.available_permits()
    }

    /// Run `processor`'s preload of one mapped frame, once a frame slot is free.
    pub(super) async fn warm(
        self: &Arc<Self>,
        processor: &dyn Processor,
        chain: &Arc<dyn ChainState>,
        frame: &BlockFrame,
        delta: &EncodedDelta,
    ) {
        if !chain.wants_preload(frame.block.number) {
            return;
        }
        // A recipient lookup can need two block checks, an account and a slot.
        let logs = frame.logs.as_present().map_or(0, Vec::len);
        let reads = logs.saturating_mul(4).clamp(PRELOAD_READS, MAX_FRAME_READS);
        let Ok(_permit) = self.frames.acquire().await else {
            return;
        };
        let state = Arc::new(Preload {
            // One release for the frame: its calls must not mix two.
            chain: chain.pin_release().unwrap_or_else(|| chain.clone()),
            frame: Quota::new(reads),
        });
        let state = ReducedBlockChainState::new(state, frame.block.number);
        let warm = processor.preload_chain_state(frame, delta, &state);
        let _ = tokio::time::timeout(PRELOAD_WAIT, warm).await;
    }
}

#[derive(Debug)]
struct Quota {
    granted: Mutex<usize>,
    remaining: Semaphore,
}

impl Quota {
    fn new(limit: usize) -> Self {
        Self {
            granted: Mutex::new(limit),
            remaining: Semaphore::new(limit),
        }
    }

    fn raise(&self, estimate: usize) {
        let mut granted = self.granted.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = *granted;
        *granted = previous.max(estimate);
        self.remaining.add_permits(*granted - previous);
    }
}

#[derive(Debug)]
struct Preload {
    chain: Arc<dyn ChainState>,
    frame: Quota,
}

impl Preload {
    fn admit(&self) -> Result<(), ProcessorError> {
        self.frame
            .remaining
            .try_acquire()
            .map_err(|_| ProcessorError::Unavailable("preload read budget exhausted".to_owned()))?
            .forget();
        Ok(())
    }
}

#[async_trait::async_trait]
impl ChainState for Preload {
    fn hint_preload_reads(&self, reads: usize) {
        self.frame.raise(reads.min(MAX_HINTED_READS));
    }

    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<ChainAccount, ProcessorError> {
        self.admit()?;
        self.chain.account(address, block).await
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        self.admit()?;
        self.chain.storage(address, slot, block).await
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        self.admit()?;
        self.chain.code(address, block).await
    }

    async fn block_hash(&self, block: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        self.admit()?;
        self.chain.block_hash(block).await
    }

    async fn block_timestamp(&self, block: BlockNumber) -> Result<Option<u64>, ProcessorError> {
        self.admit()?;
        self.chain.block_timestamp(block).await
    }

    async fn changes(
        &self,
        address: Address,
        scope: leani_processor_api::ChangeScope,
        blocks: leani_primitives::BlockRange,
        limit: usize,
    ) -> Result<leani_processor_api::StateChanges, ProcessorError> {
        self.admit()?;
        self.chain.changes(address, scope, blocks, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RuntimeError;

    #[tokio::test]
    async fn dropping_the_group_aborts_a_pending_preload() {
        let (guard, dropped) = tokio::sync::oneshot::channel::<()>();
        let mut group = Box::pin(super::super::during_flush(async move {
            let _guard = guard;
            futures::future::pending::<Result<(), RuntimeError>>().await
        }));
        assert!(futures::poll!(&mut group).is_pending());
        drop(group);
        tokio::time::timeout(std::time::Duration::from_secs(2), dropped)
            .await
            .expect("preload cancelled")
            .expect_err("guard dropped");
    }

    /// No kind of read is free: a frame's allowance bounds them all.
    #[tokio::test]
    async fn every_read_counts_against_its_frame() {
        let state = Preload {
            chain: Arc::new(leani_testkit::MemoryChainState::default()),
            frame: Quota::new(6),
        };
        let (address, block) = (Address::ZERO, BlockNumber(1));
        let blocks = leani_primitives::BlockRange::single(block);
        let scope = leani_processor_api::ChangeScope::Account;
        let _ = state.account(address, block).await;
        let _ = state.storage(address, [0; 32], block).await;
        let _ = state.code(address, block).await;
        let _ = state.block_hash(block).await;
        let _ = state.block_timestamp(block).await;
        let _ = state.changes(address, scope, blocks, 1).await;
        assert_eq!(state.frame.remaining.available_permits(), 0);
    }

    #[tokio::test]
    async fn a_wide_read_can_request_room_without_logs() {
        let chain = Arc::new(leani_testkit::MemoryChainState::default());
        let frame = || {
            let provider = Arc::new(Preload {
                chain: chain.clone(),
                frame: Quota::new(PRELOAD_READS),
            });
            ReducedBlockChainState::new(provider, BlockNumber(1))
        };
        let first = frame();
        for estimate in [64, 160, 160, 128] {
            first.hint_preload_reads(estimate);
        }
        assert!(chain.blocks_read().is_empty());
        let read = |state: ReducedBlockChainState| async move {
            let mut n = 0;
            while state
                .storage(Address::ZERO, [0; 32], BlockNumber(1))
                .await
                .is_ok()
            {
                n += 1;
                if n == 32 {
                    state.hint_preload_reads(160);
                }
                assert!(n <= MAX_HINTED_READS);
            }
            n
        };
        assert_eq!(read(first).await, 160);
        let widest = frame();
        widest.hint_preload_reads(usize::MAX);
        assert_eq!(read(widest).await, MAX_HINTED_READS);
    }
}
