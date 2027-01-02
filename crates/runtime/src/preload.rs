//! Bounded speculative reads between mapping and ordered reduction.

use std::sync::{Arc, Mutex, PoisonError};

use futures::StreamExt;
use leani_primitives::{Address, BlockHash, BlockNumber};
use leani_processor_api::{
    ChainAccount, ChainState, Processor, ProcessorError, ReducedBlockChainState,
};
use tokio::sync::{Semaphore, SemaphorePermit};

use super::{MappedFrame, PRELOAD_FRAMES, PRELOAD_READS, RuntimeError};

const MAX_FRAME_READS: usize = 1024;
const MAX_GROUP_READS: usize = 4096;

#[derive(Debug)]
pub(super) struct Budget {
    frames: Semaphore,
    reads: Semaphore,
}

impl Budget {
    pub(super) fn new(parallel: usize) -> Self {
        Self {
            frames: Semaphore::new(parallel),
            reads: Semaphore::new(parallel * PRELOAD_READS),
        }
    }

    pub(super) fn available_permits(&self) -> usize {
        self.frames.available_permits()
    }

    pub(super) async fn warm(
        self: &Arc<Self>,
        processor: &dyn Processor,
        chain: &Arc<dyn ChainState>,
        batch: &[Result<MappedFrame, RuntimeError>],
        parallel: usize,
    ) {
        let frames = batch
            .iter()
            .filter_map(|item| item.as_ref().ok()?.material.as_ref())
            .map(super::HistoricalMaterialFrame::frame)
            .filter(|frame| chain.wants_preload(frame.block.number))
            .map(|frame| {
                // A recipient lookup can need two block checks, an account and a slot.
                let logs = frame.logs.as_present().map_or(0, Vec::len);
                let reads = logs.saturating_mul(4).clamp(PRELOAD_READS, MAX_FRAME_READS);
                (frame, reads)
            })
            .collect::<Vec<_>>();
        if frames.is_empty() {
            return;
        }
        let total = frames.iter().map(|(_, reads)| reads).sum::<usize>();
        let group = Arc::new(Quota::new(total.min(MAX_GROUP_READS), 0));
        // Wide calls can borrow unused reads from frames with coalesced getters.
        let pooled = if frames.len() >= PRELOAD_FRAMES {
            PRELOAD_FRAMES * PRELOAD_READS
        } else {
            PRELOAD_READS
        };
        futures::stream::iter(frames)
            .for_each_concurrent(parallel, |(frame, reads)| {
                let group = group.clone();
                async move {
                    let Ok(_permit) = self.frames.acquire().await else {
                        return;
                    };
                    let state = Arc::new(Preload {
                        chain: chain.clone(),
                        shared: self.clone(),
                        group,
                        frame: Quota::new(reads, pooled),
                    });
                    let state = ReducedBlockChainState::new(state, frame.block.number);
                    processor.preload_chain_state(frame, &state).await;
                }
            })
            .await;
    }
}

#[derive(Debug)]
struct Quota {
    granted: Mutex<usize>,
    pooled: usize,
    remaining: Semaphore,
}

impl Quota {
    fn new(limit: usize, pooled: usize) -> Self {
        Self {
            granted: Mutex::new(limit),
            pooled,
            remaining: Semaphore::new(limit.max(pooled)),
        }
    }

    fn raise(&self, estimate: impl FnOnce(usize) -> usize) -> usize {
        // A frame contributes its full estimate to the group even if it
        // could already borrow some of those reads from other frames.
        let mut granted = self.granted.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = *granted;
        *granted = previous.max(estimate(previous));
        self.remaining
            .add_permits(granted.saturating_sub(previous.max(self.pooled)));
        *granted - previous
    }
}

#[derive(Debug)]
struct Preload {
    chain: Arc<dyn ChainState>,
    shared: Arc<Budget>,
    group: Arc<Quota>,
    frame: Quota,
}

impl Preload {
    async fn admit(&self) -> Result<SemaphorePermit<'_>, ProcessorError> {
        for quota in [&self.frame, &self.group] {
            quota
                .remaining
                .try_acquire()
                .map_err(|_| {
                    ProcessorError::Unavailable("preload read budget exhausted".to_owned())
                })?
                .forget();
        }
        // Waiting for a read slot shares the group's cancellation and deadline.
        Ok(self
            .shared
            .reads
            .acquire()
            .await
            .expect("preload slots stay open"))
    }
}

#[async_trait::async_trait]
impl ChainState for Preload {
    fn hint_preload_reads(&self, reads: usize) {
        if reads <= PRELOAD_READS {
            return;
        }
        let added = self.frame.raise(|_| reads.min(MAX_FRAME_READS));
        if added != 0 {
            self.group
                .raise(|total| (total + added).min(MAX_GROUP_READS));
        }
    }

    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<ChainAccount, ProcessorError> {
        let _slot = self.admit().await?;
        self.chain.account(address, block).await
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        let _slot = self.admit().await?;
        self.chain.storage(address, slot, block).await
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        let _slot = self.admit().await?;
        self.chain.code(address, block).await
    }

    async fn block_hash(&self, block: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        let _slot = self.admit().await?;
        self.chain.block_hash(block).await
    }

    async fn block_timestamp(&self, block: BlockNumber) -> Result<Option<u64>, ProcessorError> {
        let _slot = self.admit().await?;
        self.chain.block_timestamp(block).await
    }

    async fn changes(
        &self,
        address: Address,
        scope: leani_processor_api::ChangeScope,
        blocks: leani_primitives::BlockRange,
        limit: usize,
    ) -> Result<leani_processor_api::StateChanges, ProcessorError> {
        let _slot = self.admit().await?;
        self.chain.changes(address, scope, blocks, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[tokio::test]
    async fn a_wide_read_can_request_room_without_logs_or_extra_concurrency() {
        let shared = Arc::new(Budget::new(1));
        let chain = Arc::new(leani_testkit::MemoryChainState::default());
        let group = Arc::new(Quota::new(PRELOAD_READS * 5, 0));
        let frame = || {
            let provider = Arc::new(Preload {
                chain: chain.clone(),
                shared: shared.clone(),
                group: group.clone(),
                frame: Quota::new(PRELOAD_READS, 0),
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
                assert!(n <= MAX_FRAME_READS);
            }
            n
        };
        assert_eq!(read(first).await, 160);
        let mut total = 160;
        for _ in 0..4 {
            let other = frame();
            other.hint_preload_reads(usize::MAX);
            total += read(other).await;
        }
        assert_eq!(total, MAX_GROUP_READS);
        assert_eq!(shared.reads.available_permits(), PRELOAD_READS);
    }

    #[tokio::test]
    async fn concurrent_groups_share_slots_and_a_cancelled_wait_releases_its_place() {
        let shared = Arc::new(Budget::new(1));
        let provider = Arc::new(leani_testkit::MemoryChainState::default());
        let group = || Preload {
            chain: provider.clone(),
            shared: shared.clone(),
            group: Arc::new(Quota::new(PRELOAD_READS, 0)),
            frame: Quota::new(PRELOAD_READS, 0),
        };
        let first = group();
        let mut active = Vec::new();
        for _ in 0..PRELOAD_READS {
            active.push(first.admit().await.expect("read slot"));
        }
        let second = group();
        let read = || second.account(Address::ZERO, BlockNumber(1));
        let mut cancelled = read();
        let mut waiting = read();
        assert!(futures::poll!(&mut cancelled).is_pending());
        assert!(futures::poll!(&mut waiting).is_pending());
        assert!(provider.blocks_read().is_empty());
        drop(cancelled);
        active.pop();
        assert!(matches!(
            futures::poll!(waiting),
            std::task::Poll::Ready(Ok(_))
        ));
        assert_eq!(provider.blocks_read(), [BlockNumber(1)]);
        drop(active);
        assert_eq!(shared.reads.available_permits(), PRELOAD_READS);
    }
}
