//! Read-ahead for keys that recur in a run of historical blocks.

use std::{
    hash::{BuildHasher as _, Hash, RandomState},
    sync::{Arc, MutexGuard, PoisonError, Weak},
};

use alloy_primitives::U256;
use leani_archive::{Account, Archive, ArchiveError, BlockWindow};
use leani_primitives::{Address, BlockHash, BlockNumber};
use leani_processor_api::ProcessorError;
use leani_retro_bal::Generations;
use tokio::sync::OnceCell;

use super::ArchiveChainState;

// A key read at distant heights by separate jobs gets a window in each
// region. The total is bounded independently of the size and number of jobs.
const REGION: u64 = 256;
const NEAR: u64 = 16;
const WINDOWS_PER_REGION: usize = 8;

type History<T> = Arc<[Arc<BlockWindow<T>>]>;

// An ordered scan wider than the point cache can evict every key before
// its next use. A matching fingerprint only suggests a short read ahead.
// It must never answer a request.
#[derive(Debug)]
struct Hints {
    hashes: RandomState,
    entries: Box<[u64]>,
}

impl Hints {
    fn position(&self, key: impl Hash, block: u64) -> (usize, u64) {
        let hash = self.hashes.hash_one((key, block / NEAR));
        let index = usize::try_from(hash % self.entries.len() as u64).expect("hint index");
        // The index already distinguishes the low bits of the hash.
        let tag = hash - hash % NEAR + block % NEAR;
        (index, tag)
    }

    fn earlier(&self, key: impl Hash, block: u64) -> bool {
        let (index, tag) = self.position(key, block);
        let saved = self.entries[index];
        saved != 0 && saved / NEAR == tag / NEAR && saved < tag
    }
}

#[derive(Debug, Clone, Copy)]
struct Point<T> {
    block: u64,
    value: T,
    // Avoid trying a history at every height when only the point was available.
    retry: u64,
}

#[derive(Debug)]
struct Pending<K, T>(Generations<K, Weak<OnceCell<T>>>);

impl<K: Copy + Eq + Hash, T> Pending<K, T> {
    fn new() -> Self {
        Self(Generations::new(128 << 10, |_| {
            let allocation = size_of::<OnceCell<T>>() + 2 * size_of::<usize>();
            (allocation + size_of::<(K, Weak<OnceCell<T>>)>()) as u64
        }))
    }

    fn share(&mut self, key: K) -> Arc<OnceCell<T>> {
        if let Some(cell) = self.0.get(&key).and_then(|weak| weak.upgrade()) {
            return cell;
        }
        // Completed values belong to the window or header cache. Dropping
        // an initializer lets a surviving waiter retry with its own deadline.
        let cell = Arc::new(OnceCell::new());
        self.0.insert(key, Arc::downgrade(&cell));
        cell
    }
}

// Single-use keys (e.g. new transfer recipients) must not evict histories
// of the few contracts or slots shared by many calls.
#[derive(Debug)]
struct Windows<K, T> {
    pending: Pending<(K, u64), T>,
    points: Generations<(K, u64), Point<T>>,
    hints: Hints,
    histories: Generations<(K, u64), History<T>>,
}

impl<K: Copy + Eq + Hash, T: Copy> Windows<K, T> {
    fn new(point_bytes: usize, history_bytes: u64) -> Self {
        let hint_bytes = point_bytes / 4;
        Self {
            pending: Pending::new(),
            points: Generations::new((point_bytes - hint_bytes) as u64, |_| {
                size_of::<((K, u64), Point<T>)>() as u64
            }),
            hints: Hints {
                hashes: RandomState::new(),
                entries: vec![0; hint_bytes / size_of::<u64>()].into_boxed_slice(),
            },
            histories: Generations::new(history_bytes, |history: &History<T>| {
                let counters = 2 * size_of::<usize>();
                let entry = size_of::<((K, u64), History<T>)>() + counters;
                let each = size_of::<Arc<BlockWindow<T>>>() + counters;
                (entry + each * history.len()) as u64
                    + history.iter().map(|w| w.resident_bytes()).sum::<u64>()
            }),
        }
    }

    fn record(&mut self, key: K, window: BlockWindow<T>, value: T, retry: u64) {
        let block = window.first();
        let last = window.last();
        if block == last {
            let (index, tag) = self.hints.position(key, block);
            self.hints.entries[index] = if block < retry { 0 } else { tag };
            self.points.insert(
                (key, block / NEAR),
                Point {
                    block,
                    value,
                    retry,
                },
            );
            return;
        }
        let id = (key, block / REGION);
        let old = self.histories.get(&id);
        let saved = old.as_deref().unwrap_or_default();
        if saved.iter().any(|w| w.first() <= block && w.last() >= last) {
            return;
        }
        // Interleaved readers can advance in different parts of a region.
        let history = std::iter::once(Arc::new(window))
            .chain(
                saved
                    .iter()
                    .filter(|w| w.first() < block || w.last() > last)
                    .cloned(),
            )
            .take(WINDOWS_PER_REGION)
            .collect();
        self.histories.insert(id, history);
    }
}

#[derive(Debug)]
pub(super) struct Recent {
    archive: Weak<Archive>,
    headers: Pending<u64, Option<BlockHash>>,
    accounts: Windows<Address, Account>,
    slots: Windows<(Address, [u8; 32]), U256>,
}

impl Default for Recent {
    fn default() -> Self {
        Self {
            archive: Weak::new(),
            headers: Pending::new(),
            // A wide balance query can touch thousands of slots whose
            // histories each hold a single value.
            accounts: Windows::new(128 << 10, 1 << 20),
            slots: Windows::new(512 << 10, 2 << 20),
        }
    }
}

impl Recent {
    fn belongs_to(&self, archive: &Arc<Archive>) -> bool {
        std::ptr::eq(self.archive.as_ptr(), Arc::as_ptr(archive))
    }
}

enum Plan<T> {
    Hit(T),
    Read { through: u64, retry: u64 },
}

fn plan<K: Copy + Eq + Hash, T: Copy>(windows: &mut Windows<K, T>, key: K, block: u64) -> Plan<T> {
    let mut width = 1;
    let mut retry = 0;
    for region in (block.saturating_sub(NEAR) / REGION..=block / REGION).rev() {
        if let Some(history) = windows.histories.get(&(key, region)) {
            for window in history.iter() {
                if let Some(value) = window.get(block) {
                    return Plan::Hit(value);
                }
                if block > window.last() && block - window.last() <= NEAR {
                    width = width.max(((window.last() - window.first() + 1) * 4).max(NEAR));
                }
            }
        }
        if width > 1 {
            break;
        }
    }
    for tick in (block.saturating_sub(NEAR) / NEAR..=block / NEAR).rev() {
        if let Some(point) = windows.points.get(&(key, tick)) {
            if point.block == block {
                return Plan::Hit(point.value);
            }
            if block > point.block && block - point.block <= NEAR {
                retry = point.retry;
                width = width.max(NEAR);
                break;
            }
        }
    }
    if width == 1 && windows.hints.earlier(key, block) {
        width = NEAR;
    }
    let through = if block < retry {
        block
    } else {
        block.saturating_add(width - 1).min(block | (REGION - 1))
    };
    Plan::Read { through, retry }
}

impl ArchiveChainState {
    // A failed initializer hands the walk to the next waiter. A reader's
    // deadline spans that wait and any attempt it makes itself.
    async fn shared_read<T: Copy, F: Future<Output = Result<T, ProcessorError>>>(
        &self,
        pending: &OnceCell<T>,
        read: impl FnOnce() -> F,
    ) -> Result<T, ProcessorError> {
        tokio::time::timeout(self.read_deadline, pending.get_or_try_init(read))
            .await
            .map_err(|_| super::read_failed(ArchiveError::Deadline))?
            .copied()
    }

    fn recent(&self) -> MutexGuard<'_, Recent> {
        self.recent.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn current(&self, archive: &Arc<Archive>) -> Option<MutexGuard<'_, Recent>> {
        let mut recent = self.recent();
        if !recent.belongs_to(archive) {
            // An outstanding read on an older release must not evict the
            // current release's histories or its in-flight walks.
            if !Arc::ptr_eq(archive, &self.archive.get()?.current()) {
                return None;
            }
            *recent = Recent {
                archive: Arc::downgrade(archive),
                ..Recent::default()
            };
        }
        Some(recent)
    }

    async fn indexed<K: Copy + Eq + Hash + Send, T: Copy + Send + Sync + 'static>(
        &self,
        key: K,
        block: u64,
        windows: fn(&mut Recent) -> &mut Windows<K, T>,
        load: impl FnOnce(&Archive, u64) -> Result<BlockWindow<T>, ArchiveError> + Send + 'static,
    ) -> Result<T, ProcessorError> {
        let archive = self.archive().await?;
        let immutable = archive.corpus().file_of(block).is_some();
        let (through, retry, pending) =
            if immutable && let Some(mut recent) = self.current(&archive) {
                let records = windows(&mut recent);
                match plan(records, key, block) {
                    Plan::Hit(value) => return Ok(value),
                    Plan::Read { through, retry } => {
                        (through, retry, records.pending.share((key, block)))
                    }
                }
            } else {
                (block, 0, Arc::default())
            };
        self.shared_read(&pending, || async {
            let window = self
                .read(archive.clone(), move |archive| load(archive, through))
                .await?;
            let value = window.get(block).expect("a window holds its first block");
            if immutable {
                let retry = if through > block && window.last() == block {
                    block.saturating_add(NEAR)
                } else {
                    retry
                };
                let mut recent = self.recent();
                // The archive may have been replaced during the blocking read.
                if recent.belongs_to(&archive) {
                    windows(&mut recent).record(key, window, value, retry);
                }
            }
            Ok(value)
        })
        .await
    }

    pub(super) async fn indexed_account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<Account, ProcessorError> {
        self.indexed(
            address,
            block.0,
            |cache| &mut cache.accounts,
            move |archive, last| {
                archive.account_window((*address.as_array()).into(), block.0, last)
            },
        )
        .await
    }

    pub(super) async fn indexed_slot(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<U256, ProcessorError> {
        self.indexed(
            (address, slot),
            block.0,
            |cache| &mut cache.slots,
            move |archive, last| {
                archive.storage_window((*address.as_array()).into(), slot.into(), block.0, last)
            },
        )
        .await
    }

    pub(super) async fn indexed_hash(
        &self,
        number: BlockNumber,
    ) -> Result<Option<BlockHash>, ProcessorError> {
        let archive = self.archive().await?;
        if let Some(hash) = archive.corpus().cached_block_hash(number.0) {
            return Ok(Some(hash));
        }
        let pending = if archive.corpus().file_of(number.0).is_some()
            && let Some(mut recent) = self.current(&archive)
        {
            recent.headers.share(number.0)
        } else {
            Arc::default()
        };
        self.shared_read(&pending, || {
            self.read(archive, move |archive| {
                Ok(archive
                    .block_hash(number.0)?
                    .map(|hash| BlockHash::new(hash.0)))
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn after_point_eviction_a_recent_key_can_start_a_history_but_cannot_supply_a_value() {
        let directory = tempfile::tempdir().expect("directory");
        let path = crate::process::archive::tests::corpus(directory.path(), 0);
        let archive = Archive::open(&path).expect("archive");
        let address = Address::new([0x55; 20]);
        let mut recent = Recent::default();
        let accounts = &mut recent.accounts;
        accounts.points = Generations::new(0, |_| 1);
        let read = |block| {
            archive
                .account_window((*address.as_array()).into(), block, block)
                .expect("one height")
        };
        let point = read(2);
        let value = point.get(2).expect("balance");
        accounts.record(address, point, value, 0);
        for height in [1, 2, 3, 19] {
            let Plan::Read { through, .. } = plan(accounts, address, height) else {
                panic!("an evicted point cannot answer a query");
            };
            assert_eq!(through > height, height == 3);
        }
        let point = read(3);
        let value = point.get(3).expect("balance");
        accounts.record(address, point, value, 3 + NEAR);
        assert!(matches!(
            plan(accounts, address, 4),
            Plan::Read { through: 4, .. }
        ));
    }

    #[tokio::test]
    async fn alternating_readers_can_both_start_a_history() {
        let directory = tempfile::tempdir().expect("directory");
        let path = crate::process::archive::tests::corpus(directory.path(), 1);
        let archive = Arc::new(Archive::open(&path).expect("archive"));
        let mut chain = ArchiveChainState::opened(archive.into());
        let address = Address::new([0x55; 20]);
        for n in [64, 0, 65, 1] {
            chain
                .indexed_account(address, BlockNumber(n))
                .await
                .expect("warm both readers");
        }
        chain.read_deadline = std::time::Duration::ZERO;
        for n in [66, 2] {
            let account = chain
                .indexed_account(address, BlockNumber(n))
                .await
                .expect("cached account");
            assert_eq!(account.balance, U256::from(n + 1));
        }
    }

    #[test]
    fn an_earlier_fill_keeps_the_rest_of_a_later_history() {
        let directory = tempfile::tempdir().expect("directory");
        let path = crate::process::archive::tests::corpus(directory.path(), 0);
        let archive = Archive::open(&path).expect("archive");
        let mut recent = Recent::default();
        let address = Address::new([0x55; 20]);
        for (first, last) in [(5, 9), (2, 6)] {
            let window = archive
                .account_window((*address.as_array()).into(), first, last)
                .expect("account window");
            let value = window.get(first).expect("first value");
            assert_eq!(window.last(), last);
            recent.accounts.record(address, window, value, 0);
        }
        for height in [9, 2, 8, 5] {
            let Plan::Hit(value) = plan(&mut recent.accounts, address, height) else {
                panic!("lost cached balance at {height}");
            };
            assert_eq!(value.balance, U256::from(height + 1));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_shared_walk_counts_against_the_readers_deadline() {
        let directory = tempfile::tempdir().expect("directory");
        let path = crate::process::archive::tests::corpus(directory.path(), 0);
        let archive = Arc::new(Archive::open(&path).expect("archive"));
        let chain = ArchiveChainState::opened(archive.clone().into());
        let address = Address::ZERO;
        let (account, header) = {
            let mut recent = chain.current(&archive).expect("current release");
            (
                recent.accounts.pending.share((address, 2)),
                recent.headers.share(2),
            )
        };
        let mut stalled = std::pin::pin!(async {
            tokio::join!(
                account.get_or_init(std::future::pending),
                header.get_or_init(std::future::pending)
            )
        });
        assert!(futures::poll!(&mut stalled).is_pending());
        let readers = async {
            tokio::join!(
                chain.indexed_account(address, BlockNumber(2)),
                chain.indexed_hash(BlockNumber(2))
            )
        };
        let (account, hash) = tokio::time::timeout(
            chain.read_deadline + std::time::Duration::from_secs(1),
            readers,
        )
        .await
        .expect("each reader has its own deadline");
        assert!(matches!(account, Err(ProcessorError::Unavailable(_))));
        assert!(matches!(hash, Err(ProcessorError::Unavailable(_))));
    }

    #[tokio::test]
    async fn concurrent_callers_share_the_first_walk_of_an_immutable_key() {
        let directory = tempfile::tempdir().expect("directory");
        let path = crate::process::archive::tests::corpus(directory.path(), 0);
        let archive = Arc::new(Archive::open(&path).expect("archive"));
        let chain = ArchiveChainState::opened(archive.into());
        let reads = Arc::new(AtomicUsize::new(0));
        let read = |block, wait: Option<std::sync::mpsc::Receiver<()>>| {
            let reads = reads.clone();
            chain.indexed(
                Address::ZERO,
                block,
                |recent| &mut recent.accounts,
                move |archive, last| {
                    reads.fetch_add(1, Ordering::Relaxed);
                    if let Some(wait) = wait {
                        wait.recv_timeout(std::time::Duration::from_secs(10))
                            .expect("release the first read");
                    }
                    archive.account_window(alloy_primitives::Address::ZERO, block, last)
                },
            )
        };
        let (release, wait) = std::sync::mpsc::channel();
        let mut first = std::pin::pin!(read(1, Some(wait)));
        let mut second = std::pin::pin!(read(1, None));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        release.send(()).expect("release");
        let (a, b) = tokio::try_join!(first, second).expect("same key");
        assert_eq!(a, b);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        read(3, None).await.expect("another height");
        assert_eq!(reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_pending_walk_can_be_restarted_but_never_caches_a_value_on_its_own() {
        let mut pending = Pending::new();
        let second = pending.share(1);
        {
            let first = pending.share(1);
            assert!(Arc::ptr_eq(&first, &second));
            let read = first.get_or_init(std::future::pending);
            assert!(futures::poll!(std::pin::pin!(read)).is_pending());
        }
        assert_eq!(*second.get_or_init(|| async { 7 }).await, 7);
        drop(second);
        assert!(pending.share(1).get().is_none());
    }
}
