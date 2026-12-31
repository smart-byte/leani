//! Values that take a while to come by, kept within a number and a size.

use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokio::sync::OnceCell;

/// Up to `ENTRIES` values of up to `BYTES` bytes together, the newest. Each
/// is made once though many requests ask for it at once; a failure is not
/// kept.
#[derive(Debug)]
pub(crate) struct Kept<K, T, const ENTRIES: usize, const BYTES: usize>(Mutex<Cells<K, T>>);

type Cell<T> = Arc<OnceCell<Arc<T>>>;

#[derive(Debug)]
struct Cells<K, T> {
    /// Each value, once it is made, with the bytes it is charged.
    made: HashMap<K, (Cell<T>, usize)>,
    /// The keys of `made`, oldest first.
    order: VecDeque<K>,
    bytes: usize,
}

impl<K, T, const ENTRIES: usize, const BYTES: usize> Default for Kept<K, T, ENTRIES, BYTES> {
    fn default() -> Self {
        Self(Mutex::new(Cells {
            made: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
        }))
    }
}

impl<K: Copy + Eq + Hash, T, const ENTRIES: usize, const BYTES: usize> Kept<K, T, ENTRIES, BYTES> {
    /// The value at `key`, which `make` gives with its size in bytes when
    /// none is kept.
    ///
    /// # Errors
    ///
    /// As `make`; the next request for the value then makes it again.
    pub(crate) async fn get_or_make<E>(
        &self,
        key: K,
        make: impl Future<Output = Result<(Arc<T>, usize), E>>,
    ) -> Result<Arc<T>, E> {
        let cell = self.cell(key);
        cell.get_or_try_init(|| async {
            let (value, bytes) = make.await?;
            self.charge(&key, &cell, bytes);
            Ok(value)
        })
        .await
        .cloned()
    }

    fn cell(&self, key: K) -> Cell<T> {
        let mut kept = self.lock();
        if let Some((cell, _)) = kept.made.get(&key) {
            return cell.clone();
        }
        if kept.made.len() >= ENTRIES {
            kept.drop_oldest();
        }
        let cell = Cell::<T>::default();
        kept.made.insert(key, (cell.clone(), 0));
        kept.order.push_back(key);
        cell
    }

    /// Count `bytes` for the value of `cell`, unless it made way meanwhile.
    fn charge(&self, key: &K, cell: &Cell<T>, bytes: usize) {
        let mut kept = self.lock();
        let Some((held, charged)) = kept.made.get_mut(key) else {
            return;
        };
        if !Arc::ptr_eq(held, cell) {
            return;
        }
        *charged = bytes;
        kept.bytes += bytes;
        while kept.bytes > BYTES {
            kept.drop_oldest();
        }
    }

    fn lock(&self) -> MutexGuard<'_, Cells<K, T>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<K: Eq + Hash, T> Cells<K, T> {
    fn drop_oldest(&mut self) {
        if let Some((_, bytes)) = (self.order.pop_front()).and_then(|key| self.made.remove(&key)) {
            self.bytes -= bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The value made for `key`, or the kept one: whether it was made.
    async fn made<const ENTRIES: usize>(
        kept: &Kept<u8, u8, ENTRIES, 100>,
        key: u8,
        bytes: usize,
    ) -> bool {
        let mut made = false;
        let value = kept
            .get_or_make(key, async {
                made = true;
                Ok::<_, ()>((Arc::new(key), bytes))
            })
            .await;
        assert_eq!(value.as_deref(), Ok(&key));
        made
    }

    #[tokio::test]
    async fn the_oldest_values_make_way_past_the_size() {
        let kept = Kept::<u8, u8, 8, 100>::default();
        for key in 0..3 {
            assert!(made(&kept, key, 40).await);
        }
        assert!(!made(&kept, 1, 40).await && !made(&kept, 2, 40).await);
        assert!(made(&kept, 0, 40).await, "the oldest made way");
        assert_eq!(kept.lock().bytes, 80);
        // One larger than the whole size is given and not kept.
        assert!(made(&kept, 9, 101).await && made(&kept, 9, 101).await);
        assert_eq!(kept.lock().bytes, 0);
    }

    #[tokio::test]
    async fn the_oldest_values_make_way_past_the_number() {
        let kept = Kept::<u8, u8, 2, 100>::default();
        for key in 0..3 {
            assert!(made(&kept, key, 1).await);
        }
        assert!(!made(&kept, 1, 1).await && made(&kept, 0, 1).await);
        let kept = kept.lock();
        assert_eq!((kept.made.len(), kept.bytes), (2, 2));
    }

    #[tokio::test]
    async fn a_failure_is_not_kept() {
        let kept = Kept::<u8, u8, 2, 100>::default();
        let failed = kept.get_or_make(1, async { Err(()) }).await;
        assert_eq!(failed, Err(()));
        assert!(made(&kept, 1, 1).await);
    }
}
