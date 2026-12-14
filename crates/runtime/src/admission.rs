//! Ordered admission to the shared history mapper and byte budget.

use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use futures::{FutureExt, Stream, StreamExt, stream::BoxStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::{CancellationToken, PollSemaphore};

use super::{
    HistoricalMaterialFrame, MappedFrame, RuntimeError,
    historical_material::HistoricalMaterialStream,
};

/// At most one request per stream waits at each ordered boundary.
/// A queued semaphore request may already own some of the available permits.
#[derive(Default)]
struct Wait(OnceLock<Mutex<Option<PollSemaphore>>>);

impl Wait {
    async fn acquire(
        &self,
        pool: &Arc<Semaphore>,
        count: u32,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, RuntimeError> {
        if cancel.is_cancelled() {
            return Err(RuntimeError::Cancelled);
        }
        if let Ok(permit) = pool.clone().try_acquire_many_owned(count) {
            return Ok(permit);
        }
        let queued = self.0.get_or_init(Mutex::default);
        let acquire = std::future::poll_fn(|cx| {
            queued
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert_with(|| PollSemaphore::new(pool.clone()))
                .poll_acquire_many(cx, count)
        });
        tokio::select! {
            () = cancel.cancelled() => Err(RuntimeError::Cancelled),
            permit = acquire => permit.ok_or_else(|| {
                RuntimeError::InvalidConfig("historical admission budget closed".to_owned())
            }),
        }
    }

    fn release(&self) {
        if let Some(queued) = self.0.get() {
            queued.lock().unwrap_or_else(PoisonError::into_inner).take();
        }
    }
}

#[derive(Default)]
pub(super) struct Admission {
    slots: Wait,
    bytes: Wait,
}

impl Admission {
    // Reserve in source order before concurrent mapping. Otherwise every
    // slot could be held by a later block waiting for its predecessor.
    pub(super) fn ordered(
        self: Arc<Self>,
        stream: HistoricalMaterialStream,
        slots: Arc<Semaphore>,
        cancel: CancellationToken,
    ) -> impl Stream<Item = Result<(HistoricalMaterialFrame, OwnedSemaphorePermit), RuntimeError>> + Send
    {
        stream.then(move |item| {
            let admission = self.clone();
            let cancel = cancel.clone();
            let slots = slots.clone();
            async move {
                let frame = item?;
                let slot = admission.slots.acquire(&slots, 1, &cancel).await?;
                Ok((frame, slot))
            }
        })
    }

    pub(super) async fn reserve(
        &self,
        bytes: &Arc<Semaphore>,
        count: u32,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, RuntimeError> {
        self.bytes.acquire(bytes, count, cancel).await
    }

    pub(super) fn pause(&self) {
        self.slots.release();
        self.bytes.release();
    }
}

pub(super) struct MappedStream {
    pub(super) items: BoxStream<'static, Result<MappedFrame, RuntimeError>>,
    pub(super) admission: Arc<Admission>,
}

impl MappedStream {
    pub(super) fn next(
        &mut self,
    ) -> impl Future<Output = Option<Result<MappedFrame, RuntimeError>>> + Unpin + '_ {
        // If a flush deadline wins the select, keep the pending delta but
        // give up its position in both queues until the next pull.
        struct Pull<'a>(&'a Admission);
        impl Drop for Pull<'_> {
            fn drop(&mut self) {
                self.0.pause();
            }
        }
        let pull = Pull(&self.admission);
        self.items.next().map(move |next| {
            drop(pull);
            next
        })
    }

    pub(super) fn clear(&mut self) {
        self.items = futures::stream::empty().boxed();
    }
}
