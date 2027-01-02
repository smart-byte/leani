//! Ordered admission to the shared history mapper and byte budget.

use std::{
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
};

use futures::{FutureExt, Stream, StreamExt, stream::BoxStream, task::AtomicWaker};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::{
    sync::{CancellationToken, PollSemaphore},
    task::AbortOnDropHandle,
};

use super::{
    HistoricalMaterialFrame, MappedFrame, RuntimeError,
    historical_material::HistoricalMaterialStream,
};

/// At most one request per stream waits at each ordered boundary.
/// A queued semaphore request may already own some of the available permits.
#[derive(Default)]
struct Wait {
    queued: OnceLock<Mutex<Option<PollSemaphore>>>,
    /// The request, to poll again once a batch waits for it.
    waker: AtomicWaker,
}

impl Wait {
    /// Take `count` permits: from the queue while `wanted`, else only when
    /// they are free.
    async fn acquire(
        &self,
        pool: &Arc<Semaphore>,
        count: u32,
        wanted: &AtomicBool,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, RuntimeError> {
        if cancel.is_cancelled() {
            return Err(RuntimeError::Cancelled);
        }
        if let Ok(permit) = pool.clone().try_acquire_many_owned(count) {
            return Ok(permit);
        }
        let queued = self.queued.get_or_init(Mutex::default);
        let acquire = std::future::poll_fn(|cx| {
            self.waker.register(cx.waker());
            let mut queued = queued.lock().unwrap_or_else(PoisonError::into_inner);
            if !wanted.load(Ordering::SeqCst) {
                queued.take();
                let free = pool.clone().try_acquire_many_owned(count);
                return free.map_or(Poll::Pending, |permit| Poll::Ready(Some(permit)));
            }
            queued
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
        if let Some(queued) = self.queued.get() {
            queued.lock().unwrap_or_else(PoisonError::into_inner).take();
        }
    }
}

#[derive(Default)]
pub(super) struct Admission {
    slots: Wait,
    bytes: Wait,
    /// Whether a batch waits for the stream's next frame. A stream read
    /// ahead of a commit takes no place in either queue, where it would hold
    /// up other jobs for as long as the commit lasts.
    wanted: AtomicBool,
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
                let Admission {
                    slots: queue,
                    wanted,
                    ..
                } = &*admission;
                let slot = queue.acquire(&slots, 1, wanted, &cancel).await?;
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
        self.bytes.acquire(bytes, count, &self.wanted, cancel).await
    }

    /// Give up the stream's position in both queues until it is polled.
    pub(super) fn pause(&self) {
        self.slots.release();
        self.bytes.release();
    }
}

/// A batch's wait for the stream's next frame. When a flush deadline ends
/// it, the stream keeps its pending delta but gives up its position in both
/// queues until the next wait.
struct Pull<'a>(&'a Admission);

impl Pull<'_> {
    fn wait(&self) {
        if !self.0.wanted.swap(true, Ordering::SeqCst) {
            self.0.slots.waker.wake();
            self.0.bytes.waker.wake();
        }
    }
}

impl Drop for Pull<'_> {
    fn drop(&mut self) {
        if self.0.wanted.swap(false, Ordering::SeqCst) {
            self.0.pause();
        }
    }
}

/// A chunk's mapped frames in block order, pulled on a task of their own, so
/// that the next batch fills while the one before it commits.
pub(super) struct MappedStream {
    frames: mpsc::UnboundedReceiver<(Result<MappedFrame, RuntimeError>, OwnedSemaphorePermit)>,
    /// A permit for each frame it may hold that no batch has taken.
    room: Arc<Semaphore>,
    ahead: usize,
    admission: Arc<Admission>,
    /// The task that sends `frames`, until its end was seen.
    pull: Option<AbortOnDropHandle<()>>,
}

impl MappedStream {
    /// The stream holds one frame of `items` ahead until
    /// [`Self::hold_ahead`] allows more.
    pub(super) fn new(
        mut items: BoxStream<'static, Result<MappedFrame, RuntimeError>>,
        admission: Arc<Admission>,
    ) -> Self {
        let (sender, frames) = mpsc::unbounded_channel();
        let ahead = 1;
        let room = Arc::new(Semaphore::new(ahead));
        let free = room.clone();
        let pull = AbortOnDropHandle::new(tokio::spawn(async move {
            while let Ok(room) = free.clone().acquire_owned().await
                && let Some(item) = items.next().await
            {
                // The job ends at the first block that fails.
                let failed = item.is_err();
                if sender.send((item, room)).is_err() || failed {
                    break;
                }
            }
        }));
        Self {
            frames,
            room,
            ahead,
            admission,
            pull: Some(pull),
        }
    }

    /// Hold as many frames ahead as the batch that just committed had, if
    /// that is more than before. A job that a full delivery stream pauses
    /// again and again commits few blocks between, and drops and maps again
    /// what it holds each time.
    pub(super) fn hold_ahead(&mut self, frames: usize) {
        self.room.add_permits(frames.saturating_sub(self.ahead));
        self.ahead = self.ahead.max(frames);
    }

    pub(super) fn next(
        &mut self,
    ) -> impl Future<Output = Option<Result<MappedFrame, RuntimeError>>> + Unpin + '_ {
        let batch = Pull(&self.admission);
        let (frames, pull) = (&mut self.frames, &mut self.pull);
        std::future::poll_fn(move |cx| {
            let next = frames.poll_recv(cx).map(|next| next.map(|(item, _)| item));
            match (&next, pull.as_mut()) {
                (Poll::Pending, _) => batch.wait(),
                // The task holds back a panic of a map or a preload, which
                // has to end the job.
                (Poll::Ready(None), Some(task)) => {
                    let ended = std::task::ready!(task.poll_unpin(cx));
                    pull.take();
                    if let Err(error) = ended
                        && error.is_panic()
                    {
                        std::panic::resume_unwind(error.into_panic());
                    }
                }
                _ => {}
            }
            next
        })
    }

    pub(super) fn clear(&mut self) {
        self.pull.take();
        self.frames = mpsc::unbounded_channel().1;
    }
}
