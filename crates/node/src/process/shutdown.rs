//! Bounded shutdown: the guard that ends every command at a shutdown signal,
//! and for `serve` the shutdown signals, the background tasks, and the
//! deadline for them and open connections.

#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// How long `serve` waits after the shutdown began for open connections and
/// background tasks to finish, before it exits anyway.
pub(super) const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(10);

/// How long a command that stops at a shutdown signal has to exit, before
/// the process exits anyway: longer than `serve` takes at most, which is
/// [`SHUTDOWN_DEADLINE`] and the wait for blocking work after it.
#[cfg(unix)]
const FORCED_EXIT_DEADLINE: Duration = Duration::from_secs(20);

/// The exit code after a second shutdown signal or [`FORCED_EXIT_DEADLINE`]
/// cut the graceful shutdown short.
const FORCED_SHUTDOWN_EXIT_CODE: i32 = 130;

/// Whether the command listens for the shutdown signals, to stop by itself.
#[cfg(unix)]
static STOPS_ITSELF: AtomicBool = AtomicBool::new(false);

/// Make SIGINT and SIGTERM end the process whatever the command does with
/// them. Called before the command starts.
///
/// The signals are watched from a thread with a runtime of its own, so
/// neither a stalled runtime nor a command that stopped listening leaves the
/// process running. Until the command listens ([`ShutdownSignals::new`]), a
/// signal exits at once with the status of its default action, which a
/// process that runs as PID 1 or inherited an ignored signal does not have.
/// Once the command listens, a second signal exits at once, and so does
/// [`FORCED_EXIT_DEADLINE`] after the first.
#[cfg(unix)]
pub(super) fn guard_shutdown() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let (installed, install) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("shutdown-guard".to_owned())
        .spawn(move || {
            let listen = |kind: SignalKind| {
                signal(kind).map(|signal| {
                    Box::pin(futures::stream::unfold(
                        signal,
                        move |mut signal| async move {
                            let code = 128 + kind.as_raw_value();
                            signal.recv().await.map(|()| (code, signal))
                        },
                    ))
                })
            };
            let guard = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()
                .and_then(|runtime| {
                    let _context = runtime.enter();
                    let signals = futures::stream::select(
                        listen(SignalKind::interrupt())?,
                        listen(SignalKind::terminate())?,
                    );
                    Ok((runtime, signals))
                });
            let (runtime, signals) = match guard {
                Ok(guard) => {
                    let _ = installed.send(Ok(()));
                    guard
                }
                Err(error) => {
                    let _ = installed.send(Err(error));
                    return;
                }
            };
            runtime.block_on(exit_at_shutdown_signals(
                signals,
                || STOPS_ITSELF.load(Ordering::Relaxed),
                |code| std::process::exit(code),
            ));
        })?;
    install
        .recv()
        .unwrap_or_else(|_| Err(std::io::Error::other("the shutdown guard stopped")))
}

/// [`guard_shutdown`] over `signals`, each the exit status of its signal's
/// default action. Exits without a log line: a stalled process may block on
/// writing one.
#[cfg(unix)]
async fn exit_at_shutdown_signals(
    signals: impl futures::Stream<Item = i32>,
    stops_itself: impl FnOnce() -> bool,
    exit: impl FnOnce(i32),
) {
    use futures::StreamExt as _;

    let mut signals = std::pin::pin!(signals);
    let Some(code) = signals.next().await else {
        return;
    };
    if !stops_itself() {
        return exit(code);
    }
    tokio::select! {
        second = signals.next() => if second.is_none() {
            tokio::time::sleep(FORCED_EXIT_DEADLINE).await;
        },
        () = tokio::time::sleep(FORCED_EXIT_DEADLINE) => {}
    }
    exit(FORCED_SHUTDOWN_EXIT_CODE);
}

/// The background tasks of `serve`, named for the log.
#[derive(Default)]
pub(super) struct BackgroundTasks {
    tasks: tokio::task::JoinSet<Result<()>>,
    names: std::collections::HashMap<tokio::task::Id, String>,
}

impl BackgroundTasks {
    pub(super) fn spawn(
        &mut self,
        name: impl Into<String>,
        task: impl Future<Output = Result<()>> + Send + 'static,
    ) {
        let id = self.tasks.spawn(task).id();
        self.names.insert(id, name.into());
    }

    /// Wait for the next task to end, and return its name and outcome: its
    /// error or panic, if any.
    async fn join_next(&mut self) -> Option<(String, Result<()>)> {
        let (id, outcome) = match self.tasks.join_next_with_id().await? {
            Ok((id, outcome)) => (id, outcome),
            Err(error) => (error.id(), Err(anyhow::Error::new(error))),
        };
        Some((self.names.remove(&id).unwrap_or_default(), outcome))
    }
}

/// Run `servers` until the node shuts down, then give open connections and
/// the background tasks [`SHUTDOWN_DEADLINE`] to finish; whatever is still
/// open after it is abandoned.
///
/// Each background task runs until the shutdown. One that ends before it,
/// by returning, failing, or panicking, is fatal: the node shuts down, and
/// this returns that task's error. The network lane supervisor restarts
/// failed lanes itself, and stays until the shutdown when they halt.
pub(super) async fn serve_until_shutdown(
    servers: impl Future<Output = Result<()>>,
    background: &mut BackgroundTasks,
    cancellation: &CancellationToken,
) -> Result<()> {
    tokio::pin!(servers);
    let mut served = None;
    let mut failure = None;
    tokio::select! {
        // First: once the shutdown began, tasks end because of it.
        biased;
        () = cancellation.cancelled() => {}
        result = &mut servers => served = Some(result),
        Some((task, outcome)) = background.join_next() => {
            let error = outcome
                .err()
                .unwrap_or_else(|| anyhow::anyhow!("it stopped before the node shut down"));
            tracing::error!(
                task,
                error = format!("{error:#}"),
                "a background task ended; shutting the node down"
            );
            failure = Some(error.context(format!("background task `{task}` ended")));
        }
    }
    cancellation.cancel();
    let deadline = tokio::time::Instant::now() + SHUTDOWN_DEADLINE;
    let served = match served {
        Some(result) => result,
        None => tokio::time::timeout_at(deadline, &mut servers)
            .await
            .unwrap_or_else(|_| {
                warn!(
                    deadline = ?SHUTDOWN_DEADLINE,
                    "open connections did not close by the shutdown deadline; abandoning them"
                );
                Ok(())
            }),
    };
    loop {
        match tokio::time::timeout_at(deadline, background.join_next()).await {
            Ok(Some((task, Err(error)))) => warn!(
                task,
                error = format!("{error:#}"),
                "a background task failed while the node shut down"
            ),
            Ok(Some((_, Ok(())))) => {}
            Ok(None) => break,
            Err(_) => {
                warn!(
                    tasks = ?background.names.values().collect::<Vec<_>>(),
                    deadline = ?SHUTDOWN_DEADLINE,
                    "background tasks did not stop by the shutdown deadline; abandoning them"
                );
                break;
            }
        }
    }
    failure.map_or(served, Err)
}

/// Cancel `cancellation` at the first shutdown signal. A second signal calls
/// `exit` with [`FORCED_SHUTDOWN_EXIT_CODE`] at once, instead of waiting for
/// the graceful shutdown.
pub(super) async fn forward_shutdown_signals(
    signals: impl futures::Stream<Item = ()>,
    cancellation: CancellationToken,
    exit: impl FnOnce(i32),
) {
    use futures::StreamExt as _;

    let mut signals = std::pin::pin!(signals);
    if signals.next().await.is_none() {
        warn!("the shutdown signal handler stopped");
        return;
    }
    info!(
        deadline = ?SHUTDOWN_DEADLINE,
        "shutdown signal received; a second one exits at once"
    );
    cancellation.cancel();
    if signals.next().await.is_some() {
        warn!("second shutdown signal received; exiting before the shutdown finished");
        exit(FORCED_SHUTDOWN_EXIT_CODE);
    }
}

/// Ctrl-C, and SIGTERM on Unix. Each [`Self::recv`] waits for the next one,
/// so a second signal is not missed while the first is handled.
pub(crate) struct ShutdownSignals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
}

impl ShutdownSignals {
    #[cfg(unix)]
    pub(crate) fn new() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};

        let signals = Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        };
        STOPS_ITSELF.store(true, Ordering::Relaxed);
        Ok(signals)
    }

    #[cfg(not(unix))]
    #[allow(clippy::unnecessary_wraps)]
    pub(crate) fn new() -> std::io::Result<Self> {
        Ok(Self {})
    }

    #[cfg(unix)]
    pub(crate) async fn recv(&mut self) -> std::io::Result<()> {
        tokio::select! {
            received = self.interrupt.recv() => received,
            received = self.terminate.recv() => received,
        }
        .ok_or_else(|| std::io::Error::other("the signal driver stopped"))
    }

    #[cfg(not(unix))]
    pub(crate) async fn recv(&mut self) -> std::io::Result<()> {
        tokio::signal::ctrl_c().await
    }

    /// The signals as a stream, which ends if the signal handler fails.
    pub(super) fn into_stream(self) -> impl futures::Stream<Item = ()> {
        futures::stream::unfold(self, |mut signals| async move {
            signals.recv().await.ok().map(|()| ((), signals))
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// [`exit_at_shutdown_signals`] over a channel of signals, and the exit
    /// codes it asked for.
    fn guard(
        stops_itself: bool,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<i32>,
        tokio::sync::mpsc::UnboundedReceiver<i32>,
    ) {
        let (signal, signals) = tokio::sync::mpsc::unbounded_channel();
        let (exited, exit_code) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(exit_at_shutdown_signals(
            futures::stream::unfold(signals, |mut signals| async move {
                signals.recv().await.map(|code| (code, signals))
            }),
            move || stops_itself,
            move |code| exited.send(code).expect("exit code"),
        ));
        (signal, exit_code)
    }

    #[tokio::test(start_paused = true)]
    async fn a_signal_ends_a_command_that_does_not_listen_for_it() {
        let (signal, mut exit_code) = guard(false);
        signal.send(143).expect("signal");
        assert_eq!(exit_code.recv().await, Some(143));
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_that_stops_by_itself_has_until_the_deadline() {
        let (signal, mut exit_code) = guard(true);
        signal.send(143).expect("signal");
        let waited = tokio::time::timeout(
            FORCED_EXIT_DEADLINE.saturating_sub(Duration::from_secs(1)),
            exit_code.recv(),
        )
        .await;
        assert!(waited.is_err(), "exited before the deadline: {waited:?}");
        assert_eq!(exit_code.recv().await, Some(FORCED_SHUTDOWN_EXIT_CODE));
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_signal_ends_a_command_that_stopped_listening() {
        let (signal, mut exit_code) = guard(true);
        signal.send(143).expect("first signal");
        tokio::time::sleep(Duration::from_secs(1)).await;
        signal.send(143).expect("second signal");
        let exited = tokio::time::timeout(Duration::from_secs(1), exit_code.recv()).await;
        assert_eq!(exited, Ok(Some(FORCED_SHUTDOWN_EXIT_CODE)));
    }
}
