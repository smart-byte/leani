//! Work in pieces that threads do side by side and one thread takes in order.

use std::{path::PathBuf, sync::mpsc::sync_channel};

use crate::CorpusError;

/// Run `produce` for each of `pieces` pieces on up to `workers` threads and
/// pass what it hands on to `consume`, on this thread and piece after piece,
/// so what `consume` gets does not depend on the threads. A piece waits once
/// `ahead` of its items wait for their turn, and a thread starts a piece only
/// when at most one it finished does.
///
/// # Errors
///
/// Returns the first error of a piece in their order, or `consume`'s.
pub(crate) fn in_order<T: Send, E: From<CorpusError>>(
    pieces: usize,
    workers: usize,
    ahead: usize,
    produce: impl Fn(usize, &mut dyn FnMut(T) -> Result<(), CorpusError>) -> Result<(), CorpusError>
    + Sync,
    mut consume: impl FnMut(T) -> Result<(), E>,
) -> Result<(), E> {
    let stopped = || CorpusError::Invalid {
        path: PathBuf::new(),
        reason: "work on a piece of it stopped".to_owned(),
    };
    let workers = workers.min(pieces).max(1);
    std::thread::scope(|scope| {
        let mut queues = Vec::with_capacity(workers);
        for worker in 0..workers {
            let (queue, handed) = sync_channel(1);
            queues.push(handed);
            let produce = &produce;
            scope.spawn(move || {
                for piece in (worker..pieces).step_by(workers) {
                    let (sender, receiver) = sync_channel(ahead);
                    if queue.send(receiver).is_err() {
                        return;
                    }
                    let end = produce(piece, &mut |item| {
                        sender.send(Ok(Some(item))).map_err(|_| stopped())
                    });
                    let failed = end.is_err();
                    if sender.send(end.map(|()| None)).is_err() || failed {
                        return;
                    }
                }
            });
        }
        for piece in 0..pieces {
            let handed = queues[piece % workers].recv().map_err(|_| stopped())?;
            while let Some(item) = handed.recv().map_err(|_| stopped())?? {
                consume(item)?;
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pieces of any length come in order whatever the threads, and the
    /// first failed piece ends them.
    #[test]
    fn pieces_come_in_order_up_to_the_first_that_fails() {
        let numbers = |workers, failing: Option<usize>| {
            let mut taken = Vec::new();
            let end = in_order(
                20,
                workers,
                2,
                |piece, send| {
                    (0..piece % 7).try_for_each(|n| send(piece * 10 + n))?;
                    if failing.is_some_and(|failing| piece >= failing) {
                        return Err(CorpusError::Invalid {
                            path: PathBuf::new(),
                            reason: format!("piece {piece}"),
                        });
                    }
                    Ok(())
                },
                |number| {
                    taken.push(number);
                    Ok(())
                },
            );
            (taken, end.map_err(|error: CorpusError| error.to_string()))
        };
        let alone = numbers(1, None);
        assert_eq!(alone.0.len(), (0..20).map(|piece| piece % 7).sum::<usize>());
        assert!(alone.0.is_sorted());
        for workers in [2, 3, 50] {
            assert_eq!(numbers(workers, None), alone);
            let (taken, end) = numbers(workers, Some(11));
            assert_eq!(taken.last(), Some(&113));
            assert!(end.expect_err("a failed piece").contains("piece 11"));
        }
    }

    /// A consumer that fails ends the work.
    #[test]
    fn a_failed_consumer_stops_the_work() {
        let end = in_order(
            1_000,
            4,
            1,
            |piece, send| send(piece),
            |piece| {
                if piece == 5 {
                    return Err(CorpusError::Invalid {
                        path: PathBuf::new(),
                        reason: "full".to_owned(),
                    });
                }
                Ok(())
            },
        );
        assert!(
            end.expect_err("a failed consumer")
                .to_string()
                .contains("full")
        );
    }
}
