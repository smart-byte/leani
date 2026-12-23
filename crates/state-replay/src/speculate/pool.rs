//! The workers that execute a block's transactions ahead of their turn, and
//! the lanes through which the in-order execution takes their results.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering},
    },
    thread::{JoinHandle, Thread},
    time::{Duration, Instant},
};

use alloy_consensus::{Transaction as _, transaction::Recovered};
use alloy_primitives::{Address, B256, U256};
use reth_ethereum_primitives::TransactionSigned;
use reth_evm_ethereum::EthEvmEnv;

use super::{Overlay, Reads, Speculated, Speculation};
use crate::{
    Head,
    flat::View,
    predict::{AccountWrite, Key, Predictions, Reader, Writes},
};

/// How long the in-order execution spins for a worker before it sleeps.
const SPIN: Duration = Duration::from_micros(300);

const FREE: u8 = 0;
const SPECULATING: u8 = 1;
const SPECULATED: u8 = 2;
const TAKEN: u8 = 3;

/// One transaction's place in its block: who executes it, and what a worker
/// made of it.
#[derive(Debug, Default)]
struct Lane {
    turn: AtomicU8,
    speculated: Mutex<Option<Speculated>>,
    /// How often a worker executed the transaction.
    executions: AtomicU32,
    /// Whether something the worker's result read may have changed since.
    suspect: AtomicBool,
    /// Whether the workers got the transaction, which its sender's
    /// transaction before it holds back.
    readied: AtomicBool,
    /// The sender's next transaction in a later block, which waits as its
    /// next one in this block does; and whether this one is expected or
    /// committed by now, so that one waits no longer.
    follower: Mutex<(Option<Reader>, bool)>,
    /// The keys the transaction is expected to write.
    wrote: Mutex<Vec<Key>>,
}

/// A block as its in-order execution and the workers share it.
#[derive(Debug)]
pub(crate) struct Job {
    pub(crate) number: u64,
    pub(crate) hash: B256,
    pub(crate) env: EthEvmEnv,
    pub(crate) transactions: Vec<Recovered<TransactionSigned>>,
    /// What the batch's executed blocks wrote.
    pub(crate) overlay: Arc<Overlay>,
    flat: View,
    /// The recent hashes that `BLOCKHASH` reads in this block.
    head: Head,
    /// One per transaction, or none when the block executes in order only.
    lanes: Vec<Lane>,
    /// For each transaction, the next one of its sender: a worker gets it
    /// once this one's result is expected or committed, since its nonce is
    /// wrong before.
    successors: Vec<Option<usize>>,
    /// The transactions that wait for no other of their block.
    first: Vec<usize>,
    /// Each sender's last transaction of the block.
    last: HashMap<Address, usize>,
    /// What the block's transactions are expected to write, and for those
    /// committed what they wrote, but for balances and nonces they found
    /// otherwise than they read.
    predicted: Predictions,
    /// Whether the block is executed, and the overlay holds what it wrote.
    finished: AtomicBool,
    /// The blocks announced before this one that were not executed then,
    /// oldest first: this one's transactions execute on what theirs are
    /// expected to write.
    before: Vec<Arc<Self>>,
    /// The thread that announced the block, which executes it in order.
    executing: Thread,
}

impl Job {
    /// The job of a block with `transactions`, whose workers read `overlay`
    /// over `flat`, after the blocks of `before`. With `ahead`, workers may
    /// execute its transactions ahead of their turn. The calling thread is
    /// the one to execute the block in order.
    #[expect(clippy::too_many_arguments, reason = "a block's every input")]
    pub(crate) fn new(
        number: u64,
        hash: B256,
        env: EthEvmEnv,
        transactions: Vec<Recovered<TransactionSigned>>,
        overlay: Arc<Overlay>,
        flat: View,
        head: Head,
        before: Vec<Arc<Self>>,
        ahead: bool,
    ) -> Self {
        let mut last = HashMap::new();
        let mut successors: Vec<Option<usize>> = Vec::new();
        let mut first = Vec::new();
        for (index, transaction) in transactions.iter().enumerate().filter(|_| ahead) {
            successors.push(None);
            match last.insert(transaction.signer(), index) {
                Some(previous) => successors[previous] = Some(index),
                None => first.push(index),
            }
        }
        Self {
            number,
            hash,
            env,
            lanes: successors.iter().map(|_| Lane::default()).collect(),
            transactions,
            overlay,
            flat,
            head,
            successors,
            first,
            last,
            predicted: Predictions::default(),
            finished: AtomicBool::new(false),
            before,
            executing: std::thread::current(),
        }
    }

    /// A database for a worker on this block.
    pub(crate) fn speculation(self: &Arc<Self>) -> Speculation {
        Speculation {
            job: self.clone(),
            lane: 0,
            flat: self.flat.reader(self.head.clone()),
            reads: Reads::default(),
        }
    }

    /// The transactions a worker may execute before any of the block is
    /// committed, lowest first.
    pub(crate) fn first(&self) -> &[usize] {
        &self.first
    }

    /// What the transactions before `lane`, here and in the blocks before
    /// that are not executed, are expected to make of something, newest
    /// first; `None` when none of them writes it.
    fn expected<T>(&self, lane: usize, of: impl Fn(&Predictions, usize) -> Option<T>) -> Option<T> {
        of(&self.predicted, lane).or_else(|| {
            self.before
                .iter()
                .rev()
                .filter(|job| !job.finished.load(Ordering::Acquire))
                .find_map(|job| of(&job.predicted, usize::MAX))
        })
    }

    /// What the transaction at `lane` is expected to find of the account,
    /// unless that is what the batch's executed blocks left.
    pub(super) fn expected_account(&self, address: &Address, lane: usize) -> Option<AccountWrite> {
        self.expected(lane, |predicted, before| predicted.account(address, before))
    }

    pub(super) fn expected_slot(
        &self,
        address: &Address,
        slot: &U256,
        lane: usize,
    ) -> Option<U256> {
        self.expected(lane, |predicted, before| {
            predicted.slot(address, slot, before)
        })
    }

    /// Take the transaction at `index` for a worker: to execute it, or to
    /// check a result that is suspect. `None` when neither is due, or the
    /// in-order execution reached it first. With `pool`, what the worker
    /// finds goes on to the transactions that depend on it.
    pub(crate) fn claim(
        self: &Arc<Self>,
        index: usize,
        pool: Option<&Arc<Shared>>,
    ) -> Option<Claim> {
        let lane = self.lanes.get(index)?;
        let claim = |again| Claim {
            job: self.clone(),
            index,
            pool: pool.cloned(),
            again,
        };
        let exchange = |from| {
            lane.turn
                .compare_exchange(from, SPECULATING, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        };
        if exchange(FREE) {
            return Some(claim(None));
        }
        if lane.suspect.swap(false, Ordering::AcqRel) && exchange(SPECULATED) {
            let again = lane
                .speculated
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            return Some(claim(again));
        }
        None
    }

    /// What a worker made of the transaction at `index`, waiting for a
    /// worker that is at it. `None` when no worker began, and none will.
    pub(crate) fn take(&self, index: usize) -> Option<Taken> {
        let lane = self.lanes.get(index)?;
        let waiting = Instant::now();
        let (mut spins, mut sleeps, mut waited) = (0_u32, false, false);
        loop {
            let from = match lane.turn.load(Ordering::Acquire) {
                // Most workers are done within the time a sleeping thread
                // takes to wake, so the wait begins as a spin, which reads
                // the clock now and then. A worker that is done wakes the
                // thread that made the job; should another one execute it,
                // the result is a moment late.
                SPECULATING => {
                    waited = true;
                    if sleeps {
                        std::thread::park_timeout(Duration::from_millis(1));
                    } else {
                        spins += 1;
                        sleeps = spins % 64 == 0 && waiting.elapsed() >= SPIN;
                        std::hint::spin_loop();
                    }
                    continue;
                }
                TAKEN => return None,
                from => from,
            };
            if lane
                .turn
                .compare_exchange(from, TAKEN, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let speculated = lane
                    .speculated
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()?;
                return Some(Taken {
                    speculated,
                    waited,
                    executions: lane.executions.load(Ordering::Acquire),
                });
            }
        }
    }

    fn reader(&self, lane: usize) -> Reader {
        Reader {
            block: self.number,
            lane,
        }
    }

    /// Note that the transaction at `index` is committed, with `actual` when
    /// it executed in order, which the transactions after it should expect
    /// of it. Returns the transactions a worker should now execute or check
    /// again: its sender's next one, and those that read what turned out
    /// otherwise.
    pub(crate) fn settle(&self, index: usize, actual: Option<&Writes>) -> Vec<Reader> {
        let Some(lane) = self.lanes.get(index) else {
            return Vec::new();
        };
        let mut due = match actual {
            Some(actual) => {
                let mut wrote = lane.wrote.lock().unwrap_or_else(PoisonError::into_inner);
                let readers = self
                    .predicted
                    .publish(self.reader(index), &wrote, actual, &[]);
                *wrote = actual.written();
                for (hash, code) in actual.codes() {
                    self.overlay.keep_code(*hash, code);
                }
                readers
            }
            None => Vec::new(),
        };
        self.suspect_own(&due);
        due.extend(self.passed(index));
        due
    }

    /// Suspect the results of this block's transactions among `readers`.
    fn suspect_own(&self, readers: &[Reader]) {
        for reader in readers.iter().filter(|reader| reader.block == self.number) {
            self.suspect(reader.lane);
        }
    }

    /// The next transactions of the sender of the one at `index`, which is
    /// expected or committed now: the one in this block and the one in a
    /// later block, each the first time.
    fn passed(&self, index: usize) -> Vec<Reader> {
        let mut next = Vec::new();
        if let Some(successor) = self.successors.get(index).copied().flatten()
            && !self.lanes[successor].readied.swap(true, Ordering::AcqRel)
        {
            next.push(self.reader(successor));
        }
        let mut follower = self.lanes[index]
            .follower
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        follower.1 = true;
        next.extend(follower.0.take());
        next
    }

    /// Make `follower`, a transaction of a later block, wait for this
    /// block's last transaction of `sender`. Returns whether it waits: not
    /// when the block has none, or that one is expected or committed.
    fn hold_back(&self, sender: &Address, follower: Reader) -> Option<bool> {
        let last = self.lanes.get(*self.last.get(sender)?)?;
        let mut held = last.follower.lock().unwrap_or_else(PoisonError::into_inner);
        if held.1 {
            return Some(false);
        }
        held.0 = Some(follower);
        Some(true)
    }

    /// Suspect the result a worker left of the transaction at `lane`.
    fn suspect(&self, lane: usize) {
        if let Some(lane) = self.lanes.get(lane) {
            lane.suspect.store(true, Ordering::Release);
        }
    }
}

/// What a worker made of a transaction, as the in-order execution takes it.
#[derive(Debug)]
pub(crate) struct Taken {
    pub(crate) speculated: Speculated,
    /// Whether the in-order execution waited for a worker at it.
    pub(crate) waited: bool,
    /// How often workers executed it.
    pub(crate) executions: u32,
}

/// A worker's hold on a transaction. Dropping it wakes the in-order
/// execution, which may be waiting for it.
#[derive(Debug)]
pub(crate) struct Claim {
    job: Arc<Job>,
    index: usize,
    pool: Option<Arc<Shared>>,
    /// The result to check, when the transaction has one that is suspect.
    again: Option<Speculated>,
}

impl Claim {
    pub(crate) const fn job(&self) -> &Arc<Job> {
        &self.job
    }

    pub(crate) const fn index(&self) -> usize {
        self.index
    }

    /// Note that a worker executes the transaction.
    pub(crate) fn executes(&self) {
        self.job.lanes[self.index]
            .executions
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Whether the transaction has to execute: it has no result, or one
    /// that no longer holds. A result that holds stays.
    pub(crate) fn is_due(&mut self) -> bool {
        match self.again.take() {
            Some(speculated) if speculated.holds(&self.job, self.index) => {
                self.store(speculated);
                false
            }
            _ => true,
        }
    }

    fn store(&self, speculated: Speculated) {
        *self.job.lanes[self.index]
            .speculated
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(speculated);
    }

    /// Leave `speculated` as the transaction's result, with the `writes` the
    /// transactions after it should expect of it, if it has any: those of
    /// them whose results read something else are due again, and its
    /// sender's next transactions can execute.
    pub(crate) fn fulfil(self, speculated: Speculated, writes: Option<&Writes>) {
        let lane = &self.job.lanes[self.index];
        let reader = self.job.reader(self.index);
        let reads: Vec<(Key, bool)> = speculated.read().collect();
        let none = Writes::default();
        let writes_or_none = writes.unwrap_or(&none);
        let mut due = {
            let mut wrote = lane.wrote.lock().unwrap_or_else(PoisonError::into_inner);
            let readers = self
                .job
                .predicted
                .publish(reader, &wrote, writes_or_none, &reads);
            *wrote = writes_or_none.written();
            readers
        };
        for (hash, code) in writes_or_none.codes() {
            self.job.overlay.keep_code(*hash, code);
        }
        // What it read under this block's expectations, the blocks before
        // may still come to write.
        for before in &self.job.before {
            if !before.finished.load(Ordering::Acquire) {
                before.predicted.note(reader, &reads);
            }
        }
        self.job.suspect_own(&due);
        if writes.is_some() {
            due.extend(self.job.passed(self.index));
        }
        self.store(speculated);
        if let Some(pool) = &self.pool {
            pool.requeue(due);
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.job.lanes[self.index]
            .turn
            .store(SPECULATED, Ordering::Release);
        self.job.executing.unpark();
    }
}

/// The time the in-order execution takes to commit a result, and a worker
/// to execute a unit of gas, in nanoseconds: what tells when a transaction
/// has to start for its result to be there when the in-order execution
/// reaches it.
const COMMIT_NANOS: i64 = 10_000;
const NANOS_PER_GAS: i64 = 2;

/// A block the workers may work on, with the transactions one may take now,
/// those that have to start soonest first.
#[derive(Debug)]
struct Scheduled {
    job: Arc<Job>,
    ready: BinaryHeap<Reverse<(i64, usize)>>,
}

impl Scheduled {
    /// Ready the transaction at `lane`: one with more gas to spend starts
    /// that much earlier than its place in the block tells.
    fn ready(&mut self, lane: usize) {
        let gas = self
            .job
            .transactions
            .get(lane)
            .map_or(0, |transaction| transaction.gas_limit());
        let start = i64::try_from(lane)
            .unwrap_or(i64::MAX)
            .saturating_mul(COMMIT_NANOS)
            - i64::try_from(gas)
                .unwrap_or(i64::MAX)
                .saturating_mul(NANOS_PER_GAS);
        self.ready.push(Reverse((start, lane)));
    }
}

/// The blocks announced and not yet executed, oldest first.
#[derive(Debug, Default)]
struct Schedule {
    blocks: VecDeque<Scheduled>,
    closed: bool,
}

/// What a pool's threads share.
#[derive(Debug, Default)]
pub(crate) struct Shared {
    schedule: Mutex<Schedule>,
    readied: Condvar,
}

impl Shared {
    fn schedule(&self) -> MutexGuard<'_, Schedule> {
        self.schedule.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next transaction for a worker, of the oldest block that has one,
    /// waiting for one; `None` once the pool closes.
    fn next(self: &Arc<Self>) -> Option<Claim> {
        let mut schedule = self.schedule();
        loop {
            if schedule.closed {
                return None;
            }
            for scheduled in &mut schedule.blocks {
                while let Some(Reverse((_, index))) = scheduled.ready.pop() {
                    if let Some(claim) = scheduled.job.claim(index, Some(self)) {
                        return Some(claim);
                    }
                }
            }
            schedule = self
                .readied
                .wait(schedule)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Hand the workers the transactions `due`, as far as their blocks are
    /// not executed yet: to execute, or to check the results they have.
    fn requeue(&self, due: Vec<Reader>) {
        if due.is_empty() {
            return;
        }
        let mut schedule = self.schedule();
        let mut readied = 0;
        for reader in due {
            if let Some(scheduled) = schedule
                .blocks
                .iter_mut()
                .find(|scheduled| scheduled.job.number == reader.block)
            {
                scheduled.job.suspect(reader.lane);
                scheduled.ready(reader.lane);
                readied += 1;
            }
        }
        drop(schedule);
        // The worker that made them due looks for work next, and wakes no
        // one for that.
        for _ in 1..readied {
            self.readied.notify_one();
        }
    }
}

/// Threads that execute transactions ahead of their turn, block after
/// block.
#[derive(Debug)]
pub(crate) struct Pool {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
}

impl Pool {
    /// A pool of `workers` threads, each running `work` with the source of
    /// its transactions until that returns `None`.
    pub(crate) fn new(
        workers: usize,
        work: impl Fn(&mut dyn FnMut() -> Option<Claim>) + Clone + Send + 'static,
    ) -> Self {
        let shared = Arc::new(Shared::default());
        let workers = (0..workers)
            .map(|_| {
                let (shared, work) = (shared.clone(), work.clone());
                std::thread::Builder::new()
                    .stack_size(leani_primitives::EVM_STACK_BYTES)
                    .spawn(move || work(&mut || shared.next()))
                    .expect("spawn a replay worker")
            })
            .collect();
        Self { shared, workers }
    }

    /// Let the workers start on `job`, the block after those announced
    /// before. A transaction whose sender has one in a block not yet
    /// executed waits until that one is expected or committed: its nonce is
    /// wrong before.
    pub(crate) fn announce(&self, job: &Arc<Job>) {
        let mut schedule = self.shared.schedule();
        let ready: Vec<usize> = job
            .first()
            .iter()
            .filter(|index| {
                let sender = job.transactions[**index].signer();
                let follower = job.reader(**index);
                // The newest block that has the sender decides.
                !schedule
                    .blocks
                    .iter()
                    .rev()
                    .find_map(|scheduled| scheduled.job.hold_back(&sender, follower))
                    .unwrap_or(false)
            })
            .copied()
            .collect();
        let mut scheduled = Scheduled {
            job: job.clone(),
            ready: BinaryHeap::new(),
        };
        for lane in ready {
            scheduled.ready(lane);
        }
        schedule.blocks.push_back(scheduled);
        drop(schedule);
        self.shared.readied.notify_all();
    }

    /// Hand the workers the transactions that [`Job::settle`] found due.
    pub(crate) fn requeue(&self, due: Vec<Reader>) {
        self.shared.requeue(due);
    }

    /// Note that `job`, the oldest block, is executed: the workers are done
    /// with it.
    pub(crate) fn finish(&self, job: &Arc<Job>) {
        job.finished.store(true, Ordering::Release);
        self.shared
            .schedule()
            .blocks
            .retain(|scheduled| !Arc::ptr_eq(&scheduled.job, job));
    }

    /// Take `jobs` from the workers, whose blocks will not execute.
    pub(crate) fn forget(&self, jobs: &VecDeque<Arc<Job>>) {
        self.shared
            .schedule()
            .blocks
            .retain(|scheduled| !jobs.iter().any(|job| Arc::ptr_eq(&scheduled.job, job)));
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.shared.schedule().closed = true;
        self.shared.readied.notify_all();
        for worker in self.workers.drain(..) {
            // A worker that panicked has reported it.
            let _ = worker.join();
        }
    }
}
