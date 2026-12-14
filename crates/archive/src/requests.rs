//! How many range requests a remote archive has in flight: a limit that
//! follows how many answers a second it brings.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Requests in flight a remote archive starts with and never goes below:
/// calls loading their keys side by side, each walk checking 32 filters at
/// once, would open thousands, more than a server takes; fewer than this
/// leave a 50 ms round trip idle.
const START: usize = 256;
/// The limit goes no higher: about a gigabit a second of filter chunks and
/// index pages.
pub(crate) const MOST: usize = 1_024;
/// How long answers are counted for one rate.
const EPOCH: Duration = Duration::from_millis(250);
/// Answers an epoch needs for its rate to count.
const ANSWERS_AN_EPOCH: u64 = 64;
/// Epochs that reach the limit before the first trial and after a trial
/// that changed the limit.
const REST: u32 = 4;
/// Epochs between trials at most, a minute of requests held back: each
/// trial that changes nothing doubles the rest before the next.
const LONGEST_REST: u32 = 240;

/// The limit as the answers a second set it. While the limit holds requests
/// back, a trial puts another limit in force by turns with it; a higher one
/// is kept when it brought a tenth more answers both times, a lower one
/// when it brought no twentieth fewer. A line or a server that is full
/// answers no faster for more requests at once, so the limit stays; one
/// with room takes it up.
#[derive(Debug)]
struct Pace {
    /// The limit kept between trials.
    limit: usize,
    trial: Option<Trial>,
    /// When the epoch under way began.
    began: Instant,
    answers: u64,
    /// The epoch's answers whose requests were sent with the limit in force
    /// all but reached: only then does it hold anything back.
    reached: u64,
    /// Epochs that reach the limit to pass before the next trial, and after
    /// a trial that changes nothing.
    rest: u32,
    next_rest: u32,
    /// Whether the next trial is of a higher limit.
    higher: bool,
}

#[derive(Debug)]
struct Trial {
    other: usize,
    /// Answers in 1,000 s at the rate of each epoch counted so far, by
    /// turns under the limit and under the other; five make a trial.
    rates: Vec<u64>,
    /// Whether the epoch under way is the first under its limit: requests
    /// sent before the change still answer in it, so it is not counted.
    settling: bool,
}

impl Pace {
    fn new(limit: usize, now: Instant) -> Self {
        Self {
            limit,
            trial: None,
            began: now,
            answers: 0,
            reached: 0,
            rest: REST,
            next_rest: REST,
            higher: true,
        }
    }

    /// The limit requests start under.
    fn in_force(&self) -> usize {
        match &self.trial {
            Some(trial) if trial.rates.len() % 2 == 1 => trial.other,
            _ => self.limit,
        }
    }

    /// Takes one answer, and whether its request was sent with the limit in
    /// force all but reached. The limit in force, when that changed it.
    fn answered(&mut self, reached: bool, now: Instant) -> Option<usize> {
        self.answers += 1;
        self.reached += u64::from(reached);
        let lasted = now.duration_since(self.began);
        if lasted < EPOCH {
            return None;
        }
        let answers = std::mem::take(&mut self.answers);
        let reached = std::mem::take(&mut self.reached) * 8 >= answers * 7;
        self.began = now;
        // An epoch that outlasts its time had a gap in its answers.
        let steady = lasted < EPOCH * 2 && answers >= ANSWERS_AN_EPOCH;
        let micros = u64::try_from(lasted.as_micros()).unwrap_or(u64::MAX);
        let rate = answers.saturating_mul(1_000_000_000) / micros.max(1);
        let before = self.in_force();
        match &mut self.trial {
            None if steady && reached => {
                if self.rest > 0 {
                    self.rest -= 1;
                } else {
                    self.try_another(rate);
                }
            }
            None => {}
            Some(trial) if trial.settling => trial.settling = false,
            Some(trial) => {
                // More requests than the limit lets through must have been
                // waiting, or the two rates compare what was asked for.
                let held_back = trial.rates.len() % 2 == 0 || trial.other < self.limit;
                if !steady || (held_back && !reached) {
                    self.trial = None;
                } else {
                    trial.rates.push(rate);
                    trial.settling = true;
                    if trial.rates.len() == 5 {
                        self.decide();
                    }
                }
            }
        }
        let in_force = self.in_force();
        (in_force != before).then_some(in_force)
    }

    /// Starts a trial after an epoch under the limit at `rate`.
    fn try_another(&mut self, rate: u64) {
        let other = if self.higher {
            (self.limit * 3 / 2).min(MOST)
        } else {
            (self.limit * 2 / 3).max(START)
        };
        if other == self.limit {
            self.higher = !self.higher;
            return;
        }
        self.trial = Some(Trial {
            other,
            rates: vec![rate],
            settling: true,
        });
    }

    /// Ends a trial of five rates.
    fn decide(&mut self) {
        let Some(Trial { other, rates, .. }) = self.trial.take() else {
            return;
        };
        let [under, first, between, second, after] = rates[..] else {
            return;
        };
        // Against the better of the epochs around it, so that a rate
        // rising or falling by itself moves nothing.
        let (of, to) = if other > self.limit {
            (11, 10)
        } else {
            (19, 20)
        };
        let pays = |rate: u64, left: u64, right: u64| rate * to >= left.max(right) * of;
        if pays(first, under, between) && pays(second, between, after) {
            self.limit = other;
            self.rest = REST;
            self.next_rest = REST;
        } else {
            self.rest = self.next_rest;
            self.next_rest = (self.next_rest * 2).min(LONGEST_REST);
            self.higher = !self.higher;
        }
    }
}

/// The range requests one remote archive has in flight, of all its files.
#[derive(Debug)]
pub(crate) struct Requests {
    permits: Arc<Semaphore>,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    pace: Pace,
    in_flight: usize,
    /// Permits a lowered limit takes back as requests end.
    owed: usize,
}

impl Requests {
    pub(crate) fn new() -> Arc<Self> {
        Self::of(START)
    }

    /// With `limit` requests in flight at first.
    pub(crate) fn of(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(limit)),
            state: Mutex::new(State {
                pace: Pace::new(limit, Instant::now()),
                in_flight: 0,
                owed: 0,
            }),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A request's place among those in flight, once there is one.
    pub(crate) async fn start(self: &Arc<Self>) -> std::io::Result<Request> {
        let permit = self.permits.clone().acquire_owned().await;
        Ok(self.started(permit.map_err(std::io::Error::other)?))
    }

    /// A request's place among those in flight; `None` when it had to wait
    /// for one.
    pub(crate) fn start_now(self: &Arc<Self>) -> Option<Request> {
        let permit = self.permits.clone().try_acquire_owned().ok()?;
        Some(self.started(permit))
    }

    fn started(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Request {
        let mut state = self.state();
        state.in_flight += 1;
        Request {
            requests: self.clone(),
            permit: Some(permit),
            in_flight: state.in_flight,
            reached: state.in_flight * 8 >= state.pace.in_force() * 7,
        }
    }
}

/// One request in flight, until dropped.
#[derive(Debug)]
pub(crate) struct Request {
    requests: Arc<Requests>,
    permit: Option<OwnedSemaphorePermit>,
    in_flight: usize,
    reached: bool,
}

impl Request {
    /// The archive's requests in flight when this one started, itself
    /// among them.
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// The server answered the request in full.
    pub(crate) fn answered(&self) {
        self.answered_at(Instant::now());
    }

    fn answered_at(&self, now: Instant) {
        let mut state = self.requests.state();
        let before = state.pace.in_force();
        let Some(limit) = state.pace.answered(self.reached, now) else {
            return;
        };
        if limit > before {
            let more = limit - before;
            let cancelled = more.min(state.owed);
            state.owed -= cancelled;
            self.requests.permits.add_permits(more - cancelled);
        } else {
            state.owed += before - limit;
            state.owed -= self.requests.permits.forget_permits(state.owed);
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        let mut state = self.requests.state();
        state.in_flight -= 1;
        if state.owed > 0
            && let Some(permit) = self.permit.take()
        {
            state.owed -= 1;
            permit.forget();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server and a line as a trial sees them: `answers(limit)` answers
    /// an epoch with `limit` requests in flight, all of them wanted.
    struct Line<F: Fn(usize, u32) -> u64> {
        pace: Pace,
        now: Instant,
        epochs: u32,
        answers: F,
    }

    impl<F: Fn(usize, u32) -> u64> Line<F> {
        fn new(limit: usize, answers: F) -> Self {
            let now = Instant::now();
            Self {
                pace: Pace::new(limit, now),
                now,
                epochs: 0,
                answers,
            }
        }

        /// One epoch; the limits put in force in it.
        fn epoch(&mut self, reached: bool) -> Vec<usize> {
            let answers = (self.answers)(self.pace.in_force(), self.epochs);
            self.epochs += 1;
            let mut changes = Vec::new();
            for answer in 1..=answers {
                if answer == answers {
                    self.now += EPOCH;
                }
                changes.extend(self.pace.answered(reached, self.now));
            }
            changes
        }

        /// The limit kept after `epochs` epochs that reach the limit.
        fn after(&mut self, epochs: u32) -> usize {
            for _ in 0..epochs {
                self.epoch(true);
            }
            self.pace.limit
        }
    }

    /// A limit that holds requests back rises while more requests in
    /// flight bring more answers, and stops where they bring no more.
    #[test]
    fn a_limit_that_binds_rises_while_more_requests_bring_more_answers() {
        // Room for 600 requests in flight.
        let mut line = Line::new(START, |limit, _| limit.min(600) as u64);
        assert_eq!(line.after(REST), START, "no trial yet");
        // A trial: the epoch before it, then four changes of the limit
        // with two epochs each.
        assert_eq!(line.epoch(true), [384], "the higher limit by turns");
        assert!(line.epoch(true).is_empty(), "settling");
        assert_eq!(line.epoch(true), [START]);
        assert_eq!(line.after(1), START);
        assert_eq!(line.epoch(true), [384]);
        assert_eq!(line.after(1), START);
        assert_eq!(line.epoch(true), [START]);
        assert_eq!(line.after(1), START);
        assert_eq!(line.epoch(true), [384], "kept");
        assert_eq!(line.pace.limit, 384);
        assert_eq!(line.after(200), 576, "600 of 864 answer: no more");
    }

    /// More requests in flight that bring no more answers leave the limit
    /// where it is, and are tried more and more rarely.
    #[test]
    fn a_full_line_keeps_the_limit() {
        let mut line = Line::new(START, |_, _| 500);
        let mut trials = Vec::new();
        for epoch in 0..1_000 {
            let began = line.pace.trial.is_none();
            if line.epoch(true) == [384] && began {
                trials.push(epoch);
            }
        }
        assert_eq!(line.pace.limit, START);
        // A trial takes nine epochs; the rest after it doubles from 4 to
        // 240, and one more epoch finds no lower limit to try.
        assert_eq!(trials, [4, 18, 36, 62, 104, 178, 316, 566, 816]);
    }

    /// A limit above the start falls when fewer requests in flight bring
    /// as many answers, to no lower than the start.
    #[test]
    fn a_limit_no_better_than_a_lower_one_falls() {
        let mut line = Line::new(864, |limit, _| limit.min(300) as u64);
        assert_eq!(line.after(400), 384, "300 of 384 answer");
        let mut line = Line::new(864, |_, _| 500);
        assert_eq!(line.after(400), START);
    }

    /// Answers that come faster by themselves, whatever the limit, move it
    /// nowhere.
    #[test]
    fn a_rate_rising_by_itself_moves_no_limit() {
        // A twelfth more each epoch.
        let rising = |_: usize, epoch: u32| 100 * 13u64.pow(epoch) / 12u64.pow(epoch);
        let mut line = Line::new(START, rising);
        assert_eq!(line.after(13), START, "a higher limit was tried");
        assert_eq!(line.pace.next_rest, REST * 2);

        let mut line = Line::new(576, rising);
        line.pace.higher = false;
        assert_eq!(line.after(13), 576, "a lower limit was tried");
        assert_eq!(line.pace.next_rest, REST * 2);
    }

    /// A trial ends when the limit stops holding requests back or the
    /// answers stop coming, and the limit is as before it.
    #[test]
    fn a_trial_ends_with_the_requests_it_measures() {
        let few = |limit: usize, epoch: u32| {
            if epoch == 11 {
                ANSWERS_AN_EPOCH - 1
            } else {
                limit as u64
            }
        };
        let mut line = Line::new(START, few);
        line.after(REST);
        assert_eq!(line.epoch(true), [384]);
        line.after(1);
        assert_eq!(line.epoch(false), [START], "need not be reached");
        assert!(line.epoch(false).is_empty(), "settling");
        assert!(line.epoch(false).is_empty(), "the limit is not reached");
        assert!(line.pace.trial.is_none());

        assert_eq!(line.epoch(true), [384], "the next epoch that reaches it");
        line.after(1);
        assert_eq!(line.epoch(true), [START], "too few answers");
        assert!(line.pace.trial.is_none());
        assert_eq!(line.pace.limit, START);
    }

    /// A lowered limit takes its permits back as requests end, and a
    /// raised one hands out more.
    #[tokio::test]
    async fn a_changed_limit_changes_how_many_requests_start() {
        let requests = Requests::of(START);
        let fill = |requests: &Arc<Requests>| -> Vec<Request> {
            (0..MOST).filter_map(|_| requests.start_now()).collect()
        };
        let held = fill(&requests);
        assert_eq!(held.len(), START);
        assert_eq!(held[START - 1].in_flight(), START);

        // Epochs of 100 answers by the last request, sent with the limit
        // reached, until a trial puts the higher limit in force.
        let mut now = Instant::now();
        let mut epoch = |held: &[Request]| {
            let last = held.last().expect("held");
            for answer in 1..=100 {
                if answer == 100 {
                    now += EPOCH;
                }
                last.answered_at(now);
            }
        };
        for _ in 0..=REST {
            epoch(&held);
        }
        let more = fill(&requests);
        assert_eq!(more.len(), 384 - START);

        // Two epochs on, the limit is the lower one again: it takes back
        // the permits of requests as they end.
        epoch(&more);
        epoch(&more);
        drop(more);
        assert!(requests.start_now().is_none());
        drop(held);
        assert_eq!(fill(&requests).len(), START);
    }
}
