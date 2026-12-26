//! Decides which push may start next, so that sinks that hang do not delay the others.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use stepwell_core::Name;
use tokio::sync::oneshot;

use crate::engine::lock;

/// Pushes that are on their way at the same time.
const ALL: usize = 256;
/// The same for one sink.
const EACH: usize = 64;
/// After this number of failures in a row, a sink gets fewer turns until it succeeds again.
const FAILURES: u32 = 3;
/// Pushes to one failing sink.
const EACH_FAILING: usize = 2;
/// Pushes to all failing sinks.
const ALL_FAILING: usize = 64;

/// Namespace and name of a sink.
pub type Key = (Name, Name);

#[derive(Default)]
struct Sink {
    running: usize,
    failures: u32,
    /// Pushes that wait, in the order of their arrival.
    waiting: BTreeMap<u64, oneshot::Sender<Turn>>,
}

impl Sink {
    fn is_failing(&self) -> bool {
        self.failures >= FAILURES
    }
}

#[derive(Default)]
struct State {
    sinks: BTreeMap<Key, Sink>,
    arrivals: u64,
}

impl State {
    /// The sink whose push starts next: the one with the fewest pushes, then the one that has
    /// waited longest.
    fn next(&mut self) -> Option<Key> {
        let running: usize = self.sinks.values().map(|sink| sink.running).sum();
        let failing = self.sinks.values().filter(|sink| sink.is_failing());
        let failing: usize = failing.map(|sink| sink.running).sum();
        let free = ALL.saturating_sub(running);
        let may_start = |sink: &Sink| {
            if sink.is_failing() {
                free > 0 && sink.running < EACH_FAILING && failing < ALL_FAILING
            } else {
                // Some places always stay free for sinks that have none.
                sink.running < EACH && sink.running * 2 < free
            }
        };
        let candidates = self.sinks.iter().filter(|(_, sink)| may_start(sink));
        let candidates = candidates.filter_map(|(key, sink)| {
            let (arrival, _) = sink.waiting.first_key_value()?;
            Some((sink.running, *arrival, key))
        });
        candidates.min().map(|(_, _, key)| key.clone())
    }

    fn forget_if_idle(&mut self, key: &Key) {
        let is_idle =
            |sink: &Sink| sink.running == 0 && sink.failures == 0 && sink.waiting.is_empty();
        if self.sinks.get(key).is_some_and(is_idle) {
            self.sinks.remove(key);
        }
    }
}

/// All pushes that are on their way or wait for their turn.
#[derive(Default)]
pub struct Turns(Mutex<State>);

/// The right to send one push. It ends when this is dropped.
pub struct Turn {
    turns: Arc<Turns>,
    key: Key,
}

/// A push that waits for its turn. It gives up when this is dropped.
struct Waiting<'a> {
    turns: &'a Turns,
    key: &'a Key,
    arrival: u64,
}

/// Why a push did not get a turn.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// Its sink accepts nothing at the moment.
    SinkIsFailing,
    /// Too many other pushes are on their way.
    TooMany,
}

impl Turns {
    /// Waits for a turn, but not longer than the given number of times this long. If the sink is
    /// failing at the end of one of these times, it does not wait for the others.
    pub async fn wait(
        self: &Arc<Self>,
        key: &Key,
        time: Duration,
        times: u32,
    ) -> Result<Turn, Refused> {
        let (sender, mut receiver) = oneshot::channel();
        let waiting = {
            let mut state = lock(&self.0);
            state.arrivals += 1;
            let arrival = state.arrivals;
            let sink = state.sinks.entry(key.clone()).or_default();
            sink.waiting.insert(arrival, sender);
            Waiting {
                turns: self,
                key,
                arrival,
            }
        };
        self.start_next();
        let is_failing = || lock(&self.0).sinks.get(key).is_some_and(Sink::is_failing);
        let mut refused = Refused::TooMany;
        for _ in 0..times {
            if let Ok(Ok(turn)) = tokio::time::timeout(time, &mut receiver).await {
                return Ok(turn);
            }
            if is_failing() {
                refused = Refused::SinkIsFailing;
                break;
            }
        }
        drop(waiting);
        Err(refused)
    }

    /// Gives free places to pushes that wait.
    fn start_next(self: &Arc<Self>) {
        let mut started = Vec::new();
        {
            let mut state = lock(&self.0);
            while let Some(key) = state.next() {
                let Some(sink) = state.sinks.get_mut(&key) else {
                    break;
                };
                if let Some((_, sender)) = sink.waiting.pop_first()
                    && !sender.is_closed()
                {
                    sink.running += 1;
                    let turns = self.clone();
                    started.push((sender, Turn { turns, key }));
                }
            }
        }
        for (sender, turn) in started {
            // If the push has just given up, dropping its turn starts another one. This needs the
            // lock, which is free by now.
            let _ = sender.send(turn);
        }
    }
}

impl Turn {
    /// Remembers whether the sink has accepted the push.
    pub fn end(self, is_accepted: bool) {
        if let Some(sink) = lock(&self.turns.0).sinks.get_mut(&self.key) {
            sink.failures = if is_accepted {
                0
            } else {
                sink.failures.saturating_add(1)
            };
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        {
            let mut state = lock(&self.turns.0);
            if let Some(sink) = state.sinks.get_mut(&self.key) {
                sink.running -= 1;
            }
            state.forget_if_idle(&self.key);
        }
        self.turns.start_next();
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.turns.0);
        if let Some(sink) = state.sinks.get_mut(self.key) {
            sink.waiting.remove(&self.arrival);
        }
        state.forget_if_idle(self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOON: Duration = Duration::from_secs(1);

    fn key(sink: &str) -> Key {
        (Name::new("n").unwrap(), Name::new(sink).unwrap())
    }

    /// Starts as many pushes to a sink as possible.
    async fn fill(turns: &Arc<Turns>, sink: &str) -> Vec<Turn> {
        let mut all = Vec::new();
        while let Ok(turn) = turns.wait(&key(sink), SOON, 1).await {
            all.push(turn);
        }
        all
    }

    #[tokio::test(start_paused = true)]
    async fn sinks_that_hang_leave_places_for_others() {
        let turns = Arc::new(Turns::default());
        let mut hanging = Vec::new();
        for number in 0..10 {
            hanging.push(fill(&turns, &format!("hangs-{number}")).await);
        }
        assert_eq!(hanging[0].len(), EACH);
        assert!(hanging.iter().all(|turns| !turns.is_empty()));
        let healthy = turns.wait(&key("healthy"), SOON, 1).await;
        assert!(healthy.is_ok());
        assert_eq!(
            turns.wait(&key("hangs-0"), SOON, 1).await.err(),
            Some(Refused::TooMany)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_sink_has_a_small_share_until_it_succeeds() {
        let turns = Arc::new(Turns::default());
        for turn in fill(&turns, "a").await {
            turn.end(false);
        }
        let mut few = fill(&turns, "a").await;
        assert_eq!(few.len(), EACH_FAILING);
        let started = tokio::time::Instant::now();
        assert_eq!(
            turns.wait(&key("a"), SOON, 60).await.err(),
            Some(Refused::SinkIsFailing)
        );
        assert_eq!(started.elapsed(), SOON);
        assert_eq!(fill(&turns, "b").await.len(), EACH);
        few.remove(0).end(true);
        assert_eq!(few.len() + fill(&turns, "a").await.len(), EACH);
    }

    #[tokio::test(start_paused = true)]
    async fn all_failing_sinks_share_a_part_of_the_places() {
        let turns = Arc::new(Turns::default());
        let sinks: Vec<String> = (0..40).map(|number| format!("fails-{number}")).collect();
        for sink in &sinks {
            for _ in 0..FAILURES {
                turns
                    .wait(&key(sink), SOON, 1)
                    .await
                    .ok()
                    .unwrap()
                    .end(false);
            }
        }
        let mut running = Vec::new();
        for sink in &sinks {
            running.extend(fill(&turns, sink).await);
        }
        assert_eq!(running.len(), ALL_FAILING);
        assert_eq!(fill(&turns, "healthy").await.len(), EACH);
    }

    #[tokio::test(start_paused = true)]
    async fn pushes_to_a_slow_sink_keep_their_place() {
        let turns = Arc::new(Turns::default());
        let started = tokio::time::Instant::now();
        // The sink needs two seconds for each push.
        let push = async |_| {
            let turn = turns.wait(&key("slow"), SOON, 60).await.ok().unwrap();
            tokio::time::sleep(SOON * 2).await;
            turn.end(true);
        };
        futures_util::future::join_all((0..EACH * 10).map(push)).await;
        assert_eq!(started.elapsed(), SOON * 20);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_left_after_the_last_push() {
        let turns = Arc::new(Turns::default());
        let all = fill(&turns, "a").await;
        assert!(turns.wait(&key("a"), SOON, 1).await.is_err());
        drop(all);
        assert!(lock(&turns.0).sinks.is_empty());
    }
}
