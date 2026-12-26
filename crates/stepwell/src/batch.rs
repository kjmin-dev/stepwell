//! Works on several attempts in one invocation that may send only a limited number of requests.
//!
//! On Cloudflare, one request can cause 32 invocations of Workers, and each call through a
//! service binding counts. Every further call fails. An attempt that has used them up could
//! neither extend its lease nor report its result, so the calls are shared out here.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::join_all;
use futures_util::stream::FuturesUnordered;
use stepwell_protocol::{AttemptMessage, Lease, Started};

use crate::{Client, Executor, Processed, Request, Response, Transport, TransportError};

/// Calls that are kept for the report of each attempt, which has to be repeated if it fails.
const REPORT: u32 = 3;
/// Longest time of an invocation that consumes a queue.
const LONGEST_MS: i64 = 15 * 60_000;
/// Calls that the longest attempt needs: its start, 14 heartbeats, one page of inputs, and its
/// report. This is assumed for a kind of task until the first attempt has started.
const LONGEST: u32 = 1 + 14 + 1 + REPORT;
/// Time after which no further attempt begins. Another invocation has more time left for it.
const ADMIT_FOR: Duration = Duration::from_secs(30);
/// Pauses after failed calls of an attempt double up to this one, so an interruption does not use
/// up all calls.
const LONGEST_PAUSE: Duration = Duration::from_secs(16);

/// The calls of one invocation.
struct Budget(Mutex<Calls>);

struct Calls {
    left: u32,
    /// Calls that running attempts still need.
    kept: HashMap<usize, u32>,
    /// Calls that attempts need in total, by kind.
    known: HashMap<String, u32>,
}

impl Budget {
    fn new(calls: u32) -> Self {
        Self(Mutex::new(Calls {
            left: calls,
            kept: HashMap::new(),
            known: HashMap::new(),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Calls> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether there are enough calls for another attempt.
    fn has_room(&self, attempt: usize, kind: &str) -> bool {
        let calls = self.lock();
        calls.free(attempt) >= calls.needed(kind)
    }

    /// Keeps the calls of an attempt.
    fn begin(&self, attempt: usize, kind: &str) {
        let mut calls = self.lock();
        let needed = calls.needed(kind);
        calls.kept.insert(attempt, needed);
    }

    fn finish(&self, attempt: usize) {
        self.lock().kept.remove(&attempt);
    }
}

impl Calls {
    fn needed(&self, kind: &str) -> u32 {
        self.known.get(kind).copied().unwrap_or(LONGEST)
    }

    /// Calls that no other attempt needs.
    fn free(&self, attempt: usize) -> u32 {
        let others = self.kept.iter().filter(|(other, _)| **other != attempt);
        self.left.saturating_sub(others.map(|(_, kept)| kept).sum())
    }
}

/// Heartbeats that an attempt sends in this time.
fn heartbeats(remaining_ms: i64, interval_ms: i64) -> u32 {
    let time = remaining_ms.clamp(0, LONGEST_MS);
    u32::try_from((time - 1).div_euclid(interval_ms.max(1))).unwrap_or(0)
}

/// The transport of one attempt.
struct Limited<T> {
    client: Client<T>,
    budget: Arc<Budget>,
    attempt: usize,
    kind: String,
    progress: Mutex<Progress>,
}

#[derive(Clone, Copy, Default)]
struct Progress {
    interval_ms: i64,
    failures: u32,
    /// When the next call may be sent.
    next: Duration,
}

impl<T: Transport> Limited<T> {
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a call, or returns the answer if none is left.
    fn take(&self, action: &str) -> Result<(), Result<Response, TransportError>> {
        if self.elapsed() < self.progress().next {
            let reason = "the last call has failed a moment ago";
            return Err(Err(TransportError::new(reason)));
        }
        let mut calls = self.budget.lock();
        let kept = if action == "complete" { 0 } else { REPORT };
        if calls.free(self.attempt) > kept {
            calls.left -= 1;
            return Ok(());
        }
        // Repeating the call later would not help.
        let body = serde_json::json!({ "error": {
            "code": "no_calls_left",
            "message": "this invocation cannot call another Worker any more",
            "retryable": false,
        } });
        let body = body.to_string().into_bytes();
        Err(Ok(Response {
            status: 503,
            retry_after: None,
            body,
        }))
    }

    /// Learns from an answer how many calls the attempt still needs.
    fn learn(&self, action: &str, answer: &Response) {
        let mut progress = self.progress();
        let (needed, is_start) = if action == "start" {
            let Ok(started) = serde_json::from_slice::<Started>(&answer.body) else {
                return;
            };
            progress.interval_ms = started.heartbeat_ms;
            let pages = u32::from(started.inputs > 0);
            let beats = heartbeats(started.remaining_ms, started.heartbeat_ms);
            (beats + pages + REPORT, true)
        } else if action == "heartbeat" {
            let Ok(lease) = serde_json::from_slice::<Lease>(&answer.body) else {
                return;
            };
            let beats = heartbeats(lease.remaining_ms, progress.interval_ms);
            (beats + REPORT, false)
        } else {
            return;
        };
        let mut calls = self.budget.lock();
        calls.kept.insert(self.attempt, needed);
        if is_start {
            let known = calls.known.entry(self.kind.clone()).or_default();
            *known = (*known).max(needed + 1);
        }
    }
}

impl<T: Transport> Transport for Limited<T> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let path = request.path.split('?').next().unwrap_or_default();
        let action = path.rsplit('/').next().unwrap_or_default().to_owned();
        if let Err(answer) = self.take(&action) {
            return answer;
        }
        let answer = self.client.0.transport.send(request).await;
        let is_answered = answer.as_ref().is_ok_and(|answer| answer.status < 500);
        {
            let mut progress = self.progress();
            progress.failures = if is_answered {
                0
            } else {
                progress.failures + 1
            };
            progress.next = match progress.failures {
                0 => Duration::ZERO,
                failures => {
                    let pause = Duration::from_secs(1 << failures.min(10));
                    self.elapsed() + pause.min(LONGEST_PAUSE)
                }
            };
        }
        if let Ok(answer) = &answer
            && answer.status == 200
        {
            self.learn(&action, answer);
        }
        answer
    }

    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + crate::MaybeSend {
        self.client.0.transport.sleep(duration)
    }

    fn elapsed(&self) -> Duration {
        self.client.0.transport.elapsed()
    }
}

impl<T: Transport> Executor<T> {
    /// Works on all messages for which the invocation has enough calls, and tells what happened
    /// to each of them. Messages that it does not mention were not started.
    pub(crate) async fn process_batch(
        &self,
        messages: Vec<AttemptMessage>,
        finish: impl Fn(usize, Processed),
    ) {
        let messages = messages.into_iter().enumerate();
        let transport = &self.client().0.transport;
        let Some(limit) = transport.call_limit() else {
            let all = messages.map(async |(no, message)| finish(no, self.process(message).await));
            join_all(all).await;
            return;
        };
        let budget = Arc::new(Budget::new(limit));
        let begin = transport.elapsed();
        let fits = |(no, message): &(usize, AttemptMessage)| {
            transport.elapsed().saturating_sub(begin) < ADMIT_FOR
                && budget.has_room(*no, &message.kind)
        };
        let mut waiting = messages.peekable();
        let mut running = FuturesUnordered::new();
        std::future::poll_fn(|context| {
            loop {
                while let Some((attempt, message)) = waiting.next_if(fits) {
                    budget.begin(attempt, &message.kind);
                    let limited = Limited {
                        client: self.client().clone(),
                        budget: budget.clone(),
                        attempt,
                        kind: message.kind.clone(),
                        progress: Mutex::default(),
                    };
                    let executor = self.with_transport(limited);
                    running.push(async move { (attempt, executor.process(message).await) });
                }
                match running.poll_next_unpin(context) {
                    Poll::Ready(Some((attempt, processed))) => {
                        budget.finish(attempt);
                        finish(attempt, processed);
                    }
                    Poll::Ready(None) => return Poll::Ready(()),
                    // The answer to a start may leave calls for another attempt.
                    Poll::Pending if waiting.peek().is_some_and(fits) => {}
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::{Failure, Success};

    /// The answer to a start, as the protocol defines it.
    const STARTED: &str = include_str!("../../../fixtures/protocol/v1/start.response.json");

    /// An engine that counts its calls. The kind of a task tells how long its attempts may run, in
    /// seconds, and each one works for this time.
    #[derive(Clone)]
    struct Fake {
        begin: Instant,
        limit: Option<u32>,
        /// The time in which the engine cannot be reached, in seconds.
        away: std::ops::Range<u64>,
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl Transport for Fake {
        async fn send(&self, request: Request) -> Result<Response, TransportError> {
            let action = request.path.rsplit('/').next().unwrap().to_owned();
            self.calls.lock().unwrap().push(action.clone());
            sleep(Duration::from_millis(10)).await;
            if self.away.contains(&self.begin.elapsed().as_secs()) {
                return Err(TransportError::new("connection refused"));
            }
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            let limit: i64 = body["task"].as_str().unwrap().parse().unwrap();
            let limit = limit * 1_000;
            let lease = if limit > 300_000 { 180_000 } else { 60_000 };
            let elapsed = i64::try_from(self.begin.elapsed().as_millis()).unwrap();
            let body = match action.as_str() {
                "start" => {
                    let mut started: serde_json::Value = serde_json::from_str(STARTED).unwrap();
                    started["payload"] = serde_json::Value::Null;
                    started["inputs"] = 0.into();
                    started["tries"] = 0.into();
                    started["lease_ms"] = lease.min(limit).into();
                    started["heartbeat_ms"] = (lease / 3).into();
                    started["remaining_ms"] = limit.into();
                    started
                }
                "heartbeat" => {
                    let left = limit - elapsed;
                    serde_json::json!({ "lease_ms": lease.min(left), "remaining_ms": left })
                }
                _ => serde_json::json!({ "accepted": true }),
            };
            let body = serde_json::to_vec(&body).unwrap();
            Ok(Response {
                status: 200,
                retry_after: None,
                body,
            })
        }

        async fn sleep(&self, duration: Duration) {
            sleep(duration).await;
        }

        fn elapsed(&self) -> Duration {
            self.begin.elapsed()
        }

        fn call_limit(&self) -> Option<u32> {
            self.limit
        }
    }

    async fn work(attempt: crate::Attempt, share: u64) -> Result<Success, Failure> {
        let seconds: u64 = attempt.task().parse()?;
        let work = sleep(Duration::from_millis(seconds * 10 * share));
        attempt.until_canceled(work).await?;
        Ok(Success::empty())
    }

    /// Runs attempts with these limits, each for `share` percent of its limit. Returns what
    /// happened to them and the calls.
    async fn run(
        limit: Option<u32>,
        away: std::ops::Range<u64>,
        share: u64,
        attempts: &[u64],
    ) -> (Vec<Option<Processed>>, Vec<String>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let fake = Fake {
            begin: Instant::now(),
            limit,
            away,
            calls: calls.clone(),
        };
        let client = Client::with_transport(fake, "token").unwrap();
        let executor =
            Executor::new(client, "r").handle_fn("k", move |attempt| work(attempt, share));
        let messages = attempts.iter().zip(1..).map(|(seconds, attempt)| {
            let message = serde_json::json!({
                "v": 1, "graph": "g", "task": seconds.to_string(), "kind": "k", "attempt": attempt,
                "token": "swr_1_1_x",
            });
            serde_json::from_value(message).unwrap()
        });
        let results = Mutex::new(vec![None; attempts.len()]);
        let finish = |no: usize, processed| results.lock().unwrap()[no] = Some(processed);
        executor.process_batch(messages.collect(), finish).await;
        let calls = calls.lock().unwrap().clone();
        (results.into_inner().unwrap(), calls)
    }

    const DONE: Option<Processed> = Some(Processed::Reported { accepted: true });

    #[tokio::test(start_paused = true)]
    async fn a_batch_of_short_attempts_stays_within_the_limit() {
        let (results, calls) = run(Some(28), 0..0, 1, &[60; 16]).await;
        assert!(calls.len() <= 28, "{} calls", calls.len());
        let done = results.iter().filter(|result| **result == DONE).count();
        let left = results.iter().filter(|result| result.is_none()).count();
        assert_eq!(done + left, 16, "{results:?}");
        assert!(done >= 10, "only {done} attempts ran");
        let reports = calls.iter().filter(|call| *call == "complete").count();
        assert_eq!(reports, done, "every attempt that has started was reported");
    }

    #[tokio::test(start_paused = true)]
    async fn long_attempts_run_one_at_a_time() {
        let (results, calls) = run(Some(28), 0..0, 95, &[870, 870]).await;
        assert_eq!(results, [DONE, None]);
        assert!(calls.len() <= 17, "{} calls", calls.len());
    }

    #[tokio::test(start_paused = true)]
    async fn an_interruption_leaves_calls_for_the_report() {
        let (results, calls) = run(Some(28), 200..330, 95, &[870]).await;
        assert_eq!(results, [DONE]);
        assert!(calls.len() <= 28, "{} calls", calls.len());
        // The engine is away when the attempt ends.
        let (results, calls) = run(Some(28), 820..850, 95, &[870]).await;
        assert_eq!(results, [DONE]);
        assert!(calls.len() <= 28, "{} calls", calls.len());
    }

    #[tokio::test(start_paused = true)]
    async fn an_engine_that_stays_away_gets_a_limited_number_of_calls() {
        let (results, calls) = run(Some(28), 1..2_000, 5, &[100; 4]).await;
        assert!(calls.len() <= 28, "{} calls", calls.len());
        assert!(results.iter().all(|result| *result != DONE), "{results:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_limit_all_attempts_run_at_once() {
        let begin = Instant::now();
        let (results, calls) = run(None, 0..0, 10, &[60; 40]).await;
        assert_eq!(results, [DONE; 40]);
        assert_eq!(calls.len(), 80);
        assert!(begin.elapsed() < Duration::from_secs(7));
    }

    #[test]
    fn heartbeats_are_counted_like_the_sdk_sends_them() {
        for (remaining, interval, expected) in [
            (1_000, 20_000, 0),
            (60_000, 20_000, 2),
            (300_000, 20_000, 14),
            (600_000, 60_000, 9),
            (86_400_000, 60_000, 14),
        ] {
            assert_eq!(heartbeats(remaining, interval), expected);
        }
    }
}
