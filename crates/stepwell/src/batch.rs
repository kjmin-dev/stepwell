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
use futures_util::stream::FuturesUnordered;
use stepwell_protocol::{AttemptMessage, Heartbeat, Lease, Started};

use crate::client::{NO_CALLS_LEFT, engine_error};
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
/// The same for a report that has only its last calls left. These pauses grow faster.
const LONGEST_REPORT_PAUSE: Duration = Duration::from_secs(240);

/// The calls of one invocation.
struct Budget(Mutex<Calls>);

/// Two rules decide who gets a call:
///
/// 1. Every attempt that has begun keeps the calls for its report. Nothing else can use them, so
///    a finished result always has a way to the engine.
/// 2. Everything else is a plan. How long an attempt may run is known only after its start, so
///    the plans can need more calls than there are. Heartbeats then take what they find, while
///    checkpoints and further pages of inputs leave the plans of the other attempts alone.
struct Calls {
    left: u32,
    kept: HashMap<usize, Kept>,
    /// Calls that attempts need in total, by kind.
    known: HashMap<String, u32>,
}

/// Calls of an attempt that has begun.
#[derive(Clone, Copy, Default)]
struct Kept {
    /// For its report.
    report: u32,
    /// For its start and its heartbeats.
    other: u32,
    /// For its first page of inputs.
    page: u32,
}

/// What a call is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    Start,
    Heartbeat,
    /// A heartbeat that saves a checkpoint.
    Save,
    Inputs,
    Report,
}

impl Purpose {
    fn of(request: &Request) -> Self {
        let path = request.path.split('?').next().unwrap_or_default();
        match path.rsplit('/').next().unwrap_or_default() {
            "start" => Self::Start,
            "complete" => Self::Report,
            "heartbeat" => match serde_json::from_slice::<Heartbeat>(&request.body) {
                Ok(beat) if beat.checkpoint.is_some() => Self::Save,
                _ => Self::Heartbeat,
            },
            _ => Self::Inputs,
        }
    }
}

/// Why a call cannot be sent.
#[derive(Debug, PartialEq, Eq)]
enum Refused {
    /// Another attempt may give calls back when it ends.
    Now,
    Forever,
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
    fn has_room(&self, kind: &str) -> bool {
        let calls = self.lock();
        let planned: u32 = calls.kept.values().map(Kept::all).sum();
        calls.left >= planned + calls.needed(kind)
    }

    /// Keeps the calls of an attempt.
    fn begin(&self, attempt: usize, kind: &str) {
        let mut calls = self.lock();
        let kept = Kept {
            report: REPORT,
            other: calls.needed(kind).saturating_sub(REPORT),
            page: 0,
        };
        calls.kept.insert(attempt, kept);
    }

    fn finish(&self, attempt: usize) {
        self.lock().kept.remove(&attempt);
    }
}

impl Kept {
    fn all(&self) -> u32 {
        self.report + self.other + self.page
    }
}

impl Calls {
    fn needed(&self, kind: &str) -> u32 {
        self.known.get(kind).copied().unwrap_or(LONGEST)
    }

    /// Calls that are left if the other attempts keep this much.
    fn beyond(&self, attempt: usize, kept: impl Fn(&Kept) -> u32) -> u32 {
        let others = self.kept.iter().filter(|(other, _)| **other != attempt);
        self.left
            .saturating_sub(others.map(|(_, calls)| kept(calls)).sum())
    }

    /// Takes a call. `beats` is the number of heartbeats that the attempt still needs.
    fn take(&mut self, attempt: usize, purpose: Purpose, beats: u32) -> Result<(), Refused> {
        let mut own = self.kept.get(&attempt).copied().unwrap_or_default();
        let for_reports = self.beyond(attempt, |kept| kept.report);
        let unplanned = self.beyond(attempt, Kept::all);
        let is_free = match purpose {
            Purpose::Report => for_reports > 0,
            Purpose::Start | Purpose::Heartbeat => for_reports > own.report,
            Purpose::Inputs if own.page > 0 => for_reports > own.report,
            // It may use the calls of its own heartbeats, because the work cannot begin without
            // its inputs.
            Purpose::Inputs => unplanned > own.report,
            Purpose::Save => unplanned > own.report + own.page + beats,
        };
        if !is_free {
            let can_wait = purpose == Purpose::Report && self.kept.len() > 1;
            return Err(if can_wait {
                Refused::Now
            } else {
                Refused::Forever
            });
        }
        self.left -= 1;
        match purpose {
            Purpose::Report => own.report = own.report.saturating_sub(1),
            Purpose::Inputs => own.page = 0,
            Purpose::Start | Purpose::Heartbeat | Purpose::Save => {}
        }
        self.kept.insert(attempt, own);
        Ok(())
    }
}

/// Heartbeats that an attempt sends in this time.
fn heartbeats(remaining_ms: i64, interval_ms: i64) -> u32 {
    let time = remaining_ms.clamp(0, LONGEST_MS);
    u32::try_from((time - 1).div_euclid(interval_ms.max(1))).unwrap_or(0)
}

/// Whether the call will not be repeated. An answer of something else than the engine, such as a
/// proxy, does not count.
fn is_final(answer: &Response) -> bool {
    let error = || engine_error(answer).is_some_and(|error| !error.retryable);
    answer.status < 300 || answer.status == 413 || error()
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
    /// When the attempt has to end.
    end: Duration,
    /// Calls that have failed in a row.
    failures: u32,
    /// The same for reports.
    failed_reports: u32,
    /// When the next call may be sent.
    next: Duration,
}

impl<T: Transport> Limited<T> {
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a call, or returns the answer if there is none.
    fn take(&self, purpose: Purpose) -> Result<(), Result<Response, TransportError>> {
        let progress = *self.progress();
        let now = self.elapsed();
        if now < progress.next {
            let reason = "the last call has failed a moment ago";
            return Err(Err(TransportError::new(reason)));
        }
        let remaining = i64::try_from(progress.end.saturating_sub(now).as_millis());
        let beats = heartbeats(remaining.unwrap_or(i64::MAX), progress.interval_ms);
        let taken = self.budget.lock().take(self.attempt, purpose, beats);
        taken.map_err(|refused| match refused {
            Refused::Now => {
                let reason = "all calls of this invocation are kept for other attempts";
                Err(TransportError::new(reason))
            }
            Refused::Forever => {
                let message = match purpose {
                    Purpose::Save => {
                        "the checkpoint was not saved, because this invocation needs its last \
                         calls for heartbeats and reports"
                    }
                    _ => "this invocation cannot call another Worker any more",
                };
                let body = serde_json::json!({ "error": {
                    "code": NO_CALLS_LEFT, "message": message, "retryable": false,
                } });
                Ok(Response {
                    status: 503,
                    retry_after: None,
                    body: body.to_string().into_bytes(),
                })
            }
        })
    }

    /// Learns from an answer how many calls the attempt still needs.
    fn learn(&self, purpose: Purpose, sent: Duration, answer: &Response) {
        let mut progress = self.progress();
        let (remaining_ms, page) = match purpose {
            Purpose::Start => {
                let Ok(started) = serde_json::from_slice::<Started>(&answer.body) else {
                    return;
                };
                progress.interval_ms = started.heartbeat_ms;
                (started.remaining_ms, Some(u32::from(started.inputs > 0)))
            }
            Purpose::Heartbeat | Purpose::Save => {
                let Ok(lease) = serde_json::from_slice::<Lease>(&answer.body) else {
                    return;
                };
                (lease.remaining_ms, None)
            }
            Purpose::Inputs | Purpose::Report => return,
        };
        progress.end = sent + Duration::from_millis(u64::try_from(remaining_ms).unwrap_or(0));
        let beats = heartbeats(remaining_ms, progress.interval_ms);
        let mut calls = self.budget.lock();
        if let Some(kept) = calls.kept.get_mut(&self.attempt) {
            kept.other = beats;
            kept.page = page.unwrap_or(kept.page);
        }
        if let Some(page) = page {
            let needed = 1 + beats + page + REPORT;
            let known = calls.known.entry(self.kind.clone()).or_default();
            *known = (*known).max(needed);
        }
    }

    /// The pause after a failed call.
    fn pause(&self, purpose: Purpose, progress: &mut Progress) -> Duration {
        progress.failures += 1;
        let doubled = Duration::from_secs(1 << progress.failures.min(10));
        if purpose != Purpose::Report {
            return doubled.min(LONGEST_PAUSE);
        }
        progress.failed_reports += 1;
        let failures = progress.failed_reports.min(5);
        let calls = self.budget.lock().beyond(self.attempt, Kept::all);
        if calls > REPORT {
            Duration::from_secs(1 << failures).min(LONGEST_PAUSE)
        } else {
            Duration::from_secs(1 << (2 * failures)).min(LONGEST_REPORT_PAUSE)
        }
    }
}

impl<T: Transport> Transport for Limited<T> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let purpose = Purpose::of(&request);
        if let Err(answer) = self.take(purpose) {
            return answer;
        }
        let sent = self.elapsed();
        let answer = self.client.0.transport.send(request).await;
        {
            let mut progress = self.progress();
            if answer.as_ref().is_ok_and(is_final) {
                progress.failures = 0;
                progress.next = Duration::ZERO;
            } else {
                progress.next = self.elapsed() + self.pause(purpose, &mut progress);
            }
        }
        if let Ok(answer) = &answer
            && answer.status == 200
        {
            self.learn(purpose, sent, answer);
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
    /// Works on all messages for which the invocation has enough calls and connections, and tells
    /// what happened to each of them. Messages that it does not mention were not started.
    pub(crate) async fn process_batch(
        &self,
        messages: Vec<AttemptMessage>,
        finish: impl Fn(usize, Processed),
    ) {
        let transport = &self.client().0.transport;
        let budget = transport
            .call_limit()
            .map(|calls| Arc::new(Budget::new(calls)));
        let most = transport.attempt_limit().unwrap_or(usize::MAX);
        let begin = transport.elapsed();
        let fits = |running: usize, message: &AttemptMessage| {
            running < most
                && transport.elapsed().saturating_sub(begin) < ADMIT_FOR
                && budget
                    .as_ref()
                    .is_none_or(|budget| budget.has_room(&message.kind))
        };
        let mut waiting = messages.into_iter().enumerate().peekable();
        let mut running = FuturesUnordered::new();
        std::future::poll_fn(|context| {
            loop {
                while let Some((attempt, message)) =
                    waiting.next_if(|(_, message)| fits(running.len(), message))
                {
                    let limited = budget.as_ref().map(|budget| {
                        budget.begin(attempt, &message.kind);
                        self.with_transport(Limited {
                            client: self.client().clone(),
                            budget: budget.clone(),
                            attempt,
                            kind: message.kind.clone(),
                            progress: Mutex::default(),
                        })
                    });
                    running.push(async move {
                        let processed = match limited {
                            Some(executor) => executor.process(message).await,
                            None => self.process(message).await,
                        };
                        (attempt, processed)
                    });
                }
                match running.poll_next_unpin(context) {
                    Poll::Ready(Some((attempt, processed))) => {
                        if let Some(budget) = &budget {
                            budget.finish(attempt);
                        }
                        finish(attempt, processed);
                    }
                    Poll::Ready(None) => return Poll::Ready(()),
                    // The answer to a start may leave calls for another attempt.
                    Poll::Pending
                        if waiting
                            .peek()
                            .is_some_and(|(_, message)| fits(running.len(), message)) => {}
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::{Attempt, Failure, Success};

    /// The answer to a start, as the protocol defines it.
    const STARTED: &str = include_str!("../../../fixtures/protocol/v1/start.response.json");
    /// Calls of an invocation with a service binding.
    const CALLS: Option<u32> = Some(28);

    /// An engine that counts its calls. The key of a task tells how long its attempts may run, in
    /// seconds.
    #[derive(Clone)]
    struct Fake {
        begin: Instant,
        call_limit: Option<u32>,
        attempt_limit: Option<usize>,
        /// Pages of inputs that each attempt has, with one input on each.
        pages: u32,
        /// The time in which the engine cannot be reached, in milliseconds.
        away: Range<u64>,
        state: Arc<Mutex<State>>,
    }

    #[derive(Default)]
    struct State {
        calls: Vec<String>,
        /// The start and the end of the lease of each attempt.
        attempts: HashMap<u64, (Instant, Instant)>,
        /// The outcomes that have arrived.
        outcomes: HashMap<u64, serde_json::Value>,
    }

    impl Fake {
        fn new() -> Self {
            Self {
                begin: Instant::now(),
                call_limit: CALLS,
                attempt_limit: None,
                pages: 0,
                away: 0..0,
                state: Arc::default(),
            }
        }

        fn page(&self, path: &str) -> serde_json::Value {
            let number = path.split_once("cursor=").map_or("0", |(_, cursor)| cursor);
            let number: u32 = number.parse().unwrap();
            let input = serde_json::json!({
                "key": format!("input-{number}"), "on": "succeeded", "state": "succeeded",
                "result": number, "digest": null, "error": null,
            });
            let next = (number + 1 < self.pages).then(|| (number + 1).to_string());
            serde_json::json!({ "inputs": [input], "next": next })
        }

        fn answer(&self, action: &str, body: &serde_json::Value) -> (u16, serde_json::Value) {
            let now = Instant::now();
            let mut state = self.state.lock().unwrap();
            let number = body["attempt"].as_u64().unwrap();
            let limit: u64 = body["task"].as_str().unwrap().parse().unwrap();
            let lease = if limit > 300 { 180 } else { 60 };
            if action == "complete" {
                state.outcomes.insert(number, body["outcome"].clone());
                return (200, serde_json::json!({ "accepted": true }));
            }
            let (start, lease_end) = *state.attempts.entry(number).or_insert((now, now));
            let left = (start + Duration::from_secs(limit)).saturating_duration_since(now);
            let left = u64::try_from(left.as_millis()).unwrap();
            if action == "heartbeat" && now >= lease_end {
                let error = serde_json::json!({
                    "code": "attempt_over", "message": "the lease has ended", "retryable": false,
                });
                return (410, serde_json::json!({ "error": error }));
            }
            let lease_ms = left.min(lease * 1_000);
            let extended = now + Duration::from_millis(lease_ms);
            state.attempts.insert(number, (start, extended));
            if action == "heartbeat" {
                let lease = serde_json::json!({ "lease_ms": lease_ms, "remaining_ms": left });
                return (200, lease);
            }
            let mut started: serde_json::Value = serde_json::from_str(STARTED).unwrap();
            started["payload"] = serde_json::Value::Null;
            started["checkpoint"] = serde_json::Value::Null;
            started["inputs"] = self.pages.into();
            started["lease_ms"] = lease_ms.into();
            started["heartbeat_ms"] = (lease * 1_000 / 3).into();
            started["remaining_ms"] = left.into();
            (200, started)
        }
    }

    impl Transport for Fake {
        async fn send(&self, request: Request) -> Result<Response, TransportError> {
            let path = request.path.split('?').next().unwrap();
            let action = path.rsplit('/').next().unwrap().to_owned();
            self.state.lock().unwrap().calls.push(action.clone());
            sleep(Duration::from_millis(10)).await;
            let elapsed = u64::try_from(self.begin.elapsed().as_millis()).unwrap();
            if self.away.contains(&elapsed) {
                return Err(TransportError::new("connection refused"));
            }
            let (status, body) = if request.method == "GET" {
                (200, self.page(&request.path))
            } else {
                self.answer(&action, &serde_json::from_slice(&request.body).unwrap())
            };
            Ok(Response {
                status,
                retry_after: None,
                body: serde_json::to_vec(&body).unwrap(),
            })
        }

        async fn sleep(&self, duration: Duration) {
            sleep(duration).await;
        }

        fn elapsed(&self) -> Duration {
            self.begin.elapsed()
        }

        fn call_limit(&self) -> Option<u32> {
            self.call_limit
        }

        fn attempt_limit(&self) -> Option<usize> {
            self.attempt_limit
        }
    }

    /// What happened to a batch.
    struct Batch {
        results: Vec<Option<Processed>>,
        calls: Vec<String>,
        outcomes: HashMap<u64, serde_json::Value>,
    }

    impl Batch {
        fn count(&self, action: &str) -> usize {
            self.calls.iter().filter(|call| *call == action).count()
        }

        fn has_succeeded(&self, attempt: u64) -> bool {
            let outcome = self.outcomes.get(&attempt);
            outcome.is_some_and(|outcome| outcome.get("succeeded").is_some())
        }

        fn class(&self, attempt: u64) -> &str {
            self.outcomes[&attempt]["failed"]["class"].as_str().unwrap()
        }
    }

    /// Runs attempts with these limits in seconds.
    async fn run<F, R>(fake: &Fake, attempts: &[u64], handler: F) -> Batch
    where
        F: Fn(Attempt) -> R + Send + Sync + 'static,
        R: Future<Output = Result<Success, Failure>> + Send + 'static,
    {
        let client = Client::with_transport(fake.clone(), "token").unwrap();
        let executor = Executor::new(client, "r").handle_fn("k", handler);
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
        let state = std::mem::take(&mut *fake.state.lock().unwrap());
        Batch {
            results: results.into_inner().unwrap(),
            calls: state.calls,
            outcomes: state.outcomes,
        }
    }

    /// A handler that works for `share` percent of the limit of its attempt.
    fn work(share: u64) -> impl Fn(Attempt) -> WorkFuture + Send + Sync + 'static {
        move |attempt| {
            Box::pin(async move {
                let seconds: u64 = attempt.task().parse()?;
                let work = sleep(Duration::from_millis(seconds * 10 * share));
                attempt.until_canceled(work).await?;
                Ok(Success::empty())
            })
        }
    }

    type WorkFuture = std::pin::Pin<Box<dyn Future<Output = Result<Success, Failure>> + Send>>;

    const DONE: Option<Processed> = Some(Processed::Reported { accepted: true });

    #[tokio::test(start_paused = true)]
    async fn a_batch_of_short_attempts_stays_within_the_limit() {
        let batch = run(&Fake::new(), &[60; 16], work(1)).await;
        assert!(batch.calls.len() <= 28, "{} calls", batch.calls.len());
        let results = &batch.results;
        let done = results.iter().filter(|result| **result == DONE).count();
        let left = results.iter().filter(|result| result.is_none()).count();
        assert_eq!(done + left, 16, "{results:?}");
        assert!(done >= 10, "only {done} attempts ran");
        assert_eq!(
            batch.count("complete"),
            done,
            "every attempt that has started was reported"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn long_attempts_run_one_at_a_time() {
        let batch = run(&Fake::new(), &[870, 870], work(95)).await;
        assert_eq!(batch.results, [DONE, None]);
        assert!(batch.calls.len() <= 17, "{} calls", batch.calls.len());
    }

    #[tokio::test(start_paused = true)]
    async fn results_arrive_although_attempts_of_a_kind_have_different_limits() {
        // The first attempts are short, so the SDK expects the same of the long ones.
        for attempts in [
            &[60, 60, 870, 60][..],
            &[60, 60, 60, 870, 60, 60],
            &[60, 60, 60, 600, 600],
        ] {
            let batch = run(&Fake::new(), attempts, work(5)).await;
            let started = batch.count("start");
            assert!(started >= 4, "{attempts:?}: only {started} attempts began");
            assert_eq!(batch.outcomes.len(), started, "{attempts:?}");
            assert!((1..).take(started).all(|no| batch.has_succeeded(no)));
        }
    }

    /// Random numbers that are the same in every run of the tests.
    struct Random(u64);

    impl Random {
        fn below(&mut self, limit: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (self.0 >> 33) % limit
        }
    }

    #[tokio::test(start_paused = true)]
    async fn every_attempt_that_finishes_is_reported() {
        let mut finished_attempts = 0;
        for seed in 0..500 {
            let mut random = Random(seed);
            let count = 1 + random.below(16);
            let attempts: Vec<u64> = (0..count)
                .map(|_| [60, 90, 120, 300, 600, 870][usize::try_from(random.below(6)).unwrap()])
                .collect();
            // Percent of the limit, a few checkpoints, and a short outage in half of the runs. The
            // work and the outage together stay within the limit.
            let plans: Vec<(u64, u64)> = (0..count)
                .map(|_| (1 + random.below(60), random.below(12)))
                .collect();
            let away = random.below(300_000);
            let fake = Fake {
                pages: u32::try_from(random.below(4)).unwrap(),
                away: away..away + random.below(2) * random.below(15_000),
                ..Fake::new()
            };
            let finished = Arc::new(Mutex::new(Vec::new()));
            let seen = finished.clone();
            let context = format!("seed {seed}: {attempts:?}, {plans:?}, away {:?}", fake.away);
            let batch = run(&fake, &attempts, move |attempt| {
                let (share, saves) = plans[attempt.number() as usize - 1];
                let finished = seen.clone();
                async move {
                    attempt.inputs().await?;
                    let seconds: u64 = attempt.task().parse()?;
                    let part = Duration::from_millis(seconds * 10 * share / (saves + 1));
                    for number in 0..=saves {
                        attempt.until_canceled(sleep(part)).await?;
                        // A refused checkpoint does not end the attempt.
                        let save = attempt.save_checkpoint(&number);
                        let _ = attempt.until_canceled(save).await?;
                    }
                    finished.lock().unwrap().push(u64::from(attempt.number()));
                    Ok(Success::empty())
                }
            })
            .await;
            assert!(batch.calls.len() <= 28, "{context}");
            for attempt in finished.lock().unwrap().iter() {
                assert!(batch.has_succeeded(*attempt), "{attempt} of {context}");
                finished_attempts += 1;
            }
            // Whatever ended the others was not the fault of their tasks.
            for (number, outcome) in &batch.outcomes {
                let is_free = batch.has_succeeded(*number) || batch.class(*number) == "interrupted";
                assert!(is_free, "{number} of {context}: {outcome}");
            }
        }
        assert!(finished_attempts > 500, "only {finished_attempts}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_interruption_leaves_calls_for_the_report() {
        // The engine is away in the middle, and then when the attempt ends.
        for away in [200_000..330_000, 820_000..850_000] {
            let fake = Fake {
                away,
                ..Fake::new()
            };
            let batch = run(&fake, &[870], work(95)).await;
            assert_eq!(batch.results, [DONE]);
            assert!(batch.has_succeeded(1));
            assert!(batch.calls.len() <= 28, "{} calls", batch.calls.len());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_engine_that_stays_away_gets_a_limited_number_of_calls() {
        let fake = Fake {
            away: 1_000..2_000_000,
            ..Fake::new()
        };
        let batch = run(&fake, &[100; 4], work(5)).await;
        assert!(batch.calls.len() <= 28, "{} calls", batch.calls.len());
        assert!(batch.results.iter().all(|result| *result != DONE));
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_limit_all_attempts_run_at_once() {
        let begin = Instant::now();
        let fake = Fake {
            call_limit: None,
            ..Fake::new()
        };
        let batch = run(&fake, &[60; 40], work(10)).await;
        assert_eq!(batch.results, [DONE; 40]);
        assert_eq!(batch.calls.len(), 80);
        assert!(begin.elapsed() < Duration::from_secs(7));
    }

    #[tokio::test(start_paused = true)]
    async fn a_transport_can_limit_the_attempts_at_the_same_time() {
        let fake = Fake {
            call_limit: None,
            attempt_limit: Some(4),
            ..Fake::new()
        };
        let running = Arc::new(Mutex::new((0, 0)));
        let count = running.clone();
        let batch = run(&fake, &[60; 20], move |_| {
            let count = count.clone();
            async move {
                {
                    let mut count = count.lock().unwrap();
                    count.0 += 1;
                    count.1 = count.1.max(count.0);
                }
                sleep(Duration::from_secs(12)).await;
                count.lock().unwrap().0 -= 1;
                Ok(Success::empty())
            }
        })
        .await;
        assert_eq!(running.lock().unwrap().1, 4);
        // Three rounds begin within 30 seconds. The rest goes back to the queue.
        assert_eq!(batch.results[..12], [DONE; 12]);
        assert_eq!(batch.results[12..], [None; 8]);
    }

    #[tokio::test(start_paused = true)]
    async fn inputs_are_read_once() {
        let fake = Fake {
            pages: 3,
            ..Fake::new()
        };
        let batch = run(&fake, &[60], async |attempt: Attempt| {
            for number in 0..3 {
                let input: u32 = attempt.input(&format!("input-{number}")).await?;
                assert_eq!(input, number);
            }
            assert_eq!(attempt.inputs().await?.len(), 3);
            Ok(Success::empty())
        })
        .await;
        assert!(batch.has_succeeded(1));
        let calls = ["start", "inputs", "inputs", "inputs", "complete"];
        assert_eq!(batch.calls, calls);
    }

    #[tokio::test(start_paused = true)]
    async fn the_calls_are_enough_for_24_pages_of_inputs() {
        for (pages, is_enough) in [(24, true), (25, false)] {
            let fake = Fake {
                pages,
                ..Fake::new()
            };
            let batch = run(&fake, &[870], async |attempt: Attempt| {
                attempt.inputs().await?;
                Ok(Success::empty())
            })
            .await;
            assert_eq!(batch.has_succeeded(1), is_enough, "{pages} pages");
            assert!(is_enough || batch.class(1) == "interrupted");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn checkpoints_leave_calls_for_heartbeats_and_the_report() {
        let refused = Arc::new(Mutex::new(Vec::new()));
        let seen = refused.clone();
        let batch = run(&Fake::new(), &[870], move |attempt| {
            let refused = seen.clone();
            async move {
                for number in 0..85_u32 {
                    let work = sleep(Duration::from_secs(10));
                    attempt.until_canceled(work).await?;
                    if let Err(failure) = attempt.save_checkpoint(&number).await {
                        refused.lock().unwrap().push(failure);
                    }
                }
                Ok(Success::empty())
            }
        })
        .await;
        assert!(batch.has_succeeded(1), "{:?}", batch.outcomes);
        assert!(batch.calls.len() <= 28, "{} calls", batch.calls.len());
        let refused = refused.lock().unwrap();
        assert!(!refused.is_empty());
        // Passing the error on costs no try.
        assert!(refused.iter().all(|error| error.class() == "interrupted"));
        assert!(refused[0].message().contains("not saved"), "{}", refused[0]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_replaces_a_heartbeat() {
        let fake = Fake {
            call_limit: None,
            ..Fake::new()
        };
        let batch = run(&fake, &[600], async |attempt: Attempt| {
            // The heartbeats are due every 60 seconds.
            for number in 0..10_u32 {
                attempt
                    .until_canceled(sleep(Duration::from_secs(50)))
                    .await?;
                attempt.save_checkpoint(&number).await?;
            }
            Ok(Success::empty())
        })
        .await;
        assert!(batch.has_succeeded(1));
        assert_eq!(batch.count("heartbeat"), 10);
    }

    #[test]
    fn only_a_report_takes_the_calls_of_a_report() {
        let budget = Budget::new(2 * REPORT + 1);
        budget.lock().known.insert("short".into(), REPORT);
        budget.begin(1, "short");
        budget.begin(2, "short");
        let take = |attempt, purpose| budget.lock().take(attempt, purpose, 0);
        assert_eq!(take(1, Purpose::Heartbeat), Ok(()));
        for purpose in [
            Purpose::Start,
            Purpose::Heartbeat,
            Purpose::Inputs,
            Purpose::Save,
        ] {
            assert_eq!(take(1, purpose), Err(Refused::Forever), "{purpose:?}");
        }
        for _ in 0..REPORT {
            assert_eq!(take(1, Purpose::Report), Ok(()));
        }
        // The second attempt may give calls back.
        assert_eq!(take(1, Purpose::Report), Err(Refused::Now));
        assert_eq!(take(2, Purpose::Report), Ok(()));
        budget.finish(2);
        assert_eq!(take(1, Purpose::Report), Ok(()));
        assert_eq!(take(1, Purpose::Report), Ok(()));
        assert_eq!(take(1, Purpose::Report), Err(Refused::Forever));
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
