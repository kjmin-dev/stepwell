//! How the SDK behaves while the engine cannot be reached, refuses work, or is overloaded.
//!
//! The clock of Tokio is paused, so nothing here takes real time.
#![cfg(feature = "http")]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use stepwell::{
    Client, Executor, Processed, Request, Response, Success, Transport, TransportError,
};
use tokio::time::{Instant, sleep};

const LEASE: Duration = Duration::from_mins(1);
const LATENCY: Duration = Duration::from_millis(1);

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn json(status: u16, body: &str) -> Answer {
    Answer::Response(Response {
        status,
        retry_after: None,
        body: body.into(),
    })
}

/// The answer to the start of an attempt that may run for an hour.
fn started() -> String {
    let example = include_str!("../../../fixtures/protocol/v1/start.response.json");
    let mut answer: serde_json::Value = serde_json::from_str(example).unwrap();
    answer["lease_ms"] = 60_000.into();
    answer["heartbeat_ms"] = 20_000.into();
    answer["remaining_ms"] = 3_600_000.into();
    answer.to_string()
}

enum Answer {
    Response(Response),
    /// The connection is refused.
    Refused,
    /// Nobody answers.
    Silence,
}

type AnswerFn = dyn Fn(Duration, &Request) -> Answer + Send + Sync;

/// An engine that consists of one function, which gets the time and the request.
#[derive(Clone)]
struct Fake {
    started: Instant,
    answer: Arc<AnswerFn>,
}

impl Transport for Fake {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let answer = (self.answer)(self.elapsed(), &request);
        sleep(LATENCY).await;
        match answer {
            Answer::Response(response) => Ok(response),
            Answer::Refused => Err(TransportError::new("connection refused")),
            Answer::Silence => {
                sleep(request.timeout).await;
                Err(TransportError::new("timeout"))
            }
        }
    }

    async fn sleep(&self, duration: Duration) {
        sleep(duration).await;
    }

    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

fn client(
    answer: impl Fn(Duration, &Request) -> Answer + Send + Sync + 'static,
) -> (Client<Fake>, Fake) {
    let fake = Fake {
        started: Instant::now(),
        answer: Arc::new(answer),
    };
    (Client::with_transport(fake.clone(), "token").unwrap(), fake)
}

fn message() -> stepwell::protocol::AttemptMessage {
    let text = r#"{"v":1,"graph":"g","task":"t","kind":"k","attempt":1,"token":"swr_1_1_x"}"#;
    serde_json::from_str(text).unwrap()
}

const EXTENDED: &str = r#"{"lease_ms":60000,"remaining_ms":3600000}"#;
const ACCEPTED: &str = r#"{"accepted":true}"#;
const OVER: &str =
    r#"{"error":{"code":"attempt_over","message":"the attempt has ended","retryable":false}}"#;

/// Runs an attempt of two minutes, during which the engine is away. Returns whether the handler
/// could finish.
async fn survives(from: Duration, to: Duration, away: fn() -> Answer) -> bool {
    let lease_end = Mutex::new(LEASE);
    let (client, _) = client(move |now, request| {
        if (from..to).contains(&now) {
            return away();
        }
        match request.path.rsplit('/').next() {
            Some("start") => json(200, &started()),
            Some("heartbeat") if now < *lease_end.lock().unwrap() => {
                *lease_end.lock().unwrap() = now + LEASE;
                json(200, EXTENDED)
            }
            Some("heartbeat") => json(410, OVER),
            _ => json(200, ACCEPTED),
        }
    });
    let is_finished = Arc::new(AtomicBool::new(false));
    let finished = is_finished.clone();
    let executor = Executor::new(client, "r").handle_fn("k", move |attempt: stepwell::Attempt| {
        let finished = finished.clone();
        async move {
            attempt.until_canceled(sleep(seconds(120))).await?;
            finished.store(true, Ordering::Relaxed);
            Ok(Success::empty())
        }
    });
    executor.process(message()).await;
    is_finished.load(Ordering::Relaxed)
}

#[tokio::test(start_paused = true)]
async fn an_attempt_survives_every_outage_that_ends_before_its_lease() {
    // The heartbeat after 20 seconds succeeds, so the lease ends after 80 seconds. The handler is
    // canceled five seconds earlier.
    for start in 21..=40 {
        for end in [start + 5, 45, 55, 65, 72] {
            let (from, to) = (seconds(start), seconds(end));
            assert!(
                survives(from, to, || Answer::Refused).await,
                "refused connections from {start} to {end} s"
            );
            assert!(
                survives(from, to, || json(503, "maintenance")).await,
                "errors from {start} to {end} s"
            );
        }
        for end in [start + 5, 45, 55, 65] {
            assert!(
                survives(seconds(start), seconds(end), || Answer::Silence).await,
                "no answers from {start} to {end} s"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_does_not_wait_as_long_as_a_proxy_asks() {
    let away = || {
        Answer::Response(Response {
            status: 503,
            retry_after: Some(3_600),
            body: Vec::new(),
        })
    };
    assert!(survives(seconds(25), seconds(70), away).await);
}

#[tokio::test(start_paused = true)]
async fn an_attempt_stops_before_its_lease_ends() {
    assert!(!survives(seconds(25), seconds(300), || Answer::Refused).await);
    assert!(!survives(seconds(25), seconds(300), || Answer::Silence).await);
}

/// Lets an attempt with this result run once. Returns the reports and when they were sent.
async fn reports(
    result: usize,
    complete: impl Fn(Duration, usize) -> Answer + Send + Sync + 'static,
) -> (Processed, Vec<(Duration, String)>) {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let sent = reports.clone();
    let (client, _) = client(move |now, request| {
        if request.path.ends_with("/start") {
            return json(200, &started());
        }
        let body = String::from_utf8(request.body.clone()).unwrap();
        let mut sent = sent.lock().unwrap();
        sent.push((now, body));
        complete(now, sent.last().unwrap().1.len())
    });
    let executor = Executor::new(client, "r").handle_fn("k", move |_| {
        std::future::ready(Success::json(&"x".repeat(result)))
    });
    let processed = executor.process(message()).await;
    let reports = std::mem::take(&mut *reports.lock().unwrap());
    (processed, reports)
}

#[tokio::test(start_paused = true)]
async fn a_result_is_reported_even_if_a_proxy_asks_for_a_long_pause() {
    let (processed, reports) = reports(1, |now, _| match now {
        now if now < seconds(100) => Answer::Response(Response {
            status: 503,
            retry_after: Some(3_600),
            body: Vec::new(),
        }),
        _ => json(200, ACCEPTED),
    })
    .await;
    assert_eq!(processed, Processed::Reported { accepted: true });
    let last = reports.last().unwrap().0;
    assert!(last <= seconds(130), "{last:?}");
}

#[tokio::test(start_paused = true)]
async fn a_start_is_tried_until_its_time_is_over() {
    let starts = Arc::new(Mutex::new(Vec::new()));
    let sent = starts.clone();
    let (client, _) = client(move |now, _| {
        sent.lock().unwrap().push(now);
        Answer::Response(Response {
            status: 503,
            retry_after: Some(3_600),
            body: Vec::new(),
        })
    });
    let executor = Executor::new(client, "r").handle_fn("k", async |_| Ok(Success::empty()));
    assert_eq!(executor.process(message()).await, Processed::Unreachable);
    assert_eq!(*starts.lock().unwrap(), [Duration::ZERO, seconds(20)]);
}

#[tokio::test(start_paused = true)]
async fn a_result_that_is_too_large_is_not_sent() {
    // Two quotation marks belong to the JSON text.
    let limit = 64 * 1024 - 2;
    let (_, sent) = reports(limit, |_, _| json(200, ACCEPTED)).await;
    assert!(sent[0].1.contains("succeeded"));
    let (processed, sent) = reports(limit + 1, |_, _| json(200, ACCEPTED)).await;
    assert_eq!(processed, Processed::Reported { accepted: true });
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].1.contains(r#""class":"permanent""#),
        "{}",
        sent[0].1
    );
    assert!(sent[0].1.contains("65537 bytes; the limit is 65536"));
}

#[tokio::test(start_paused = true)]
async fn a_result_that_a_proxy_refuses_is_a_permanent_failure() {
    let (processed, sent) = reports(20_000, |_, bytes| match bytes {
        10_000.. => json(413, "<html>413 Request Entity Too Large</html>"),
        _ => json(200, ACCEPTED),
    })
    .await;
    assert_eq!(processed, Processed::Reported { accepted: true });
    assert_eq!(sent.len(), 2);
    assert!(
        sent[1].1.contains(r#""class":"permanent""#),
        "{}",
        sent[1].1
    );
}

/// Counts the requests of ten minutes to an engine that never waits.
fn overloaded(body: &'static str) -> (Client<Fake>, Arc<AtomicU32>) {
    let count = Arc::new(AtomicU32::new(0));
    let requests = count.clone();
    let (client, _) = client(move |_, _| {
        requests.fetch_add(1, Ordering::Relaxed);
        json(200, body)
    });
    (client, count)
}

#[tokio::test(start_paused = true)]
async fn claims_that_are_answered_at_once_do_not_spin() {
    let (client, count) = overloaded(r#"{"attempts":[]}"#);
    let executor = Executor::new(client, "r").handle_fn("k", async |_| Ok(Success::empty()));
    executor.run_until(sleep(seconds(600))).await.unwrap();
    let count = count.load(Ordering::Relaxed);
    assert!((120..260).contains(&count), "{count} claims");
}

#[tokio::test(start_paused = true)]
async fn event_reads_that_are_answered_at_once_do_not_spin() {
    let (client, count) = overloaded(r#"{"graph":"g","incarnation":1,"events":[],"last_seq":0}"#);
    let mut reader = client.read_events("g");
    let read = tokio::time::timeout(seconds(600), reader.next()).await;
    assert!(read.is_err());
    let count = count.load(Ordering::Relaxed);
    assert!((120..260).contains(&count), "{count} reads");
}

#[tokio::test(start_paused = true)]
async fn claims_follow_each_other_without_a_pause() {
    let is_enough = Arc::new(tokio::sync::Notify::new());
    let (count, enough) = (AtomicU32::new(0), is_enough.clone());
    let (client, fake) = client(move |_, request| {
        if request.path.ends_with("/claim") {
            if count.fetch_add(1, Ordering::Relaxed) == 100 {
                enough.notify_one();
            }
            let message = serde_json::to_string(&message()).unwrap();
            return json(200, &format!(r#"{{"attempts":[{message}]}}"#));
        }
        let is_start = request.path.ends_with("/start");
        if is_start {
            json(200, &started())
        } else {
            json(200, ACCEPTED)
        }
    });
    let executor = Executor::new(client, "r").handle_fn("k", async |_| Ok(Success::empty()));
    executor.run_until(is_enough.notified()).await.unwrap();
    assert!(fake.elapsed() < seconds(1), "{:?}", fake.elapsed());
}

/// The answer to the start of an attempt with one input.
fn started_with_input() -> String {
    let mut answer: serde_json::Value = serde_json::from_str(&started()).unwrap();
    answer["inputs"] = 1.into();
    answer.to_string()
}

#[tokio::test(start_paused = true)]
async fn a_start_whose_answer_is_lost_is_repeated() {
    let starts = Arc::new(AtomicU32::new(0));
    let count = starts.clone();
    let (client, fake) = client(move |_, request| {
        if !request.path.ends_with("/start") {
            return json(200, ACCEPTED);
        }
        match count.fetch_add(1, Ordering::Relaxed) {
            0 | 1 => Answer::Silence,
            _ => json(200, &started()),
        }
    });
    let executor = Executor::new(client, "r").handle_fn("k", async |_| Ok(Success::empty()));
    let processed = executor.process(message()).await;
    assert_eq!(processed, Processed::Reported { accepted: true });
    assert_eq!(starts.load(Ordering::Relaxed), 3);
    assert!(fake.elapsed() < seconds(15), "{:?}", fake.elapsed());
}

/// Reads inputs while the engine is away from second 1 to `end`. Returns the outcome.
async fn reads_inputs(end: u64) -> String {
    let outcome = Arc::new(Mutex::new(String::new()));
    let reported = outcome.clone();
    let (client, _) = client(move |now, request| {
        if (seconds(1)..seconds(end)).contains(&now) {
            return Answer::Refused;
        }
        match request.path.rsplit('/').next() {
            Some("start") => json(200, &started_with_input()),
            Some("heartbeat") => json(200, EXTENDED),
            Some("complete") => {
                *reported.lock().unwrap() = String::from_utf8(request.body.clone()).unwrap();
                json(200, ACCEPTED)
            }
            _ => json(200, r#"{"inputs":[],"next":null}"#),
        }
    });
    let executor = Executor::new(client, "r").handle_fn("k", async |attempt: stepwell::Attempt| {
        sleep(seconds(2)).await;
        attempt.inputs().await?;
        Ok(Success::empty())
    });
    executor.process(message()).await;
    outcome.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn reading_inputs_survives_an_outage() {
    for end in [10, 35, 50] {
        let outcome = reads_inputs(end).await;
        assert!(outcome.contains("succeeded"), "{end} s: {outcome}");
    }
    // The lease ends first. That is not the fault of the task.
    let outcome = reads_inputs(90).await;
    assert!(outcome.contains(r#""class":"interrupted""#), "{outcome}");
}

#[tokio::test(start_paused = true)]
async fn a_checkpoint_is_sent_again_if_its_predecessor_may_be_stored() {
    let saves = Arc::new(Mutex::new(Vec::new()));
    let sent = saves.clone();
    let (client, _) = client(move |_, request| {
        let body = String::from_utf8(request.body.clone()).unwrap();
        if request.path.ends_with("/start") {
            return json(200, &started());
        }
        if !body.contains("checkpoint") {
            return json(200, ACCEPTED);
        }
        let mut sent = sent.lock().unwrap();
        sent.push(body);
        // The engine has stored the first one, but its answer is lost.
        if sent.len() == 1 {
            json(400, "a broken answer")
        } else {
            json(200, EXTENDED)
        }
    });
    let executor = Executor::new(client, "r").handle_fn("k", async |attempt: stepwell::Attempt| {
        assert!(attempt.save_checkpoint("job-1").await.is_err());
        attempt.save_checkpoint(&()).await?;
        // This time it is certain that the engine has it.
        attempt.save_checkpoint(&()).await?;
        Ok(Success::empty())
    });
    let processed = executor.process(message()).await;
    assert_eq!(processed, Processed::Reported { accepted: true });
    let saves = saves.lock().unwrap();
    assert_eq!(saves.len(), 2);
    let expected = r#""checkpoint":{"number":5,"value":null}"#;
    assert!(saves[1].contains(expected), "{}", saves[1]);
}
