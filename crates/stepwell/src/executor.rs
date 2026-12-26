//! Working on attempts according to the obligations in `docs/protocol.md`.

use std::collections::HashMap;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::{Either, select};
use stepwell_protocol::{
    AttemptMessage, AttemptRequest, Checkpoint, Complete, Completed, ErrorCode, Failed, Heartbeat,
    Inputs, Lease, Outcome, Started, Succeeded, Waiting,
};

use crate::attempt::{Signal, WAITING};
use crate::client::{Retry, URGENT_DELAY, encode, random, random_part};
use crate::{Attempt, Client, Error, Failure, MaybeSend, MaybeSync, Success, Transport};

/// Time that a handler has to finish after its attempt was canceled. An attempt that reaches a time
/// limit is canceled this much earlier, so that the handler has ended when the slot is free.
const GRACE: Duration = Duration::from_secs(5);
/// Time for which a report is repeated. After an interruption, the engine gives each attempt
/// another lease, so a finished result is still accepted then. A Worker cannot run that long.
const REPORT_FOR: Duration = if cfg!(target_arch = "wasm32") {
    Duration::from_mins(10)
} else {
    Duration::from_hours(1)
};
/// Time for which saving a checkpoint is repeated. The lease ends the attempt if this takes longer.
const SAVE_FOR: Duration = Duration::from_mins(5);
/// Time for which the start of an attempt is repeated. If the engine has started it although no
/// answer arrives, the lease lasts for a minute at least, and the last answer has to leave some of
/// that.
const START_FOR: Duration = Duration::from_secs(45);
/// Time for the first answer to a start. It doubles with every further one.
const START_TIMEOUT: Duration = Duration::from_secs(5);
/// Time for which reading inputs is repeated. The attempt always ends earlier.
const INPUTS_FOR: Duration = Duration::from_hours(24);
/// Time for the answer to a heartbeat, and for the first answer to other requests of a running
/// attempt.
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// Bytes of a result that the engine accepts.
const MAX_RESULT: usize = 64 * 1024;

#[cfg(not(target_arch = "wasm32"))]
type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
#[cfg(target_arch = "wasm32")]
type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Runs the tasks of one kind.
///
/// Dropping the future of a handler has to stop its work. This is the case for everything that
/// is awaited, but not for tasks that were spawned.
///
/// The same task sends the heartbeats of the attempt, so a handler must not block it. Long
/// computations belong on another thread, for example with `tokio::task::spawn_blocking`. Such a
/// computation should look at [`Attempt::is_canceled`] now and then, because it cannot be dropped.
///
/// A panic becomes a `transient` failure. Workers cannot catch it: there, it ends the invocation
/// with all of its attempts.
pub trait Handler: MaybeSend + MaybeSync + 'static {
    /// Runs one attempt.
    fn run(&self, attempt: &Attempt) -> impl Future<Output = Result<Success, Failure>> + MaybeSend;
}

/// [`Handler`] without its type.
trait AnyHandler: MaybeSend + MaybeSync + 'static {
    fn run<'a>(&'a self, attempt: &'a Attempt) -> BoxFuture<'a, Result<Success, Failure>>;
}

impl<H: Handler> AnyHandler for H {
    fn run<'a>(&'a self, attempt: &'a Attempt) -> BoxFuture<'a, Result<Success, Failure>> {
        Box::pin(Handler::run(self, attempt))
    }
}

struct FnHandler<F>(F);

impl<F, R> Handler for FnHandler<F>
where
    F: Fn(Attempt) -> R + MaybeSend + MaybeSync + 'static,
    R: Future<Output = Result<Success, Failure>> + MaybeSend,
{
    fn run(&self, attempt: &Attempt) -> impl Future<Output = Result<Success, Failure>> + MaybeSend {
        (self.0)(attempt.clone())
    }
}

/// What an attempt asks its session, without knowing the type of the transport.
pub(crate) trait Port: MaybeSend + MaybeSync {
    fn inputs(&self, cursor: Option<String>) -> BoxFuture<'_, Result<Inputs, Error>>;
    fn save(&self, checkpoint: Checkpoint) -> BoxFuture<'_, Result<(), Error>>;
    fn time_left(&self) -> Duration;
}

/// The requests of one attempt.
struct Session<T> {
    client: Client<T>,
    message: AttemptMessage,
    executor: String,
    lease: Arc<Mutex<LeaseTimes>>,
}

impl<T> Clone for Session<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            message: self.message.clone(),
            executor: self.executor.clone(),
            lease: self.lease.clone(),
        }
    }
}

impl<T: Transport> Session<T> {
    fn path(&self, action: &str) -> String {
        format!(
            "/v1/graphs/{}/attempts/{action}",
            encode(&self.message.graph)
        )
    }

    fn body(&self) -> AttemptRequest {
        AttemptRequest {
            task: self.message.task.clone(),
            attempt: self.message.attempt,
            token: self.message.token.clone(),
            executor: self.executor.clone(),
        }
    }

    /// Starts the attempt. Also returns when the request was sent that the engine has answered,
    /// because the times in the answer begin there.
    async fn start(&self) -> Result<(Started, Duration), Error> {
        let mut request = self
            .client
            .request("POST", self.path("start"), Some(&self.body()))?;
        request.timeout = START_TIMEOUT;
        let (response, sent) = self.client.send(request, Retry::attempt(START_FOR)).await?;
        Ok((serde_json::from_slice(&response.body)?, sent))
    }

    /// Repeats a request with short pauses until the lease ends. The work often waits for the
    /// answer, and must not lose more time than the engine was away.
    fn soon(&self, time: Duration) -> Retry {
        Retry {
            urgent_until: lock(&self.lease).limit(),
            ..Retry::attempt(time)
        }
    }

    async fn heartbeat(&self, timeout: Duration) -> Result<Lease, Error> {
        let mut request =
            self.client
                .request("POST", self.path("heartbeat"), Some(&self.body()))?;
        request.timeout = timeout;
        let response = self.client.send_once(request, true).await?;
        Ok(serde_json::from_slice(&response.body)?)
    }

    async fn complete(&self, outcome: Outcome) -> Result<Completed, Error> {
        let AttemptRequest {
            task,
            attempt,
            token,
            executor,
        } = self.body();
        let body = Complete {
            task,
            attempt,
            token,
            executor,
            outcome,
        };
        let mut request = self
            .client
            .request("POST", self.path("complete"), Some(&body))?;
        request.timeout = HEARTBEAT_TIMEOUT;
        // No heartbeat extends the lease any more. When it ends, the result can lose to another
        // attempt, or the task fails.
        let (response, _) = self.client.send(request, self.soon(REPORT_FOR)).await?;
        Ok(serde_json::from_slice(&response.body)?)
    }
}

impl<T: Transport> Port for Session<T> {
    fn time_left(&self) -> Duration {
        let end = lock(&self.lease).end;
        end.saturating_sub(self.client.0.transport.elapsed())
    }

    fn save(&self, checkpoint: Checkpoint) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let AttemptRequest {
                task,
                attempt,
                token,
                executor,
            } = self.body();
            let body = Heartbeat {
                task,
                attempt,
                token,
                executor,
                checkpoint: Some(checkpoint),
            };
            let path = self.path("heartbeat");
            let mut request = self.client.request("POST", path, Some(&body))?;
            request.timeout = HEARTBEAT_TIMEOUT;
            let retry = self.soon(SAVE_FOR);
            let (response, sent) = self.client.send(request, retry).await?;
            // The engine has extended the lease, so the next heartbeat can wait.
            if let Ok(answer) = serde_json::from_slice::<Lease>(&response.body) {
                lock(&self.lease).extend(sent, answer);
            }
            Ok(())
        })
    }

    fn inputs(&self, cursor: Option<String>) -> BoxFuture<'_, Result<Inputs, Error>> {
        Box::pin(async move {
            let cursor =
                cursor.map_or_else(String::new, |cursor| format!("&cursor={}", encode(&cursor)));
            let path = format!(
                "{}?task={}&attempt={}&executor={}&limit=500{cursor}",
                self.path("inputs"),
                encode(&self.message.task),
                self.message.attempt,
                encode(&self.executor),
            );
            let mut request = self.client.request::<()>("GET", path, None)?;
            request.timeout = HEARTBEAT_TIMEOUT;
            let token = self.message.token.clone();
            request
                .headers
                .push((stepwell_protocol::RUN_TOKEN_HEADER, token));
            let (response, _) = self.client.send(request, self.soon(INPUTS_FOR)).await?;
            Ok(serde_json::from_slice(&response.body)?)
        })
    }
}

/// What happened to a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Processed {
    /// The outcome was reported.
    Reported {
        /// Whether the engine has accepted it.
        accepted: bool,
    },
    /// Another executor has the attempt, or it is over. Nothing was done.
    Skipped,
    /// No handler is registered for the kind. The engine offers the attempt again.
    Unknown,
    /// The engine could not be reached. The message should be delivered again.
    Unreachable,
}

impl Processed {
    /// Whether a queue can forget the message.
    pub fn is_done(self) -> bool {
        matches!(self, Self::Reported { .. } | Self::Skipped)
    }
}

/// Works on attempts.
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub struct Executor<T = crate::Http>(Arc<Settings<T>>);

/// Works on attempts.
#[cfg(not(all(feature = "http", not(target_arch = "wasm32"))))]
pub struct Executor<T>(Arc<Settings<T>>);

struct Settings<T> {
    client: Client<T>,
    route: String,
    concurrency: usize,
    shutdown: Duration,
    handlers: HashMap<String, Arc<dyn AnyHandler>>,
}

impl<T> Clone for Settings<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            route: self.route.clone(),
            concurrency: self.concurrency,
            shutdown: self.shutdown,
            handlers: self.handlers.clone(),
        }
    }
}

impl<T> Clone for Executor<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// A list with one executor.
impl<T> AsRef<[Self]> for Executor<T> {
    fn as_ref(&self) -> &[Self] {
        std::slice::from_ref(self)
    }
}

impl<T> fmt::Debug for Executor<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut kinds: Vec<&String> = self.0.handlers.keys().collect();
        kinds.sort_unstable();
        f.debug_struct("Executor")
            .field("route", &self.0.route)
            .field("kinds", &kinds)
            .finish()
    }
}

impl<T: Transport> Executor<T> {
    /// An executor for the attempts of a route. The client needs a token with the scope
    /// `executor`.
    pub fn new(client: Client<T>, route: impl Into<String>) -> Self {
        Self(Arc::new(Settings {
            client,
            route: route.into(),
            concurrency: 1,
            shutdown: Duration::from_mins(1),
            handlers: HashMap::new(),
        }))
    }

    fn with(self, change: impl FnOnce(&mut Settings<T>)) -> Self {
        let mut settings = Arc::unwrap_or_clone(self.0);
        change(&mut settings);
        Self(Arc::new(settings))
    }

    #[cfg(any(test, all(feature = "worker", target_arch = "wasm32")))]
    pub(crate) fn client(&self) -> &Client<T> {
        &self.0.client
    }

    /// The same executor with another transport.
    #[cfg(any(test, all(feature = "worker", target_arch = "wasm32")))]
    pub(crate) fn with_transport<U: Transport>(&self, transport: U) -> Executor<U> {
        Executor(Arc::new(Settings {
            client: self.0.client.replace_transport(transport),
            route: self.0.route.clone(),
            concurrency: self.0.concurrency,
            shutdown: self.0.shutdown,
            handlers: self.0.handlers.clone(),
        }))
    }

    #[cfg(feature = "testing")]
    pub(crate) fn route(&self) -> &str {
        &self.0.route
    }

    /// Attempts that run at the same time. One by default.
    #[must_use]
    pub fn concurrency(self, attempts: usize) -> Self {
        self.with(|settings| settings.concurrency = attempts.max(1))
    }

    /// Time for running attempts to finish after the shutdown signal. One minute by default.
    #[must_use]
    pub fn shutdown_time(self, time: Duration) -> Self {
        self.with(|settings| settings.shutdown = time)
    }

    /// Runs tasks of this kind with a handler.
    #[must_use]
    pub fn handle(self, kind: impl Into<String>, handler: impl Handler) -> Self {
        self.with(|settings| {
            settings.handlers.insert(kind.into(), Arc::new(handler));
        })
    }

    /// Runs tasks of this kind with an asynchronous function.
    #[must_use]
    pub fn handle_fn<F, R>(self, kind: impl Into<String>, function: F) -> Self
    where
        F: Fn(Attempt) -> R + MaybeSend + MaybeSync + 'static,
        R: Future<Output = Result<Success, Failure>> + MaybeSend + 'static,
    {
        self.handle(kind, FnHandler(function))
    }

    /// Works on one attempt from its start to the acknowledged report.
    pub async fn process(&self, message: AttemptMessage) -> Processed {
        let (_stop, never) = Signal::new();
        self.process_with(message, &never).await
    }

    /// Like [`Executor::process`], but cancels the attempt when the future resolves. The attempt is
    /// then reported as `interrupted`, which costs no try, and another executor continues.
    ///
    /// A service that receives its messages from a queue calls this to stop without waiting for
    /// all attempts. Dropping the future of [`Executor::process`] instead would leave the engine
    /// without a report, and the attempt would count as a try when its lease ends.
    pub async fn process_until(
        &self,
        message: AttemptMessage,
        stop: impl Future<Output = ()>,
    ) -> Processed {
        let (sender, stopping) = Signal::new();
        let processed = pin!(self.process_with(message, &stopping));
        match select(processed, pin!(stop)).await {
            Either::Left((processed, _)) => processed,
            Either::Right(((), processed)) => {
                let _ = sender.send(());
                processed.await
            }
        }
    }

    /// Works on one attempt. It is canceled when the signal is set.
    async fn process_with(&self, message: AttemptMessage, stop: &Signal) -> Processed {
        let Some(handler) = self.0.handlers.get(&message.kind) else {
            tracing::error!(
                kind = message.kind,
                route = self.0.route,
                "no handler for this kind"
            );
            return Processed::Unknown;
        };
        let transport = &self.0.client.0.transport;
        let session = Session {
            client: self.0.client.clone(),
            message: message.clone(),
            executor: format!("{:016x}{:016x}", random(), random()),
            lease: Arc::default(),
        };
        let (started, sent) = match session.start().await {
            Ok(started) => started,
            Err(error)
                if error.is(&ErrorCode::AlreadyStarted) || error.is(&ErrorCode::AttemptOver) =>
            {
                return Processed::Skipped;
            }
            Err(error) => {
                tracing::error!(%error, "an attempt could not be started");
                return Processed::Unreachable;
            }
        };
        let (cancel, over) = Signal::new();
        *lock(&session.lease) = LeaseTimes::new(sent, started.lease_ms, started.remaining_ms);
        let interval = Duration::from_millis(u64::try_from(started.heartbeat_ms).unwrap_or(20_000));
        let attempt = Attempt::new(message, started, over, Box::new(session.clone()));
        let result = {
            // A handler can panic before it returns its future.
            let work = async { handler.run(&attempt).await };
            let work = pin!(AssertUnwindSafe(work).catch_unwind());
            let watch = pin!(keep_alive(&session, interval, stop));
            match select(work, watch).await {
                Either::Left((result, _)) => result,
                Either::Right((reason, work)) => {
                    tracing::info!(?attempt, reason, "the attempt was canceled");
                    let _ = cancel.send(());
                    let LeaseTimes { lease_end, end, .. } = *lock(&session.lease);
                    let left = end.min(lease_end).saturating_sub(transport.elapsed());
                    let failure = if end <= lease_end && left <= GRACE && !stop.is_set() {
                        Failure::timeout()
                    } else {
                        Failure::stopped(reason)
                    };
                    match select(work, pin!(transport.sleep(left.min(GRACE)))).await {
                        // The handler only knows that it was canceled.
                        Either::Left((Ok(Err(canceled)), _)) if canceled.is_canceled => {
                            Ok(Err(failure))
                        }
                        Either::Left((result, _)) => result,
                        // Dropping the handler cancels its requests.
                        Either::Right(_) => Ok(Err(failure)),
                    }
                }
            }
        };
        let result = result.unwrap_or_else(|panic| {
            let text = panic.downcast_ref::<String>().map(String::as_str);
            let text = text
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("unknown");
            tracing::error!(?attempt, panic = text, "a handler has panicked");
            Err(Failure::transient(format!("the handler panicked: {text}")))
        });
        self.report(&session, &attempt, result).await
    }

    async fn report(
        &self,
        session: &Session<T>,
        attempt: &Attempt,
        result: Result<Success, Failure>,
    ) -> Processed {
        if let Err(failure) = &result
            && !failure.is_canceled
            && failure.class != WAITING
        {
            tracing::warn!(
                ?attempt,
                class = failure.class,
                error = failure.message,
                "failed"
            );
        }
        let outcome = match result {
            // Even the refusal of a large body can get lost, and the work would run again.
            Ok(Success { result, .. }) if result.get().len() > MAX_RESULT => {
                let size = result.get().len();
                let message = format!("the result has {size} bytes; the limit is {MAX_RESULT}");
                tracing::error!(?attempt, size, "the result is too large");
                failed(&Failure::permanent(message))
            }
            Ok(Success { result, digest }) => Outcome::Succeeded(Succeeded { result, digest }),
            Err(failure) => failed(&failure),
        };
        let mut answer = session.complete(outcome).await;
        if let Err(Error::Api(info)) = &answer
            && matches!(info.code, ErrorCode::TooLarge | ErrorCode::InvalidRequest)
        {
            tracing::error!(?attempt, error = %info, "the result was refused");
            answer = session.complete(failed(&Failure::permanent(info))).await;
        }
        match answer {
            Ok(completed) => Processed::Reported {
                accepted: completed.accepted,
            },
            Err(error) => {
                tracing::error!(?attempt, %error, "an outcome could not be reported");
                if error.is_retryable() {
                    Processed::Unreachable
                } else {
                    Processed::Skipped
                }
            }
        }
    }
}

fn failed(failure: &Failure) -> Outcome {
    if failure.class == WAITING {
        let check_after_ms = failure.retry_after_ms.unwrap_or(0);
        return Outcome::Waiting(Waiting { check_after_ms });
    }
    // The engine cuts longer messages, but a request must not become too large.
    let message = failure.message.chars().take(4_096).collect();
    Outcome::Failed(Failed {
        class: failure.class.to_owned(),
        message,
        retry_after_ms: failure.retry_after_ms,
    })
}

/// Until when an executor may work, by its own clock.
#[derive(Clone, Copy, Default)]
struct LeaseTimes {
    /// When the last successful request was sent.
    sent: Duration,
    lease_end: Duration,
    end: Duration,
}

impl LeaseTimes {
    /// `sent` is the moment before the request was sent, so the times are never too late.
    fn new(sent: Duration, lease_ms: i64, remaining_ms: i64) -> Self {
        let after = |ms: i64| sent + Duration::from_millis(u64::try_from(ms).unwrap_or(0));
        Self {
            sent,
            lease_end: after(lease_ms),
            end: after(remaining_ms),
        }
    }

    /// Applies the answer to a heartbeat or a saved checkpoint, which can overtake each other.
    fn extend(&mut self, sent: Duration, answer: Lease) {
        if sent >= self.sent {
            *self = Self::new(sent, answer.lease_ms, answer.remaining_ms);
        }
    }

    /// When the next heartbeat is due. A lease that began long before its answer arrived can be
    /// shorter than the usual interval.
    fn next_beat(&self, interval: Duration) -> Duration {
        let third = self.lease_end.saturating_sub(self.sent) / 3;
        // Nothing extends the lease beyond the end of the attempt.
        let can_extend = self.lease_end < self.end;
        self.sent
            + if can_extend {
                interval.min(third)
            } else {
                interval
            }
    }

    /// When another executor may get the slot.
    fn limit(&self) -> Duration {
        self.lease_end.min(self.end)
    }
}

fn lock(lease: &Mutex<LeaseTimes>) -> MutexGuard<'_, LeaseTimes> {
    lease.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sends heartbeats. Returns the reason when the attempt has to stop.
async fn keep_alive<T: Transport>(
    session: &Session<T>,
    interval: Duration,
    stop: &Signal,
) -> &'static str {
    let (transport, lease) = (&session.client.0.transport, &*session.lease);
    let limit = lock(lease).limit();
    // Short attempts leave less time to their handlers.
    let grace = GRACE.min(limit.saturating_sub(transport.elapsed()) / 10);
    let time_left =
        || (lock(lease).limit().saturating_sub(grace)).saturating_sub(transport.elapsed());
    let beat = async {
        let mut next = Duration::ZERO;
        loop {
            next = next.max(lock(lease).next_beat(interval));
            let pause = next.saturating_sub(transport.elapsed());
            transport.sleep(pause.min(time_left())).await;
            let sent = transport.elapsed();
            let left = time_left();
            if left.is_zero() {
                return "a time limit was reached";
            }
            // A checkpoint that was saved in the meantime has extended the lease as well.
            if sent < next.max(lock(lease).next_beat(interval)) {
                continue;
            }
            // A request that hangs must leave time for another one.
            let timeout = HEARTBEAT_TIMEOUT.min(left / 2);
            let request = pin!(session.heartbeat(timeout));
            match select(request, pin!(transport.sleep(timeout))).await {
                Either::Left((Ok(answer), _)) => {
                    lock(lease).extend(sent, answer);
                    continue;
                }
                Either::Left((Err(error), _)) if error.is(&ErrorCode::AttemptOver) => {
                    return "the engine has ended it";
                }
                Either::Left((Err(error), _)) => {
                    tracing::warn!(%error, "a heartbeat has failed");
                }
                Either::Right(_) => tracing::warn!("a heartbeat was not answered in time"),
            }
            // The work goes on until the lease ends. A longer pause, whoever asks for it, could
            // miss the moment when the engine answers again.
            next = transport.elapsed() + URGENT_DELAY + random_part(URGENT_DELAY);
        }
    };
    match select(pin!(beat), pin!(stop.wait())).await {
        Either::Left((reason, _)) => reason,
        Either::Right(_) => "the executor is stopping",
    }
}

#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
mod run {
    use super::{Duration, Error, Executor, GRACE, Signal, Transport, pin};
    use crate::client::{IdlePause, random_part};
    use tokio::task::JoinSet;

    /// Longest time of one claim.
    const CLAIM: Duration = Duration::from_secs(30);
    /// Longest pause while claims fail. Work may be waiting.
    const LONGEST_PAUSE: Duration = Duration::from_secs(15);

    impl<T: Transport> Executor<T> {
        /// Claims and runs attempts until the process ends.
        ///
        /// # Errors
        ///
        /// Fails like [`Executor::run_until`].
        pub async fn run(self) -> Result<(), Error> {
            self.run_until(std::future::pending()).await
        }

        /// Claims and runs attempts until the future resolves. Then it claims no more, waits for
        /// running attempts up to the shutdown time, and cancels the rest.
        ///
        /// # Errors
        ///
        /// Fails if the engine refuses the first claim, for example because the token is invalid.
        /// After that, the executor repeats everything until it succeeds.
        pub async fn run_until(self, shutdown: impl Future<Output = ()>) -> Result<(), Error> {
            let mut shutdown = pin!(shutdown);
            let mut is_accepted = false;
            let (stop, stopping) = Signal::new();
            let mut running = JoinSet::new();
            let mut delay = Duration::from_millis(500);
            let mut idle = IdlePause::new();
            let transport = &self.0.client.0.transport;
            loop {
                while let Some(result) = running.try_join_next() {
                    log_panic(result);
                }
                let free = self.0.concurrency.saturating_sub(running.len());
                if free == 0 {
                    tokio::select! {
                        Some(result) = running.join_next() => {
                            log_panic(result);
                            continue;
                        }
                        () = &mut shutdown => break,
                    }
                }
                let limit = u32::try_from(free.min(100)).unwrap_or(1);
                let sent = transport.elapsed();
                let claimed = tokio::select! {
                    claimed = self.0.client.claim(&self.0.route, limit, CLAIM) => claimed,
                    () = &mut shutdown => break,
                };
                match claimed {
                    Ok(claimed) => {
                        is_accepted = true;
                        delay = Duration::from_millis(500);
                        if claimed.attempts.is_empty() {
                            let waited = transport.elapsed().saturating_sub(sent);
                            let pause = idle.after(waited, CLAIM);
                            tokio::select! {
                                () = transport.sleep(pause) => {}
                                () = &mut shutdown => break,
                            }
                            continue;
                        }
                        idle = IdlePause::new();
                        for message in claimed.attempts {
                            let (executor, stopping) = (self.clone(), stopping.clone());
                            running.spawn(async move {
                                executor.process_with(message, &stopping).await;
                            });
                        }
                    }
                    Err(error) if !is_accepted && !error.is_retryable() => return Err(error),
                    Err(error) => {
                        tracing::warn!(route = self.0.route, %error, "no attempts were claimed");
                        tokio::select! {
                            // Executors must not come back all at the same time.
                            () = transport.sleep(delay / 2 + random_part(delay / 2)) => {}
                            () = &mut shutdown => break,
                        }
                        delay = (delay * 2).min(LONGEST_PAUSE);
                    }
                }
            }
            let finish = async { while running.join_next().await.is_some() {} };
            if tokio::time::timeout(self.0.shutdown, finish).await.is_err() {
                let _ = stop.send(());
                let finish = async { while running.join_next().await.is_some() {} };
                let _ = tokio::time::timeout(GRACE * 3, finish).await;
            }
            Ok(())
        }
    }

    /// Handlers cannot cause this, because their panics are caught.
    fn log_panic(result: Result<(), tokio::task::JoinError>) {
        if let Err(error) = result {
            tracing::error!(%error, "the handling of an attempt has failed");
        }
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    #[test]
    fn the_limit_of_a_result_is_the_one_of_the_engine() {
        assert_eq!(super::MAX_RESULT, stepwell_core::constants::MAX_PAYLOAD);
    }
}
