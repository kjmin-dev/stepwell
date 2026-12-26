//! What a handler sees of its attempt, and what it returns.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures_channel::oneshot;
use futures_util::FutureExt;
use futures_util::future::{Either, Shared, select};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use stepwell_protocol::{AttemptMessage, Checkpoint, ErrorCode, Input, Json, Started, TaskState};

use crate::client::NO_CALLS_LEFT;
use crate::executor::Port;
use crate::graph::millis;
use crate::{Error, MaybeSend};

/// Resolves when an attempt is over.
#[derive(Clone)]
pub(crate) struct Signal(Shared<oneshot::Receiver<()>>);

impl Signal {
    pub fn new() -> (oneshot::Sender<()>, Self) {
        let (sender, receiver) = oneshot::channel();
        (sender, Self(receiver.shared()))
    }

    pub async fn wait(&self) {
        // The sender is dropped only after the attempt has ended.
        let _ = self.0.clone().await;
    }

    pub fn is_set(&self) -> bool {
        // `peek` would only answer if something else waits for the signal.
        self.0.clone().now_or_never().is_some()
    }
}

/// One attempt to run a task. Cloning it is cheap.
#[derive(Clone)]
pub struct Attempt(Arc<Inner>);

struct Inner {
    message: AttemptMessage,
    started: Started,
    over: Signal,
    port: Box<dyn Port>,
    /// The number of the last checkpoint, and its value if it is certain that the engine has it.
    saved: futures_util::lock::Mutex<(u32, Option<Json>)>,
    inputs: futures_util::lock::Mutex<Pages>,
}

/// The inputs that were read so far.
#[derive(Default)]
struct Pages {
    inputs: Vec<Input>,
    next: Option<String>,
    is_complete: bool,
}

impl fmt::Debug for Attempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "attempt {} of {}/{}",
            self.number(),
            self.graph(),
            self.task()
        )
    }
}

impl Attempt {
    pub(crate) fn new(
        message: AttemptMessage,
        started: Started,
        over: Signal,
        port: Box<dyn Port>,
    ) -> Self {
        let saved = started.checkpoint.clone();
        let saved = saved.map_or((0, None), |last| (last.number, Some(last.value)));
        #[allow(
            clippy::arc_with_non_send_sync,
            reason = "on WebAssembly, nothing is sent"
        )]
        Self(Arc::new(Inner {
            saved: saved.into(),
            inputs: Pages {
                is_complete: started.inputs == 0,
                ..Pages::default()
            }
            .into(),
            message,
            started,
            over,
            port,
        }))
    }

    /// ID of the graph.
    pub fn graph(&self) -> &str {
        &self.0.message.graph
    }

    /// Key of the task.
    pub fn task(&self) -> &str {
        &self.0.message.task
    }

    /// Kind of the task.
    pub fn kind(&self) -> &str {
        &self.0.message.kind
    }

    /// Number of the attempt, unique in the graph. Use it in the names of files and other
    /// outputs, because two attempts of a task can overlap in storage.
    pub fn number(&self) -> u32 {
        self.0.message.attempt
    }

    /// Generation of the task.
    pub fn generation(&self) -> u32 {
        self.0.started.generation
    }

    /// Tries that were used up before this attempt.
    pub fn tries(&self) -> u32 {
        self.0.started.tries
    }

    /// Tries before the task fails.
    pub fn max_tries(&self) -> u32 {
        self.0.started.max_tries
    }

    /// Started attempts of the task in this generation, including this one.
    pub fn attempts(&self) -> u32 {
        self.0.started.attempts
    }

    /// Started attempts before the task fails, whatever the reason.
    pub fn max_attempts(&self) -> u32 {
        self.0.started.max_attempts
    }

    /// Time until the attempt has to end, whatever it does. The pool sets this limit, and
    /// heartbeats do not extend it. The attempt is canceled a few seconds earlier.
    pub fn time_left(&self) -> Duration {
        self.0.port.time_left()
    }

    /// Whether a failure that counts as a try is final.
    pub fn is_last_try(&self) -> bool {
        self.tries() + 1 >= self.max_tries() || self.attempts() >= self.max_attempts()
    }

    /// A key for external services that recognize repeated requests. All attempts of a generation
    /// have the same key, so a retry does not pay twice for a request whose answer was lost. If an
    /// amendment makes the task run again, the key changes.
    ///
    /// A handler that sends several requests has to add something to the key that tells them
    /// apart. Some services also repeat an answer that was an error. In this case, add
    /// [`Attempt::number`] after such an error.
    pub fn idempotency_key(&self) -> String {
        // The token names the incarnation, which tells apart graphs that used the same ID.
        let incarnation = self.0.message.token.split('_').nth(2).unwrap_or_default();
        let (graph, task, generation) = (self.graph(), self.task(), self.generation());
        let text = format!("{graph}|{incarnation}|{task}|{generation}");
        format!("{:x}", Hex(&Sha256::digest(text.as_bytes())[..16]))
    }

    /// The payload of the task.
    ///
    /// # Errors
    ///
    /// A payload of another type is a `permanent` failure, because it would never fit.
    pub fn payload<T: DeserializeOwned>(&self) -> Result<T, Failure> {
        let payload = &self.0.started.payload;
        payload.parse().map_err(|error| {
            Failure::permanent(format!(
                "the payload does not have the expected form: {error}"
            ))
        })
    }

    /// What an earlier attempt of this generation has saved with [`Attempt::save_checkpoint`].
    ///
    /// # Errors
    ///
    /// A checkpoint of another type is a `permanent` failure.
    pub fn checkpoint<T: DeserializeOwned>(&self) -> Result<Option<T>, Failure> {
        let Some(checkpoint) = &self.0.started.checkpoint else {
            return Ok(None);
        };
        checkpoint.value.parse().map_err(|error| {
            Failure::permanent(format!(
                "the checkpoint does not have the expected form: {error}"
            ))
        })
    }

    /// Saves up to 16 KiB of JSON for the next attempt, in case this one does not finish. It
    /// replaces the previous checkpoint. When this returns, the engine has stored it.
    ///
    /// A typical use is the number of a job at an external service: the next attempt waits for
    /// the same job instead of paying for another one.
    ///
    /// Saving also extends the lease, so it replaces a heartbeat.
    ///
    /// # Errors
    ///
    /// Fails if the attempt is over or the engine cannot be reached. A value that is too large is
    /// a `permanent` failure.
    ///
    /// A queue consumer on Cloudflare can send only a few requests. If the rest is needed for
    /// heartbeats and the report, saving is refused with an `interrupted` failure. The attempt
    /// itself goes on, so a handler can ignore the error and save again some minutes later. If it
    /// returns the error instead, another executor continues at once, which costs no try.
    pub async fn save_checkpoint<T: Serialize + ?Sized>(&self, value: &T) -> Result<(), Failure> {
        let value = Json::new(value).map_err(Failure::permanent)?;
        // One after the other, so that the last value also has the highest number.
        let mut saved = self.0.saved.lock().await;
        if saved.1.as_ref() == Some(&value) {
            return Ok(());
        }
        let checkpoint = Checkpoint {
            number: saved.0 + 1,
            value: value.clone(),
        };
        // If the outcome is unknown, the number must not be used for another value.
        saved.0 += 1;
        saved.1 = None;
        match self.0.port.save(checkpoint).await {
            Ok(()) => {
                saved.1 = Some(value);
                Ok(())
            }
            Err(Error::Api(info)) if info.code == ErrorCode::TooLarge => {
                Err(Failure::permanent(info))
            }
            Err(error) => Err(Failure::of_engine(error)),
        }
    }

    /// The outcomes of all dependencies in the order of their keys. They are read once and then
    /// kept in memory.
    ///
    /// If the engine cannot be reached, this waits for it as long as the attempt may run.
    ///
    /// # Errors
    ///
    /// Fails if the attempt is over. A queue consumer on Cloudflare can send only a few requests
    /// and fails with an `interrupted` failure if there are more pages than that.
    pub async fn inputs(&self) -> Result<Vec<Input>, Failure> {
        self.with_inputs(<[Input]>::to_vec).await
    }

    async fn with_inputs<R>(&self, read: impl FnOnce(&[Input]) -> R) -> Result<R, Failure> {
        let mut pages = self.0.inputs.lock().await;
        while !pages.is_complete {
            let page = self.0.port.inputs(pages.next.clone());
            let page = self.until_canceled(page).await?;
            let page = page.map_err(Failure::of_engine)?;
            pages.inputs.extend(page.inputs);
            pages.is_complete = page.next.is_none();
            pages.next = page.next;
        }
        Ok(read(&pages.inputs))
    }

    /// The result of a dependency that has succeeded.
    ///
    /// # Errors
    ///
    /// Fails like [`Attempt::inputs`]. A dependency that is missing, did not succeed, or has a
    /// result of another type is a `permanent` failure.
    pub async fn input<T: DeserializeOwned>(&self, key: &str) -> Result<T, Failure> {
        let find = |inputs: &[Input]| {
            let mut inputs = inputs.iter();
            inputs
                .find(|input| input.key == key && input.state == TaskState::Succeeded)
                .cloned()
        };
        let input = self.with_inputs(find).await?;
        let input = input
            .ok_or_else(|| Failure::permanent(format!("the dependency {key} has no result")))?;
        let result = input.result.unwrap_or_default();
        result.parse().map_err(|error| {
            Failure::permanent(format!(
                "the result of {key} does not have the expected form: {error}"
            ))
        })
    }

    /// Runs a future until it finishes or the attempt is over. In the second case, the future is
    /// dropped, which cancels its requests.
    ///
    /// # Errors
    ///
    /// Fails if the attempt is over.
    pub async fn until_canceled<F: Future + MaybeSend>(
        &self,
        future: F,
    ) -> Result<F::Output, Failure> {
        let (future, over) = (std::pin::pin!(future), std::pin::pin!(self.0.over.wait()));
        match select(future, over).await {
            Either::Left((output, _)) => Ok(output),
            Either::Right(_) => Err(Failure::canceled()),
        }
    }

    /// Resolves when the attempt is over, for handlers that have to clean up. They have up to five
    /// seconds to finish.
    pub async fn canceled(&self) {
        self.0.over.wait().await;
    }

    /// Whether the attempt is over.
    pub fn is_canceled(&self) -> bool {
        self.0.over.is_set()
    }
}

struct Hex<'a>(&'a [u8]);

impl fmt::LowerHex for Hex<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// The result of a task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Success {
    pub(crate) result: Json,
    pub(crate) digest: Option<String>,
}

impl Success {
    /// A result of up to 64 KiB of JSON. Larger data belongs in the application's own storage,
    /// and the result refers to it.
    ///
    /// # Errors
    ///
    /// Fails if the value cannot be represented in JSON.
    pub fn json<T: Serialize + ?Sized>(result: &T) -> Result<Self, Failure> {
        Ok(Self {
            result: Json::new(result).map_err(Failure::permanent)?,
            digest: None,
        })
    }

    /// A result without data.
    pub fn empty() -> Self {
        Self {
            result: Json::null(),
            digest: None,
        }
    }

    /// The content that the task has produced. If a later run produces the same content, the
    /// tasks that depend on this one keep their results, even if the JSON result differs.
    #[must_use]
    pub fn digest_of(mut self, content: &[u8]) -> Self {
        self.digest = Some(format!("sha256:{:x}", Hex(&Sha256::digest(content))));
        self
    }

    /// The digest of the content, as `sha256:` and 64 hexadecimal digits.
    #[must_use]
    pub fn digest(mut self, digest: impl Into<String>) -> Self {
        self.digest = Some(digest.into().to_ascii_lowercase());
        self
    }
}

/// The class of [`Failure::waiting`], which the engine does not know as an error.
pub(crate) const WAITING: &str = "waiting";

/// Why an attempt failed, or that it [waits](Failure::waiting) for a job outside.
///
/// The operator `?` turns every error into a `transient` failure. The classes `throttled`,
/// `unavailable` and `operator` slow down or stop the whole pool, so they have to be chosen
/// explicitly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub(crate) class: &'static str,
    pub(crate) message: String,
    pub(crate) retry_after_ms: Option<i64>,
    pub(crate) is_canceled: bool,
}

impl Failure {
    fn new(class: &'static str, message: impl fmt::Display) -> Self {
        Self {
            class,
            message: message.to_string(),
            retry_after_ms: None,
            is_canceled: false,
        }
    }

    /// A request that timed out, a broken connection, or another error that may go away. Counts as
    /// a try.
    pub fn transient(message: impl fmt::Display) -> Self {
        Self::new("transient", message)
    }

    /// The external service asked to slow down. The pool lowers its limit.
    pub fn throttled(message: impl fmt::Display) -> Self {
        Self::new("throttled", message)
    }

    /// The external service is down. After ten such failures, the pool pauses.
    pub fn unavailable(message: impl fmt::Display) -> Self {
        Self::new("unavailable", message)
    }

    /// The input is invalid. The task fails without another try.
    pub fn permanent(message: impl fmt::Display) -> Self {
        Self::new("permanent", message)
    }

    /// A person has to act, for example because credentials have expired. The pool stops until an
    /// operator resumes it.
    pub fn operator(message: impl fmt::Display) -> Self {
        Self::new("operator", message)
    }

    /// This executor has to stop, and another one can go on at once. Does not count as a try. The
    /// SDK reports this itself when it cancels an attempt because of a shutdown.
    pub fn interrupted(message: impl fmt::Display) -> Self {
        Self::new("interrupted", message)
    }

    /// The handler has begun a job at an external service and does not want to wait for its end.
    ///
    /// This is not a failure and does not count as a try. The engine keeps the slot in the pool,
    /// because the job still uses the service, and runs the handler again after this time, or as
    /// soon as [`Client::wake`](crate::Client::wake) is called for the task. Save the number of
    /// the job as a [checkpoint](Attempt::save_checkpoint) before, so that the handler recognizes
    /// it. The time limit of the pool applies to the whole job.
    ///
    /// ```no_run
    /// # use stepwell::{Attempt, Failure, Success};
    /// # use std::time::Duration;
    /// # async fn begin(_: u32) -> std::io::Result<String> { unimplemented!() }
    /// # async fn result_of(_: &str) -> std::io::Result<Option<String>> { unimplemented!() }
    /// async fn render(attempt: Attempt) -> Result<Success, Failure> {
    ///     let Some(job) = attempt.checkpoint::<String>()? else {
    ///         let job = begin(attempt.payload()?).await?;
    ///         attempt.save_checkpoint(&job).await?;
    ///         return Err(Failure::waiting(Duration::from_mins(1)));
    ///     };
    ///     match result_of(&job).await? {
    ///         Some(file) => Success::json(&file),
    ///         None => Err(Failure::waiting(Duration::from_mins(1))),
    ///     }
    /// }
    /// ```
    pub fn waiting(check_after: Duration) -> Self {
        Self::new(WAITING, "the job outside has not finished").retry_after(check_after)
    }

    /// The attempt has used all of its time. Counts as a try.
    pub(crate) fn timeout() -> Self {
        Self::new("timeout", "the attempt has reached its time limit")
    }

    /// The usual class for the HTTP status of an external service: 429 is `throttled`, 401 and
    /// 402 are `operator`, 502, 503 and 504 are `unavailable`, 408 and the other 5xx are
    /// `transient`, and the rest is `permanent`. If the service has sent `Retry-After`, pass it to
    /// [`Failure::retry_after`].
    pub fn from_status(status: u16, message: impl fmt::Display) -> Self {
        let class = match status {
            429 => "throttled",
            401 | 402 => "operator",
            502..=504 => "unavailable",
            408 | 500..=599 => "transient",
            _ => "permanent",
        };
        Self::new(class, format!("HTTP {status}: {message}"))
    }

    /// The task does not run again before this time has passed.
    #[must_use]
    pub fn retry_after(mut self, time: Duration) -> Self {
        self.retry_after_ms = Some(millis(time));
        self
    }

    /// The error class.
    pub fn class(&self) -> &'static str {
        self.class
    }

    /// The text for people.
    pub fn message(&self) -> &str {
        &self.message
    }

    pub(crate) fn canceled() -> Self {
        Self::stopped("the attempt was canceled")
    }

    /// The SDK has canceled the attempt, which the engine does not count as a try.
    pub(crate) fn stopped(message: &str) -> Self {
        Self {
            is_canceled: true,
            ..Self::interrupted(message)
        }
    }

    /// A request to the engine has failed. That is not the fault of the task, so it costs no try
    /// if the same request can succeed later or in another invocation.
    fn of_engine(error: Error) -> Self {
        let has_no_calls = error
            .code()
            .is_some_and(|code| code.as_str() == NO_CALLS_LEFT);
        if error.is(&ErrorCode::AttemptOver) {
            Self::canceled()
        } else if has_no_calls || error.is_retryable() {
            Self::interrupted(error)
        } else {
            Self::transient(error)
        }
    }
}

/// [`Failure`] is not an error itself, because `?` could not convert every error otherwise.
impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.class, self.message)
    }
}

impl<E: std::error::Error> From<E> for Failure {
    fn from(error: E) -> Self {
        use std::fmt::Write;

        let mut message = error.to_string();
        let mut source = error.source();
        while let Some(cause) = source {
            let _ = write!(message, ": {cause}");
            source = cause.source();
        }
        Self::transient(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_have_the_documented_classes() {
        for (status, class) in [
            (429, "throttled"),
            (401, "operator"),
            (402, "operator"),
            (403, "permanent"),
            (408, "transient"),
            (500, "transient"),
            (501, "transient"),
            (502, "unavailable"),
            (503, "unavailable"),
            (504, "unavailable"),
            (404, "permanent"),
        ] {
            assert_eq!(Failure::from_status(status, "x").class(), class, "{status}");
        }
    }

    #[test]
    fn every_error_becomes_a_transient_failure() {
        fn fails() -> Result<(), Failure> {
            "x".parse::<u32>()?;
            Ok(())
        }
        assert_eq!(fails().unwrap_err().class(), "transient");
        let later = Failure::throttled("429").retry_after(Duration::from_secs(2));
        assert_eq!(later.retry_after_ms, Some(2_000));
    }

    #[test]
    fn a_digest_describes_the_content() {
        let success = Success::json(&1).unwrap().digest_of(b"abc");
        let expected = "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(success.digest.as_deref(), Some(expected));
    }
}
