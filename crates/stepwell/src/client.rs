//! Requests of applications and operators.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use stepwell_protocol::{
    Acknowledgment, Amendment, Applied, CanceledGraph, Claim, Claimed, ErrorBody, ErrorCode,
    ErrorInfo, Event, EventList, GraphList, GraphStatus, GraphView, Info, PoolList, PoolView,
    TaskDetail, TaskList, TaskState, Woken,
};

use crate::graph::millis;
use crate::{Error, Graph, Pool, Request, Response, Task, Transport};

/// Characters that are not encoded in a path.
const PATH: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

pub(crate) fn encode(text: &str) -> impl fmt::Display + '_ {
    utf8_percent_encode(text, PATH)
}

/// Time limit of a request, not counting the time that the engine is asked to wait.
const TIMEOUT: Duration = Duration::from_secs(30);
const FIRST_DELAY: Duration = Duration::from_millis(500);
/// Shortest pause while the lease of an attempt runs out. The longest one is twice as long.
pub(crate) const URGENT_DELAY: Duration = Duration::from_secs(1);
/// The engine never asks for a longer pause. A proxy might, for example during maintenance.
const LONGEST_DELAY: Duration = Duration::from_secs(30);
/// Longest pause after an empty answer that came too early. Work may arrive in the meantime.
const LONGEST_IDLE_DELAY: Duration = Duration::from_secs(5);

/// Error code of the SDK itself: the invocation of a Worker cannot send this request any more.
pub(crate) const NO_CALLS_LEFT: &str = "no_calls_left";

/// Up to 64 random bits.
pub(crate) fn random() -> u64 {
    // Only delays and names of executors depend on it. The engine checks the latter.
    getrandom::u64().unwrap_or_default()
}

/// A random time below this one.
pub(crate) fn random_part(time: Duration) -> Duration {
    let millis = u64::try_from(time.as_millis()).unwrap_or(1).max(1);
    Duration::from_millis(random() % millis)
}

/// Pauses between requests that ask the engine to wait. If too many requests wait already, the
/// engine answers at once, and the next request would follow immediately.
#[derive(Debug)]
pub(crate) struct IdlePause(Duration);

impl IdlePause {
    pub fn new() -> Self {
        Self(FIRST_DELAY)
    }

    /// The pause after an empty answer that took `waited` although the engine could wait for
    /// `asked`.
    pub fn after(&mut self, waited: Duration, asked: Duration) -> Duration {
        if waited >= asked / 2 {
            *self = Self::new();
            return Duration::ZERO;
        }
        let half = self.0 / 2;
        self.0 = (self.0 * 2).min(LONGEST_IDLE_DELAY);
        half + random_part(half)
    }
}

/// Sends requests to the engine and repeats them if that can help.
///
/// Cloning a client is cheap. All requests can be repeated safely, because the engine recognizes
/// a request that it has already applied.
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub struct Client<T = crate::Http>(pub(crate) Arc<Inner<T>>);

/// Sends requests to the engine and repeats them if that can help.
///
/// Cloning a client is cheap. All requests can be repeated safely, because the engine recognizes
/// a request that it has already applied.
#[cfg(not(all(feature = "http", not(target_arch = "wasm32"))))]
pub struct Client<T>(pub(crate) Arc<Inner<T>>);

pub(crate) struct Inner<T> {
    pub transport: T,
    authorization: String,
    retry_for: Duration,
}

impl<T> Clone for Client<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> fmt::Debug for Client<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Client")
    }
}

#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
impl Client {
    /// A client for the engine at this address, for example `https://stepwell.internal`.
    ///
    /// # Errors
    ///
    /// Fails if the address or the token is invalid.
    pub fn new(address: &str, token: &str) -> Result<Self, Error> {
        Self::with_transport(crate::Http::new(address)?, token)
    }
}

/// Which tasks [`Client::tasks`] returns.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct TaskFilter {
    /// Only tasks in this state.
    pub state: Option<TaskState>,
    /// Tasks on one page, 100 by default and 500 at most.
    pub limit: Option<u32>,
    /// `next` from the previous page.
    pub cursor: Option<String>,
}

impl TaskFilter {
    /// All tasks.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only tasks in this state.
    #[must_use]
    pub fn state(mut self, state: TaskState) -> Self {
        self.state = Some(state);
        self
    }

    /// Tasks on one page, 100 by default and 500 at most.
    #[must_use]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// The page after another one, whose `next` this is.
    #[must_use]
    pub fn after(mut self, next: impl Into<String>) -> Self {
        self.cursor = Some(next.into());
        self
    }
}

fn query(parameters: &[(&str, Option<String>)]) -> String {
    use std::fmt::Write;

    let mut text = String::new();
    for (name, value) in parameters {
        if let Some(value) = value {
            let separator = if text.is_empty() { '?' } else { '&' };
            let _ = write!(text, "{separator}{name}={}", encode(value));
        }
    }
    text
}

/// How a failed request is repeated.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Retry {
    /// For how long.
    pub time: Duration,
    /// Until this moment, the pauses are short, whatever `Retry-After` says. Otherwise the lease
    /// of an attempt could end although the engine answers again.
    pub urgent_until: Duration,
    /// Whether only the engine itself can refuse the request. A proxy may not find the engine for
    /// a moment, which must not end an attempt.
    pub is_attempt: bool,
}

impl Retry {
    /// Repeats a request that does not belong to an attempt.
    fn slowly(time: Duration) -> Self {
        Self {
            time,
            urgent_until: Duration::ZERO,
            is_attempt: false,
        }
    }

    /// Repeats a request of an attempt.
    pub fn attempt(time: Duration) -> Self {
        Self {
            is_attempt: true,
            ..Self::slowly(time)
        }
    }
}

/// The error that the engine has sent, unless something else has answered.
pub(crate) fn engine_error(response: &Response) -> Option<ErrorInfo> {
    let body = serde_json::from_slice::<ErrorBody>(&response.body);
    body.ok().map(|body| body.error)
}

fn error_of(response: &Response, is_attempt: bool) -> Error {
    if let Some(error) = engine_error(response) {
        return Error::Api(error);
    }
    // A proxy in front of the engine has answered. It can have a lower limit for bodies.
    let code = match response.status {
        413 => ErrorCode::TooLarge,
        status => ErrorCode::Other(format!("http_{status}")),
    };
    let text: String = String::from_utf8_lossy(&response.body)
        .chars()
        .take(200)
        .collect();
    let retryable = match response.status {
        413 => false,
        429 | 500.. => true,
        _ => is_attempt,
    };
    Error::Api(ErrorInfo::new(code, text, retryable))
}

impl<T: Transport> Client<T> {
    /// A client with another transport.
    ///
    /// # Errors
    ///
    /// Fails if the token contains characters that a header cannot contain.
    pub fn with_transport(transport: T, token: &str) -> Result<Self, Error> {
        let token = token.trim();
        if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(Error::Configuration(
                "the API token is empty or invalid".into(),
            ));
        }
        Ok(Self(Arc::new(Inner {
            transport,
            authorization: format!("Bearer {token}"),
            retry_for: Duration::from_mins(1),
        })))
    }

    /// Repeats failed requests for this time. One minute by default.
    #[must_use]
    pub fn retry_for(self, time: Duration) -> Self
    where
        T: Clone,
    {
        Self(Arc::new(Inner {
            transport: self.0.transport.clone(),
            authorization: self.0.authorization.clone(),
            retry_for: time,
        }))
    }

    /// The same client with another transport.
    #[cfg(any(test, all(feature = "worker", target_arch = "wasm32")))]
    pub(crate) fn replace_transport<U: Transport>(&self, transport: U) -> Client<U> {
        Client(Arc::new(Inner {
            transport,
            authorization: self.0.authorization.clone(),
            retry_for: self.0.retry_for,
        }))
    }

    /// Sends a request once.
    pub(crate) async fn send_once(
        &self,
        request: Request,
        is_attempt: bool,
    ) -> Result<Response, Error> {
        let response = self
            .0
            .transport
            .send(request)
            .await
            .map_err(Error::Transport)?;
        if (200..300).contains(&response.status) {
            Ok(response)
        } else {
            Err(error_of(&response, is_attempt))
        }
    }

    /// Sends a request and repeats it if it fails, the last time when the time is over. Returns the
    /// answer and when the request was sent that it belongs to.
    pub(crate) async fn send(
        &self,
        mut request: Request,
        retry: Retry,
    ) -> Result<(Response, Duration), Error> {
        let transport = &self.0.transport;
        let end = transport.elapsed().saturating_add(retry.time);
        let mut delay = FIRST_DELAY;
        let mut timeout = request.timeout;
        let longest = TIMEOUT.max(timeout);
        loop {
            let sent = transport.elapsed();
            // A request that hangs must leave time for another one.
            let urgent = retry.urgent_until.saturating_sub(sent) / 2;
            let is_urgent = urgent >= URGENT_DELAY;
            request.timeout = if is_urgent {
                timeout.min(urgent)
            } else {
                timeout
            };
            let (error, wait) = match transport.send(request.clone()).await {
                Ok(response) if (200..300).contains(&response.status) => {
                    return Ok((response, sent));
                }
                Ok(response) => {
                    let wait = Duration::from_secs(response.retry_after.unwrap_or(0));
                    (error_of(&response, retry.is_attempt), wait)
                }
                Err(error) => (Error::Transport(error), Duration::ZERO),
            };
            let now = transport.elapsed();
            let left = end.saturating_sub(now);
            if !error.is_retryable() || left.is_zero() {
                return Err(error);
            }
            tracing::debug!(%error, ?request, "repeating a request");
            let pause = if now < retry.urgent_until {
                URGENT_DELAY + random_part(URGENT_DELAY)
            } else {
                let pause = wait.min(LONGEST_DELAY).max(random_part(delay));
                delay = (delay * 2).min(LONGEST_DELAY);
                pause
            };
            transport.sleep(pause.min(left)).await;
            // The engine may be slow and not away.
            timeout = (timeout * 2).min(longest);
        }
    }

    pub(crate) fn request<B: Serialize>(
        &self,
        method: &'static str,
        path: String,
        body: Option<&B>,
    ) -> Result<Request, Error> {
        let mut headers = vec![("authorization", self.0.authorization.clone())];
        let body = match body {
            Some(body) => {
                headers.push(("content-type", "application/json".into()));
                serde_json::to_vec(body)?
            }
            None => Vec::new(),
        };
        Ok(Request {
            method,
            path,
            headers,
            body,
            timeout: TIMEOUT,
        })
    }

    async fn call<B: Serialize, R: DeserializeOwned>(
        &self,
        method: &'static str,
        path: String,
        body: Option<&B>,
    ) -> Result<R, Error> {
        let request = self.request(method, path, body)?;
        let (response, _) = self.send(request, Retry::slowly(self.0.retry_for)).await?;
        Ok(serde_json::from_slice(&response.body)?)
    }

    async fn get<R: DeserializeOwned>(&self, path: String) -> Result<R, Error> {
        self.call::<(), R>("GET", path, None).await
    }

    /// Submits a graph. Repeating the same submission is harmless.
    ///
    /// # Errors
    ///
    /// Among others, `graph_exists` if another graph has this ID, and `invalid_graph`.
    pub async fn submit(&self, id: &str, graph: &Graph) -> Result<Applied, Error> {
        self.call("PUT", format!("/v1/graphs/{}", encode(id)), Some(&graph.0))
            .await
    }

    /// Changes a graph. `base_revision` is the revision that the caller last saw.
    pub fn amend(&self, id: &str, base_revision: u32) -> AmendmentRequest<T> {
        AmendmentRequest {
            client: self.clone(),
            graph: id.to_owned(),
            amendment: Amendment {
                base_revision,
                ..Amendment::default()
            },
        }
    }

    /// Cancels all unfinished tasks of a graph.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph does not exist.
    pub async fn cancel(&self, id: &str) -> Result<CanceledGraph, Error> {
        self.call::<(), _>("POST", format!("/v1/graphs/{}/cancel", encode(id)), None)
            .await
    }

    /// Tells a task that the job outside it [waits](crate::Failure::waiting) for has news, so
    /// that an executor looks after it at once. Call this when the external service reports, for
    /// example through a webhook. The token can have the scope `client` or `executor`.
    ///
    /// Returns whether the task waits for a job. The call can be repeated, and it can also come
    /// before the handler has ended.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph or the task does not exist.
    pub async fn wake(&self, id: &str, task: &str) -> Result<bool, Error> {
        let path = format!("/v1/graphs/{}/tasks/{}/wake", encode(id), encode(task));
        let answer: Woken = self.call::<(), _>("POST", path, None).await?;
        Ok(answer.woken)
    }

    /// Deletes a settled or canceled graph. A graph that does not exist is not an error.
    ///
    /// # Errors
    ///
    /// `graph_active` if the graph has to be canceled first.
    pub async fn delete(&self, id: &str) -> Result<(), Error> {
        let request = self.request::<()>("DELETE", format!("/v1/graphs/{}", encode(id)), None)?;
        self.send(request, Retry::slowly(self.0.retry_for))
            .await
            .map(drop)
    }

    /// Reads the state of a graph and the number of tasks in each state.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph does not exist.
    pub async fn graph(&self, id: &str) -> Result<GraphView, Error> {
        self.get(format!("/v1/graphs/{}", encode(id))).await
    }

    /// Waits until a graph is settled or canceled, and returns its state.
    ///
    /// This is meant for tools and tests. Applications should process events instead.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph does not exist.
    pub async fn wait(&self, id: &str) -> Result<GraphView, Error> {
        let mut pause = Duration::from_millis(50);
        loop {
            let view = self.graph(id).await?;
            if view.state != GraphStatus::Active {
                return Ok(view);
            }
            self.0.transport.sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(2));
        }
    }

    /// Lists tasks in submission order.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph does not exist.
    pub async fn tasks(&self, id: &str, filter: &TaskFilter) -> Result<TaskList, Error> {
        let query = query(&[
            ("state", filter.state.map(|state| state.as_str().to_owned())),
            ("limit", filter.limit.map(|limit| limit.to_string())),
            ("cursor", filter.cursor.clone()),
        ]);
        self.get(format!("/v1/graphs/{}/tasks{query}", encode(id)))
            .await
    }

    /// Reads a task with its payload, its dependencies and its attempts.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph or the task does not exist.
    pub async fn task(&self, id: &str, key: &str) -> Result<TaskDetail, Error> {
        self.get(format!("/v1/graphs/{}/tasks/{}", encode(id), encode(key)))
            .await
    }

    /// Reads events with a number higher than `after`. If there are none, waits up to `wait`, at
    /// most 30 seconds.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph does not exist.
    pub async fn events(&self, id: &str, after: i64, wait: Duration) -> Result<EventList, Error> {
        let wait = wait.min(Duration::from_secs(30));
        let path = format!(
            "/v1/graphs/{}/events?after={after}&wait_ms={}",
            encode(id),
            millis(wait)
        );
        let mut request = self.request::<()>("GET", path, None)?;
        request.timeout += wait;
        let (response, _) = self.send(request, Retry::slowly(self.0.retry_for)).await?;
        Ok(serde_json::from_slice(&response.body)?)
    }

    /// Acknowledges all events up to `seq`, which deletes them.
    ///
    /// # Errors
    ///
    /// `incarnation_changed` if the engine was restored from a backup in the meantime.
    pub async fn ack(&self, id: &str, incarnation: i64, seq: i64) -> Result<(), Error> {
        let body = Acknowledgment { incarnation, seq };
        let path = format!("/v1/graphs/{}/events/ack", encode(id));
        let request = self.request("POST", path, Some(&body))?;
        self.send(request, Retry::slowly(self.0.retry_for))
            .await
            .map(drop)
    }

    /// Reads the events of a graph one batch after the other, for applications without a sink.
    pub fn read_events(&self, id: &str) -> EventReader<T> {
        EventReader {
            client: self.clone(),
            graph: id.to_owned(),
            incarnation: 0,
            seq: 0,
        }
    }

    /// Lists graphs. Needs a token with the scope `admin`.
    ///
    /// # Errors
    ///
    /// `forbidden` if the token has another scope.
    pub async fn graphs(&self, cursor: Option<&str>) -> Result<GraphList, Error> {
        self.get(format!(
            "/v1/graphs{}",
            query(&[("cursor", cursor.map(Into::into))])
        ))
        .await
    }

    /// Creates or changes a pool. Needs a token with the scope `admin`.
    ///
    /// # Errors
    ///
    /// `invalid_request` if a setting is out of range.
    pub async fn configure_pool(&self, name: &str, pool: &Pool) -> Result<PoolView, Error> {
        self.call("PUT", format!("/v1/pools/{}", encode(name)), Some(&pool.0))
            .await
    }

    /// Reads a pool. Needs a token with the scope `admin`.
    ///
    /// # Errors
    ///
    /// `not_found` if the pool does not exist.
    pub async fn pool(&self, name: &str) -> Result<PoolView, Error> {
        self.get(format!("/v1/pools/{}", encode(name))).await
    }

    /// Lists the names of all pools. Needs a token with the scope `admin`.
    ///
    /// # Errors
    ///
    /// `forbidden` if the token has another scope.
    pub async fn pools(&self, cursor: Option<&str>) -> Result<PoolList, Error> {
        self.get(format!(
            "/v1/pools{}",
            query(&[("cursor", cursor.map(Into::into))])
        ))
        .await
    }

    /// Stops granting slots. Needs a token with the scope `admin`.
    ///
    /// # Errors
    ///
    /// `not_found` if the pool does not exist.
    pub async fn stop_pool(&self, name: &str) -> Result<PoolView, Error> {
        self.call::<(), _>("POST", format!("/v1/pools/{}/stop", encode(name)), None)
            .await
    }

    /// Grants slots again after a stop or an `operator` error. Needs a token with the scope
    /// `admin`.
    ///
    /// # Errors
    ///
    /// `not_found` if the pool does not exist.
    pub async fn resume_pool(&self, name: &str) -> Result<PoolView, Error> {
        self.call::<(), _>("POST", format!("/v1/pools/{}/resume", encode(name)), None)
            .await
    }

    /// Describes the engine.
    ///
    /// # Errors
    ///
    /// Fails if the engine cannot be reached or the token is invalid.
    pub async fn info(&self) -> Result<Info, Error> {
        self.get("/v1/info".into()).await
    }

    /// Claims attempts from the standalone server. [`Executor`](crate::Executor) does this and
    /// everything that follows.
    ///
    /// # Errors
    ///
    /// Fails if the engine cannot be reached or the token has another scope. The request is not
    /// repeated.
    pub async fn claim(&self, route: &str, limit: u32, wait: Duration) -> Result<Claimed, Error> {
        let body = Claim {
            limit: Some(limit),
            wait_ms: Some(millis(wait)),
        };
        let path = format!("/v1/routes/{}/claim", encode(route));
        let mut request = self.request("POST", path, Some(&body))?;
        request.timeout += wait;
        Ok(serde_json::from_slice(
            &self.send_once(request, false).await?.body,
        )?)
    }
}

/// A change of a graph that has not been sent yet.
#[derive(Debug)]
#[must_use = "nothing happens until the amendment is sent"]
pub struct AmendmentRequest<T> {
    client: Client<T>,
    graph: String,
    amendment: Amendment,
}

impl<T: Transport> AmendmentRequest<T> {
    /// Adds a task, or replaces the complete definition of an existing one.
    pub fn put(mut self, task: Task) -> Self {
        self.amendment.put.push(task.0);
        self
    }

    /// Adds or replaces several tasks.
    pub fn put_all(mut self, tasks: impl IntoIterator<Item = Task>) -> Self {
        self.amendment
            .put
            .extend(tasks.into_iter().map(|task| task.0));
        self
    }

    /// Deletes a task.
    pub fn remove(mut self, key: impl Into<String>) -> Self {
        self.amendment.remove.push(key.into());
        self
    }

    /// Runs a task again although its definition did not change.
    pub fn rerun(mut self, key: impl Into<String>) -> Self {
        self.amendment.rerun.push(key.into());
        self
    }

    /// Sends the amendment. Repeating the same one is harmless.
    ///
    /// # Errors
    ///
    /// Among others, `revision_conflict` if the graph was amended in the meantime, and
    /// `invalid_graph`.
    pub async fn send(self) -> Result<Applied, Error> {
        let path = format!("/v1/graphs/{}", encode(&self.graph));
        self.client.call("PATCH", path, Some(&self.amendment)).await
    }
}

/// Reads the events of a graph. See [`Client::read_events`].
#[derive(Debug)]
pub struct EventReader<T> {
    client: Client<T>,
    graph: String,
    incarnation: i64,
    seq: i64,
}

impl<T: Transport> EventReader<T> {
    /// Incarnation of the graph that the last events belong to, or 0 before the first ones.
    /// Numbers of events are only unique together with it.
    pub fn incarnation(&self) -> i64 {
        self.incarnation
    }

    /// Waits for the next events. Call [`EventReader::ack`] after they were processed.
    ///
    /// # Errors
    ///
    /// `not_found` if the graph does not exist.
    pub async fn next(&mut self) -> Result<Vec<Event>, Error> {
        let wait = Duration::from_secs(30);
        let mut idle = IdlePause::new();
        loop {
            let sent = self.client.0.transport.elapsed();
            let mut list = self.client.events(&self.graph, self.seq, wait).await?;
            if self.incarnation != list.incarnation {
                // After a restore from a backup, the numbers start again.
                let is_first = self.incarnation == 0;
                self.incarnation = list.incarnation;
                if !is_first {
                    self.seq = 0;
                    list = self.client.events(&self.graph, 0, wait).await?;
                }
            }
            if let Some(last) = list.events.last() {
                self.seq = last.seq;
                return Ok(list.events);
            }
            let transport = &self.client.0.transport;
            let waited = transport.elapsed().saturating_sub(sent);
            let pause = idle.after(waited, wait);
            if !pause.is_zero() {
                transport.sleep(pause).await;
            }
        }
    }

    /// Acknowledges all events that [`EventReader::next`] has returned.
    ///
    /// # Errors
    ///
    /// `incarnation_changed` if the engine was restored from a backup in the meantime.
    pub async fn ack(&self) -> Result<(), Error> {
        self.client
            .ack(&self.graph, self.incarnation, self.seq)
            .await
    }
}
