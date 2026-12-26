//! Applications and executors on Cloudflare Workers.

use std::cell::Cell;
use std::time::Duration;

use futures_util::future::{Either, select};
use stepwell_protocol::webhook::{ID_HEADER, SIGNATURE_HEADER, TIMESTAMP_HEADER};
use stepwell_protocol::{AttemptMessage, EventBatch};
use worker::js_sys::Uint8Array;
use worker::{
    Date, Delay, Fetch, Fetcher, Headers, MessageBatch, MessageExt, Method,
    QueueRetryOptionsBuilder, RequestInit,
};

use crate::{Executor, Request, Response, Secret, SinkRequest, Transport, TransportError};

/// Calls through a service binding that the SDK uses in one invocation. Cloudflare allows 32
/// invocations of Workers in one request. The rest is for the consumer itself and for calls of
/// the handlers.
const SERVICE_CALLS: u32 = 28;
/// Attempts of a batch that run at the same time if the engine is reached through the internet.
/// Only six connections of an invocation can wait for an answer, and every further one waits in a
/// queue, whether a handler or the SDK has opened it. If each handler waits for one, two are
/// left for heartbeats and reports. Service bindings do not count.
const ADDRESS_ATTEMPTS: usize = 4;

/// How to reach the engine.
#[derive(Clone, Debug)]
enum Target {
    Service(Fetcher),
    Address(String),
}

/// Sends requests to the engine from a Worker.
#[derive(Clone, Debug)]
pub struct Binding(Target);

impl Binding {
    /// Uses a service binding, so that requests do not leave Cloudflare.
    pub fn service(service: Fetcher) -> Self {
        Self(Target::Service(service))
    }

    /// Uses an address on the internet, for example `https://stepwell.example`.
    ///
    /// Prefer a service binding if the engine runs in the same account. Requests to an address
    /// share the six connections of an invocation with the handlers, so a batch runs only four
    /// attempts at the same time, and a handler should not wait for more than one connection.
    pub fn address(address: &str) -> Self {
        Self(Target::Address(address.trim_end_matches('/').to_owned()))
    }
}

async fn send(target: &Target, request: Request) -> worker::Result<Response> {
    let headers = Headers::new();
    for (name, value) in &request.headers {
        headers.set(name, value)?;
    }
    let mut init = RequestInit::new();
    init.with_method(Method::from(request.method.to_owned()))
        .with_headers(headers);
    if !request.body.is_empty() {
        init.with_body(Some(Uint8Array::from(request.body.as_slice()).into()));
    }
    let mut response = match target {
        Target::Service(service) => {
            service
                .fetch(format!("https://stepwell{}", request.path), Some(init))
                .await?
        }
        Target::Address(address) => {
            let url = format!("{address}{}", request.path);
            Fetch::Request(worker::Request::new_with_init(&url, &init)?)
                .send()
                .await?
        }
    };
    let retry_after = response
        .headers()
        .get("retry-after")?
        .and_then(|text| text.parse().ok());
    Ok(Response {
        status: response.status_code(),
        retry_after,
        body: response.bytes().await?,
    })
}

impl Transport for Binding {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let timeout = Delay::from(request.timeout);
        let sending = std::pin::pin!(send(&self.0, request));
        match select(sending, timeout).await {
            Either::Left((result, _)) => {
                result.map_err(|error| TransportError::new(error.to_string()))
            }
            Either::Right(_) => Err(TransportError::new("the engine did not answer in time")),
        }
    }

    async fn sleep(&self, duration: Duration) {
        Delay::from(duration).await;
    }

    fn elapsed(&self) -> Duration {
        Duration::from_millis(Date::now().as_millis())
    }

    fn call_limit(&self) -> Option<u32> {
        matches!(self.0, Target::Service(_)).then_some(SERVICE_CALLS)
    }

    fn attempt_limit(&self) -> Option<usize> {
        matches!(self.0, Target::Address(_)).then_some(ADDRESS_ATTEMPTS)
    }
}

/// Reads the events that the engine sends to a Worker.
///
/// Without keys, the signature is not checked. That is safe only if nobody else can reach the
/// path, because the sink uses a service binding and the Worker refuses requests from outside.
///
/// # Errors
///
/// Fails if the body cannot be read, or if the request does not come from the engine. Answer
/// with the status 400 in this case.
pub async fn read_events(
    request: &mut worker::Request,
    secrets: &[Secret],
) -> worker::Result<EventBatch> {
    let error = |error: &dyn std::fmt::Display| worker::Error::RustError(error.to_string());
    let body = request.bytes().await?;
    if secrets.is_empty() {
        return serde_json::from_slice(&body).map_err(|invalid| error(&invalid));
    }
    let header = |name: &str| request.headers().get(name).ok().flatten();
    let (id, timestamp) = (header(ID_HEADER), header(TIMESTAMP_HEADER));
    let signature = header(SIGNATURE_HEADER);
    let signed = SinkRequest {
        id: id.as_deref(),
        timestamp: timestamp.as_deref(),
        signature: signature.as_deref(),
        body: &body,
    };
    let now = i64::try_from(Date::now().as_millis() / 1_000).unwrap_or(i64::MAX);
    crate::verify(secrets, &signed, now).map_err(|invalid| error(&invalid))
}

impl<T: Transport> Executor<T> {
    /// Works on the attempts of a queue batch. Each message is acknowledged when its attempt is
    /// finished. If the engine could not be reached, the queue delivers it again.
    ///
    /// A [service binding](Binding::service) allows only a few calls in one invocation, and an
    /// attempt begins only if enough of them seem to be left for its heartbeats and its report.
    /// With an [address](Binding::address), at most four attempts run at the same time. The other
    /// messages go back to the queue when the batch ends. Consume queues with long tasks with a
    /// `max_batch_size` of 1.
    ///
    /// A panic in a handler ends the invocation and every attempt in it, because a Worker cannot
    /// catch it. The engine gives these attempts up when their leases end, which costs each of
    /// them a try.
    ///
    /// # Errors
    ///
    /// Fails if a message is not an attempt. The queue then delivers the batch again.
    pub async fn handle_batch(&self, batch: &MessageBatch<AttemptMessage>) -> worker::Result<()> {
        let messages = batch.messages()?;
        let is_finished: Vec<Cell<bool>> = messages.iter().map(|_| Cell::new(false)).collect();
        let bodies = messages.iter().map(|message| message.body().clone());
        self.process_batch(bodies.collect(), |no, processed| {
            is_finished[no].set(true);
            if processed.is_done() {
                messages[no].ack();
            } else {
                messages[no].retry();
            }
        })
        .await;
        let again = QueueRetryOptionsBuilder::new()
            .with_delay_seconds(0)
            .build();
        for (message, _) in messages
            .iter()
            .zip(&is_finished)
            .filter(|(_, is)| !is.get())
        {
            message.retry_with_options(&again);
        }
        Ok(())
    }
}
