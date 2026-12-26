//! The public protocol, health checks and metrics over HTTP.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Version, header};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::get;
use futures_util::StreamExt;
use stepwell_core::graph::{self, Graph};
use stepwell_core::pool::Pool;
use stepwell_core::view::{Query, View};
use stepwell_core::{Name, UnitId};
use stepwell_host::response::{self, EventKind, Response};
use stepwell_host::{ApiError, Call, Endpoint, MAX_BODY, PoolCall};
use stepwell_protocol::{Claimed, ErrorCode, REQUEST_ID_HEADER, RUN_TOKEN_HEADER};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

use crate::engine::Engine;
use crate::listener::Connection;
use crate::storage::Storage;

/// How often a waiting request looks for events of other instances that share the database.
const POLL: Duration = Duration::from_millis(500);

/// Longest time without any new part of a body.
const BODY_PAUSE: Duration = Duration::from_secs(30);
/// Bytes of a body that have to arrive in each second after that time, on average.
const BODY_RATE: usize = 1_024;
/// Memory in KiB for the large parts of all bodies together, 256 MiB.
pub const BODIES: usize = 256 * 1_024;
/// Bytes at the beginning of each body that do not count, so that only large submissions wait for
/// each other. Results and checkpoints are smaller.
const SMALL: usize = 128 * 1_024;
/// How long a body waits for memory.
const MEMORY_WAIT: Duration = Duration::from_secs(5);

/// The router of the public protocol.
pub fn public(engine: Arc<Engine>) -> Router {
    Router::new().fallback(handle).with_state(engine)
}

/// The router of health checks and metrics.
pub fn admin(engine: Arc<Engine>) -> Router {
    Router::new()
        .route("/healthz", get(async || "ok\n"))
        .route("/readyz", get(ready))
        .route("/metrics", get(crate::gauges::metrics))
        .with_state(engine)
}

async fn ready(State(engine): State<Arc<Engine>>) -> HttpResponse {
    if !engine.is_ready() || engine.is_stopping() {
        return (StatusCode::SERVICE_UNAVAILABLE, "stopping\n").into_response();
    }
    match engine.storage.check().await {
        Ok(()) => "ready\n".into_response(),
        Err(error) => {
            tracing::error!(%error, "storage does not answer");
            (StatusCode::SERVICE_UNAVAILABLE, "storage does not answer\n").into_response()
        }
    }
}

fn text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

/// Takes the ID from the caller if it is harmless, and creates one otherwise.
fn request_id(headers: &HeaderMap) -> String {
    let given = text(headers, REQUEST_ID_HEADER).filter(|id| Name::is_valid(id));
    given.map_or_else(
        || {
            let mut random = [0; 8];
            let _ = getrandom::fill(&mut random);
            format!("{:016x}", u64::from_ne_bytes(random))
        },
        ToOwned::to_owned,
    )
}

async fn handle(
    State(engine): State<Arc<Engine>>,
    ConnectInfo(connection): ConnectInfo<Connection>,
    request: Request<Body>,
) -> HttpResponse {
    let _handling = connection.handle(request.version() == Version::HTTP_2);
    // A shutdown waits until the answer is ready.
    let _working = engine.working();
    let started = Instant::now();
    let id = request_id(request.headers());
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let mut outcome = Outcome {
        label: "unknown",
        token: String::new(),
        waited: Duration::ZERO,
    };
    let result = answer(&engine, request, &mut outcome).await;
    let (status, body, code) = match result {
        Ok(response) => (response.status, response.body, None),
        Err(error) => (error.status(), error.body(), Some(error.code)),
    };
    let elapsed = started.elapsed().saturating_sub(outcome.waited);
    let labels = [
        ("endpoint", outcome.label),
        ("status", &*status.to_string()),
    ];
    engine.metrics.count("stepwell_requests_total", &labels);
    engine.metrics.observe(
        "stepwell_request_seconds",
        &labels[..1],
        elapsed.as_secs_f64(),
    );
    tracing::debug!(
        request_id = id,
        %method,
        path,
        status,
        code = code.as_ref().map(ErrorCode::as_str),
        token_name = outcome.token,
        duration_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        "request"
    );
    let mut response = HttpResponse::new(Body::from(body));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    let headers = response.headers_mut();
    if status != 204 {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    if status == 503 {
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    }
    if let Ok(id) = HeaderValue::from_str(&id) {
        headers.insert(REQUEST_ID_HEADER, id);
    }
    response
}

/// What the log and the metrics need to know about a request.
struct Outcome {
    label: &'static str,
    token: String,
    waited: Duration,
}

fn overloaded() -> ApiError {
    ApiError::new(
        ErrorCode::Overloaded,
        "the server handles too many requests at the moment",
    )
}

/// Reads a body. The permit belongs to its memory. A large body takes all of it at once. Otherwise,
/// many of them could each hold a part of the memory, and none of them would end.
async fn read_body(
    headers: &HeaderMap,
    body: Body,
    memory: &Arc<Semaphore>,
) -> Result<(Bytes, OwnedSemaphorePermit), ApiError> {
    let is_json = text(headers, "content-type").is_some_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json"))
    });
    if !is_json {
        return Err(ApiError::invalid(
            "the header Content-Type has to be application/json",
        ));
    }
    let too_large = || {
        ApiError::new(
            ErrorCode::TooLarge,
            format!("the body can have {MAX_BODY} bytes"),
        )
    };
    let length = text(headers, "content-length").and_then(|value| value.parse::<usize>().ok());
    if length.is_some_and(|length| length > MAX_BODY) {
        return Err(too_large());
    }
    let large = length.unwrap_or(MAX_BODY).saturating_sub(SMALL);
    let large = u32::try_from(large.div_ceil(1_024)).unwrap_or(u32::MAX);
    let none = memory.clone().try_acquire_many_owned(0);
    let mut held = none.map_err(|_| overloaded())?;
    let mut bytes = Vec::with_capacity(length.unwrap_or(0));
    let mut parts = body.into_data_stream();
    let started = tokio::time::Instant::now();
    loop {
        // Slow connections are fine, but a client that is gone must not hold its place.
        let seconds = u64::try_from(bytes.len() / BODY_RATE).unwrap_or(0);
        let by_rate = started + BODY_PAUSE + Duration::from_secs(seconds);
        let deadline = by_rate.min(tokio::time::Instant::now() + BODY_PAUSE);
        let part = tokio::time::timeout_at(deadline, parts.next()).await;
        let part = part.map_err(|_| {
            ApiError::new(ErrorCode::RequestTimeout, "the body did not arrive in time")
        })?;
        let Some(part) = part else {
            return Ok((bytes.into(), held));
        };
        let part = part.map_err(|_| ApiError::invalid("the body is not complete"))?;
        if bytes.len() + part.len() > MAX_BODY {
            return Err(too_large());
        }
        if held.num_permits() == 0 && bytes.len() + part.len() > SMALL {
            let all = memory.clone().acquire_many_owned(large);
            let all = tokio::time::timeout(MEMORY_WAIT, all).await;
            held.merge(all.ok().and_then(Result::ok).ok_or_else(overloaded)?);
        }
        bytes.extend_from_slice(&part);
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "the steps of a request in their order"
)]
async fn answer(
    engine: &Arc<Engine>,
    request: Request<Body>,
    outcome: &mut Outcome,
) -> Result<Response, ApiError> {
    if engine.is_stopping() {
        return Err(ApiError::new(
            ErrorCode::ShuttingDown,
            "the server is stopping",
        ));
    }
    let permit = engine.requests.try_acquire().map_err(|_| overloaded())?;
    let (head, body) = request.into_parts();
    let access = engine.access();
    let token = access
        .tokens
        .authenticate(text(&head.headers, "authorization"))?;
    outcome.token.clone_from(&token.name);
    // Browsers and load balancers send HEAD, which this protocol does not have.
    let method = if head.method == Method::HEAD {
        "GET"
    } else {
        head.method.as_str()
    };
    let (endpoint, label) = Endpoint::parse(method, head.uri.path())?;
    outcome.label = label;
    token.require(endpoint.scopes())?;
    let (body, memory) = if endpoint.has_body() {
        let (body, memory) = read_body(&head.headers, body, &engine.bodies).await?;
        (body, Some(memory))
    } else {
        (Bytes::new(), None)
    };
    let run_token = text(&head.headers, RUN_TOKEN_HEADER);
    let namespace = &token.namespace;
    let call = Call::new(
        endpoint,
        namespace,
        head.uri.query(),
        run_token,
        &body,
        engine.storage.now(),
        &access.keys,
    )?;
    drop(body);
    match call {
        Call::Graph {
            graph,
            event,
            pools,
        } => {
            for pool in pools {
                let id = UnitId::pool(namespace.clone(), pool);
                if !engine.has_pool(&id).await? {
                    let message = format!("the pool {:?} does not exist", id.name);
                    return Err(ApiError::new(ErrorCode::UnknownPool, message));
                }
            }
            let sink = match &event {
                graph::Event::Submit(submission) => submission.sink.as_ref(),
                _ => None,
            };
            if let Some(sink) = sink
                && !access
                    .sinks
                    .contains_key(&(namespace.clone(), sink.clone()))
            {
                let message = format!("the sink {sink:?} is not configured");
                return Err(ApiError::new(ErrorCode::UnknownSink, message));
            }
            let id = UnitId::graph(namespace.clone(), graph);
            let Some(memory) = memory.filter(|memory| memory.num_permits() > 0) else {
                return run_graph_event(engine, id, event).await;
            };
            // The payloads stay in memory until they are stored, even if the client is gone.
            let engine = engine.clone();
            let stored = tokio::spawn(async move {
                let _memory = memory;
                run_graph_event(&engine, id, event).await
            });
            stored.await.unwrap_or_else(|_| {
                let message = "the request was not finished";
                Err(ApiError::new(ErrorCode::Internal, message))
            })
        }
        Call::Read {
            graph,
            query,
            wait_ms,
        } => {
            let id = UnitId::graph(namespace.clone(), graph);
            let wait = Duration::from_millis(u64::try_from(wait_ms).unwrap_or(0));
            read(engine, &id, query, wait, permit, outcome).await
        }
        Call::Pool(pool, call) => {
            let id = UnitId::pool(namespace.clone(), pool);
            run_pool_call(engine, &id, call).await
        }
        Call::ListGraphs { after, limit } => {
            let entries = engine
                .storage
                .graphs(namespace.clone(), after, limit)
                .await?;
            Ok(response::graphs(entries, limit))
        }
        Call::ListPools { after, limit } => {
            let names = engine
                .storage
                .pools(namespace.clone(), after, limit)
                .await?;
            Ok(response::pools(&names, limit))
        }
        Call::Claim {
            route,
            limit,
            wait_ms,
        } => {
            let wait = Duration::from_millis(u64::try_from(wait_ms).unwrap_or(0));
            claim(engine, namespace, &route, limit, wait, permit, outcome).await
        }
        Call::Info => Ok(response::info("server")),
    }
}

async fn run_graph_event(
    engine: &Arc<Engine>,
    id: UnitId,
    event: graph::Event,
) -> Result<Response, ApiError> {
    let kind = EventKind::from(&event);
    let is_amendment = matches!(event, graph::Event::Amend(_));
    let storage = &engine.storage;
    let announced = match &event {
        graph::Event::Submit(submission) => {
            let owner = submission.owner.clone();
            Some((storage.announce_graph(&id, &owner).await?, owner))
        }
        _ => None,
    };
    let reply = engine.ask::<Graph>(&id, event).await?;
    if let graph::Reply::Applied { incarnation, .. } = &reply {
        match announced {
            Some((at, owner)) => storage.enter_graph(&id, *incarnation, owner, at).await?,
            // A settled graph is checked rarely. Now it is active again.
            None if is_amendment => storage.check_soon(&id).await?,
            None => {}
        }
    }
    response::reply(&id.name, &kind, reply)
}

async fn run_pool_call(
    engine: &Arc<Engine>,
    id: &UnitId,
    call: PoolCall,
) -> Result<Response, ApiError> {
    match call {
        PoolCall::Read => {
            let status = engine.storage.pool(id).await?.status();
            let status = status.ok_or_else(|| ApiError::not_found("pool"))?;
            Ok(response::pool(&status, engine.storage.now()))
        }
        PoolCall::Event(event) => {
            let is_new = matches!(event, stepwell_core::pool::Event::Configure(_));
            if is_new {
                engine.storage.enter_pool(id).await?;
            }
            let reply = engine.ask::<Pool>(id, event).await?;
            response::pool_reply(reply, engine.storage.now())
        }
    }
}

/// Gives up the place of a running request and takes one of a waiting request. Returns nothing if
/// too many requests wait already, or if the caller does not want to wait.
fn begin_waiting<'a>(
    engine: &'a Engine,
    running: SemaphorePermit<'_>,
    wait: Duration,
) -> Option<SemaphorePermit<'a>> {
    if wait.is_zero() {
        return None;
    }
    let waiting = engine.waiting.try_acquire().ok();
    drop(running);
    waiting
}

async fn read(
    engine: &Arc<Engine>,
    id: &UnitId,
    query: Query,
    wait: Duration,
    running: SemaphorePermit<'_>,
    outcome: &mut Outcome,
) -> Result<Response, ApiError> {
    let is_empty = |view: &View| matches!(view, View::Events(_, events) if events.is_empty());
    let view = engine.storage.view(id, query.clone()).await?;
    if !is_empty(&view) {
        return response::view(&id.name, &query, &view);
    }
    let Some(_waiting) = begin_waiting(engine, running, wait) else {
        return response::view(&id.name, &query, &view);
    };
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + wait;
    // With SQLite, every event is announced in this process.
    let poll = matches!(engine.storage, Storage::Shared(_)).then_some(POLL);
    let watcher = engine.watch(id);
    let result = loop {
        let announced = watcher.notify.notified();
        // Events may have been appended before the watcher was ready.
        let view = match engine.storage.view(id, query.clone()).await {
            Ok(view) => view,
            Err(error) => break Err(error.into()),
        };
        if !is_empty(&view) || tokio::time::Instant::now() >= deadline || engine.is_stopping() {
            break response::view(&id.name, &query, &view);
        }
        let look_again = poll.map_or(deadline, |poll| {
            (tokio::time::Instant::now() + poll).min(deadline)
        });
        tokio::select! {
            () = announced => {}
            () = tokio::time::sleep_until(look_again) => {}
            () = engine.stopped() => {}
        }
    };
    outcome.waited = started.elapsed();
    result
}

async fn claim(
    engine: &Arc<Engine>,
    namespace: &Name,
    route: &Name,
    limit: u32,
    wait: Duration,
    running: SemaphorePermit<'_>,
    outcome: &mut Outcome,
) -> Result<Response, ApiError> {
    let take = async || -> Result<Vec<_>, ApiError> {
        let claimed = engine.claim(namespace, route, limit).await?;
        let keys = &engine.access().keys;
        Ok(claimed
            .iter()
            .filter_map(|dispatch| keys.message(dispatch))
            .collect())
    };
    let mut attempts = take().await?;
    if attempts.is_empty()
        && let Some(_waiting) = begin_waiting(engine, running, wait)
    {
        let started = Instant::now();
        let deadline = tokio::time::Instant::now() + wait;
        let offered = engine.offers.wait(namespace, route);
        loop {
            attempts = take().await?;
            if !attempts.is_empty() {
                break;
            }
            tokio::select! {
                () = offered.notified() => {}
                () = tokio::time::sleep_until(deadline) => break,
                () = engine.stopped() => break,
            }
        }
        outcome.waited = started.elapsed();
    }
    Ok(Response::json(200, &Claimed { attempts }))
}

#[cfg(test)]
mod tests {
    use futures_util::stream;

    use super::*;

    async fn part(
        left: usize,
        bytes: usize,
        pause: Duration,
    ) -> Option<(std::io::Result<Vec<u8>>, usize)> {
        tokio::time::sleep(pause).await;
        (left > 0).then(|| (Ok(vec![b'1'; bytes]), left - 1))
    }

    /// A body that consists of equal parts with a pause before each one.
    fn slow(parts: usize, bytes: usize, pause: Duration) -> Body {
        let parts = stream::unfold(parts, move |left| part(left, bytes, pause));
        Body::from_stream(parts)
    }

    async fn read_slowly(body: Body) -> Result<usize, ErrorCode> {
        let headers = [(header::CONTENT_TYPE, "application/json")];
        let headers = headers.map(|(name, value)| (name, HeaderValue::from_static(value)));
        let memory = Arc::new(Semaphore::new(BODIES));
        let result = read_body(&HeaderMap::from_iter(headers), body, &memory).await;
        result
            .map(|(bytes, _)| bytes.len())
            .map_err(|error| error.code)
    }

    /// Reads a body of this many KiB, with a header that says so. It takes a second.
    async fn read_large(
        kibibytes: usize,
        memory: &Arc<Semaphore>,
    ) -> Result<(usize, usize), ErrorCode> {
        let json = HeaderValue::from_static("application/json");
        let length = HeaderValue::from(kibibytes * 1_024);
        let headers = [
            (header::CONTENT_TYPE, json),
            (header::CONTENT_LENGTH, length),
        ];
        let body = slow(4, kibibytes * 256, Duration::from_millis(250));
        let result = read_body(&HeaderMap::from_iter(headers), body, memory).await;
        let (bytes, held) = result.map_err(|error| error.code)?;
        Ok((bytes.len(), held.num_permits()))
    }

    #[tokio::test(start_paused = true)]
    async fn large_bodies_wait_for_each_other_and_small_ones_do_not() {
        let memory = Arc::new(Semaphore::new(2_048));
        let started = tokio::time::Instant::now();
        // Two of them fit at the same time, and each group takes a second.
        let all = [(); 8].map(|()| read_large(1_024, &memory));
        let (all, small) = tokio::join!(futures_util::future::join_all(all), async {
            let small = read_large(128, &memory).await;
            (small, started.elapsed().as_secs())
        });
        let expected = Ok((1_024 * 1_024, 1_024 - 128));
        assert!(all.iter().all(|read| *read == expected), "{all:?}");
        // The first quarter of each body is read before it needs the memory.
        assert_eq!(started.elapsed().as_millis(), 4 * 1_000 + 250);
        assert_eq!(small, (Ok((SMALL, 0)), 1));
        assert_eq!(memory.available_permits(), 2_048);
        // Nobody waits longer than a few seconds.
        let _held = memory.acquire_many(2_000).await.unwrap();
        let started = tokio::time::Instant::now();
        let refused = read_large(1_024, &memory).await;
        assert_eq!(refused, Err(ErrorCode::Overloaded));
        assert_eq!(started.elapsed(), Duration::from_millis(250) + MEMORY_WAIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_may_be_slow_but_has_to_make_progress() {
        let second = Duration::from_secs(1);
        // This takes more than an hour.
        let steady = slow(4_000, 2_000, second);
        assert_eq!(read_slowly(steady).await, Ok(8_000_000));
        let stuck = slow(1, 100_000, second).into_data_stream();
        let stuck = Body::from_stream(stuck.chain(stream::pending()));
        assert_eq!(read_slowly(stuck).await, Err(ErrorCode::RequestTimeout));
        let started = tokio::time::Instant::now();
        let trickle = slow(10_000, 1, second);
        assert_eq!(read_slowly(trickle).await, Err(ErrorCode::RequestTimeout));
        assert_eq!(started.elapsed().as_secs(), BODY_PAUSE.as_secs());
        let large = slow(9, 1 << 20, second);
        assert_eq!(read_slowly(large).await, Err(ErrorCode::TooLarge));
    }
}
