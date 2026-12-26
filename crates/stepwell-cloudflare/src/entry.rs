//! The Worker: checks requests and forwards them to the objects.

use std::cell::RefCell;
use std::collections::HashSet;

use futures_util::StreamExt;
use futures_util::future::try_join_all;
use serde::de::DeserializeOwned;
use stepwell_core::{Millis, Name, UnitId, graph, pool};
use stepwell_host::response::{self, Response as Answer};
use stepwell_host::{ApiError, Call, Endpoint, MAX_BODY, PoolCall};
use stepwell_protocol::{ErrorCode, GraphEntry, REQUEST_ID_HEADER, RUN_TOKEN_HEADER};
use worker::{Context, Env, Method, Request, Response, ScheduleContext, ScheduledEvent, event};

use crate::call::{
    ANNOUNCED, CATALOGS, Message, NAMESPACE, call_catalog, call_unit, catalog_of, now, respond,
};
use crate::catalog::{Entered, List, encode};
use crate::config::Config;

thread_local! {
    /// Pools that exist. They cannot be deleted.
    static POOLS: RefCell<HashSet<UnitId>> = RefCell::default();
}

#[event(fetch)]
async fn fetch(request: Request, env: Env, _: Context) -> worker::Result<Response> {
    let given = request.headers().get(REQUEST_ID_HEADER).ok().flatten();
    let ray = || {
        request
            .headers()
            .get("cf-ray")
            .ok()
            .flatten()
            .unwrap_or_default()
    };
    let id = given.filter(|id| Name::is_valid(id)).unwrap_or_else(ray);
    let result = answer(request, &env).await;
    if let Err(error) = &result
        && error.status() >= 500
    {
        worker::console_error!("request {id} has failed: {}", error.message);
    }
    let response = respond(result)?;
    if id.is_empty() {
        return Ok(response);
    }
    let headers = response.headers().clone();
    headers.set(REQUEST_ID_HEADER, &id)?;
    Ok(response.with_headers(headers))
}

/// Wakes graphs and pools whose alarm was lost.
#[event(scheduled)]
async fn sweep(_: ScheduledEvent, env: Env, _: ScheduleContext) {
    let config = match Config::get(&env) {
        Ok(config) => config,
        Err(error) => {
            worker::console_error!("the configuration is invalid: {error}");
            return;
        }
    };
    let Ok(namespace) = Name::new("sweep") else {
        return;
    };
    let message = Message::internal("sweep", &namespace, Vec::new());
    let calls = (0..CATALOGS).map(|number| call_catalog(&env, &config, number, &message));
    futures_util::future::join_all(calls).await;
}

async fn read_body(request: &mut Request) -> Result<Vec<u8>, ApiError> {
    let header = |name: &str| request.headers().get(name).ok().flatten();
    let kind = header("content-type").unwrap_or_default();
    let is_json = kind
        .split(';')
        .next()
        .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json"));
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
    let length = header("content-length").and_then(|length| length.parse::<usize>().ok());
    if length.is_some_and(|length| length > MAX_BODY) {
        return Err(too_large());
    }
    let unreadable = |_| ApiError::invalid("the body could not be read");
    if length.is_some() {
        let body = request.bytes().await.map_err(unreadable)?;
        return if body.len() > MAX_BODY {
            Err(too_large())
        } else {
            Ok(body)
        };
    }
    // Nobody knows how large it is, and it must not fill the memory that all requests share.
    let mut parts = request.stream().map_err(unreadable)?;
    let mut body = Vec::new();
    while let Some(part) = parts.next().await {
        let part = part.map_err(unreadable)?;
        if body.len() + part.len() > MAX_BODY {
            return Err(too_large());
        }
        body.extend_from_slice(&part);
    }
    Ok(body)
}

async fn has_pool(env: &Env, config: &Config, id: &UnitId) -> Result<bool, ApiError> {
    if POOLS.with_borrow(|pools| pools.contains(id)) {
        return Ok(true);
    }
    let mut message = Message::internal("", &id.namespace, Vec::new());
    message.method = Method::Get;
    message.path = "/v1/pools/".into();
    message
        .path
        .extend(form_urlencoded::byte_serialize(id.name.as_bytes()));
    let answer = call_unit(env, config, id, &message).await?;
    match answer.status {
        200 => {
            POOLS.with_borrow_mut(|pools| pools.insert(id.clone()));
            Ok(true)
        }
        404 => Ok(false),
        _ => Err(ApiError::new(ErrorCode::Internal, "a pool cannot be read")),
    }
}

/// Asks all parts of the catalog.
async fn list<T: DeserializeOwned>(
    env: &Env,
    config: &Config,
    namespace: &Name,
    path: &str,
    list: &List,
) -> Result<Vec<T>, ApiError> {
    let body = serde_json::to_vec(list).unwrap_or_default();
    let message = Message::internal(path, namespace, body);
    let calls = (0..CATALOGS).map(|number| call_catalog(env, config, number, &message));
    let mut all = Vec::new();
    for answer in try_join_all(calls).await? {
        let part: Vec<T> = serde_json::from_slice(&answer.body)
            .map_err(|_| ApiError::new(ErrorCode::Internal, "the catalog cannot be read"))?;
        all.extend(part);
    }
    Ok(all)
}

/// Makes sure that the sweep looks at a graph soon.
async fn check_soon(env: &Env, config: &Config, id: &UnitId) -> Result<(), ApiError> {
    let body = encode(
        id,
        &Entered {
            incarnation: 0,
            announced_at: 0,
            owner: None,
        },
    );
    let message = Message::internal("check", &id.namespace, body);
    call_catalog(env, config, catalog_of(id), &message)
        .await
        .map(drop)
}

async fn enter(
    env: &Env,
    config: &Config,
    id: &UnitId,
    owner: Option<Name>,
    announced_at: Millis,
) -> Result<(), ApiError> {
    let body = encode(
        id,
        &Entered {
            incarnation: 0,
            announced_at,
            owner,
        },
    );
    let message = Message::internal("enter", &id.namespace, body);
    call_catalog(env, config, catalog_of(id), &message)
        .await
        .map(drop)
}

#[allow(
    clippy::too_many_lines,
    reason = "the steps of a request in their order"
)]
async fn answer(mut request: Request, env: &Env) -> Result<Answer, ApiError> {
    let config = Config::get(env).map_err(|error| {
        worker::console_error!("the configuration is invalid: {error}");
        ApiError::new(
            ErrorCode::Internal,
            "the configuration is invalid; the log says why",
        )
    })?;
    let header = |request: &Request, name: &str| request.headers().get(name).ok().flatten();
    let token = config
        .tokens
        .authenticate(header(&request, "authorization").as_deref())?;
    let namespace = &token.namespace;
    let method = request.method();
    let url = request
        .url()
        .map_err(|_| ApiError::invalid("the address of the request is invalid"))?;
    let (endpoint, _) = Endpoint::parse(method.as_ref(), url.path())?;
    token.require(endpoint.scopes())?;
    if matches!(endpoint, Endpoint::Claim(_)) {
        let text = "on Cloudflare, executors receive attempts from a queue";
        return Err(ApiError::new(ErrorCode::NotFound, text));
    }
    let body = if endpoint.has_body() {
        read_body(&mut request).await?
    } else {
        Vec::new()
    };
    let run_token = header(&request, RUN_TOKEN_HEADER);
    let announced_at = now();
    let (query, run) = (url.query(), run_token.as_deref());
    let call = Call::new(
        endpoint,
        namespace,
        query,
        run,
        &body,
        announced_at,
        &config.keys,
    )?;
    let id = match &call {
        Call::Graph {
            graph,
            event,
            pools,
        } => {
            let id = UnitId::graph(namespace.clone(), graph.clone());
            let pools = pools.iter().map(async |pool| {
                let id = UnitId::pool(namespace.clone(), pool.clone());
                if has_pool(env, &config, &id).await? {
                    return Ok(());
                }
                let text = format!("the pool {pool:?} does not exist");
                Err(ApiError::new(ErrorCode::UnknownPool, text))
            });
            try_join_all(pools).await?;
            if let graph::Event::Submit(submission) = event {
                if let Some(sink) = &submission.sink
                    && !config
                        .sinks
                        .contains_key(&(namespace.clone(), sink.clone()))
                {
                    let text = format!("the sink {sink:?} is not configured");
                    return Err(ApiError::new(ErrorCode::UnknownSink, text));
                }
                // If something fails right after the submission, the sweep still finds the graph.
                let owner = Some(submission.owner.clone());
                enter(env, &config, &id, owner, announced_at).await?;
            } else if let graph::Event::Amend(_) = event {
                // A settled graph is checked rarely. This one may become active again.
                check_soon(env, &config, &id).await?;
            }
            id
        }
        Call::Read { graph, .. } => UnitId::graph(namespace.clone(), graph.clone()),
        Call::Pool(pool, call) => {
            let id = UnitId::pool(namespace.clone(), pool.clone());
            if let PoolCall::Event(pool::Event::Configure(settings)) = call {
                if !config
                    .routes
                    .contains_key(&(namespace.clone(), settings.route.clone()))
                {
                    let text = format!("the route {:?} is not configured", settings.route);
                    return Err(ApiError::new(ErrorCode::UnknownRoute, text));
                }
                enter(env, &config, &id, None, announced_at).await?;
            }
            id
        }
        Call::ListGraphs { after, limit } => {
            let query = List {
                after: after.clone(),
                limit: *limit,
            };
            let mut entries: Vec<GraphEntry> =
                list(env, &config, namespace, "graphs", &query).await?;
            entries.sort_unstable_by(|a, b| a.graph.cmp(&b.graph));
            entries.truncate(*limit as usize);
            return Ok(response::graphs(entries, *limit));
        }
        Call::ListPools { after, limit } => {
            let query = List {
                after: after.clone(),
                limit: *limit,
            };
            let mut names: Vec<String> = list(env, &config, namespace, "pools", &query).await?;
            names.sort_unstable();
            names.truncate(*limit as usize);
            let names: Vec<Name> = names.iter().map(|name| Name::trusted(name)).collect();
            return Ok(response::pools(&names, *limit));
        }
        Call::Claim { .. } | Call::Info => return Ok(response::info("cloudflare")),
    };
    drop(call);
    let mut headers = vec![
        (NAMESPACE, namespace.to_string()),
        (ANNOUNCED, announced_at.to_string()),
    ];
    headers.extend(run_token.map(|token| (RUN_TOKEN_HEADER, token)));
    let path = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    call_unit(
        env,
        &config,
        &id,
        &Message {
            method,
            path,
            headers,
            body,
        },
    )
    .await
}
