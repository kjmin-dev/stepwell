//! Requests between the Worker and its objects.

use js_sys::Uint8Array;
use stepwell_core::{Name, UnitId, UnitKind};
use stepwell_host::ApiError;
use stepwell_host::response::Response as Answer;
use stepwell_protocol::ErrorCode;
use worker::{Env, Headers, Method, Request, RequestInit, Response, Stub};

use crate::config::Config;

/// Header with the namespace of the token, set by the Worker.
pub const NAMESPACE: &str = "stepwell-namespace";
/// Header with the time at which the Worker has announced a submission to the catalog.
pub const ANNOUNCED: &str = "stepwell-announced";
/// How often a call is tried. The runtime itself repeats a call that has not reached its object.
const TRIES: u32 = 3;
/// Number of catalog objects.
pub const CATALOGS: u8 = 16;

/// The current time.
pub fn now() -> i64 {
    i64::try_from(worker::Date::now().as_millis()).unwrap_or(i64::MAX)
}

/// A call that is sent to an object.
#[derive(Clone, Debug)]
pub struct Message {
    pub method: Method,
    /// Path and query.
    pub path: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

impl Message {
    /// A message between objects.
    pub fn internal(path: &str, namespace: &Name, body: Vec<u8>) -> Self {
        Self {
            method: Method::Post,
            path: format!("/internal/{path}"),
            headers: vec![(NAMESPACE, namespace.to_string())],
            body,
        }
    }

    pub fn request(&self, origin: &str) -> worker::Result<Request> {
        let headers = Headers::new();
        for (name, value) in &self.headers {
            headers.set(name, value)?;
        }
        let mut init = RequestInit::new();
        init.with_method(self.method.clone()).with_headers(headers);
        if !self.body.is_empty() {
            init.with_body(Some(Uint8Array::from(self.body.as_slice()).into()));
        }
        Request::new_with_init(&format!("{origin}{}", self.path), &init)
    }
}

fn stub(env: &Env, config: &Config, binding: &str, name: &str) -> worker::Result<Stub> {
    let objects = env.durable_object(binding)?;
    match &config.location {
        Some(location) => objects.get_by_name_with_location_hint(name, location),
        None => objects.get_by_name(name),
    }
}

/// Whether an error of the runtime has this property.
fn has(error: &worker::Error, property: &str) -> bool {
    let worker::Error::JsError(_) = error else {
        let text = error.to_string();
        return text.contains(property);
    };
    error.to_string().contains(property)
}

async fn send(
    env: &Env,
    config: &Config,
    binding: &str,
    name: &str,
    message: &Message,
) -> Result<Answer, ApiError> {
    let mut tries = 0;
    loop {
        tries += 1;
        let result = async {
            let request = message.request("https://unit")?;
            let mut response = stub(env, config, binding, name)?
                .fetch_with_request(request)
                .await?;
            Ok::<_, worker::Error>(Answer {
                status: response.status_code(),
                body: response.bytes().await?,
            })
        };
        match result.await {
            Ok(answer) => return Ok(answer),
            Err(error) if has(&error, "overloaded") => {
                worker::console_warn!("the object {name} is overloaded");
                let text = "the graph or pool gets too many requests at the moment";
                return Err(ApiError::new(ErrorCode::Overloaded, text));
            }
            // All requests can be repeated, so an unknown outcome is no problem.
            Err(error) if tries < TRIES => {
                worker::console_debug!("calling the object {name} again: {error}");
                let pause = std::time::Duration::from_millis(50 << tries);
                worker::Delay::from(pause).await;
            }
            Err(error) => {
                worker::console_error!("the object {name} does not answer: {error}");
                let text = "the graph or pool does not answer at the moment";
                return Err(ApiError::new(ErrorCode::Overloaded, text));
            }
        }
    }
}

/// Calls the object of a graph or pool.
pub async fn call_unit(
    env: &Env,
    config: &Config,
    id: &UnitId,
    message: &Message,
) -> Result<Answer, ApiError> {
    let binding = match id.kind {
        UnitKind::Graph => "GRAPH",
        UnitKind::Pool => "POOL",
    };
    send(env, config, binding, &id.to_string(), message).await
}

/// Calls a part of the catalog.
pub async fn call_catalog(
    env: &Env,
    config: &Config,
    number: u8,
    message: &Message,
) -> Result<Answer, ApiError> {
    let name = format!("catalog|{number}");
    let answer = send(env, config, "CATALOG", &name, message).await?;
    if answer.status >= 300 {
        worker::console_error!("the object {name} has answered with {}", answer.status);
        let text = "the catalog has failed; the log contains the reason";
        return Err(ApiError::new(ErrorCode::Internal, text));
    }
    Ok(answer)
}

/// The part of the catalog that a graph or pool belongs to.
pub fn catalog_of(id: &UnitId) -> u8 {
    use sha2::{Digest, Sha256};
    Sha256::digest(id.to_string().as_bytes())[0] % CATALOGS
}

/// Turns the answer of the shared host code into a response of the runtime.
pub fn respond(result: Result<Answer, ApiError>) -> worker::Result<Response> {
    let (status, body) = match result {
        Ok(answer) => (answer.status, answer.body),
        Err(error) => (error.status(), error.body()),
    };
    if body.is_empty() {
        return Ok(Response::empty()?.with_status(status));
    }
    let headers = Headers::new();
    headers.set("content-type", "application/json")?;
    if status == 503 {
        headers.set("retry-after", "1")?;
    }
    Ok(Response::from_bytes(body)?
        .with_status(status)
        .with_headers(headers))
}
