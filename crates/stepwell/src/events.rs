//! Events that the engine sends to an application.

use stepwell_protocol::webhook::{self, InvalidSignature, Secret};
use stepwell_protocol::{Event, EventBatch};

/// The headers and the unchanged body of a request from the engine.
#[derive(Clone, Copy, Debug)]
pub struct SinkRequest<'a> {
    /// Value of the header `webhook-id`.
    pub id: Option<&'a str>,
    /// Value of the header `webhook-timestamp`.
    pub timestamp: Option<&'a str>,
    /// Value of the header `webhook-signature`.
    pub signature: Option<&'a str>,
    /// The body.
    pub body: &'a [u8],
}

impl<'a> SinkRequest<'a> {
    /// Takes the headers from any HTTP library.
    pub fn new(header: impl Fn(&'static str) -> Option<&'a str>, body: &'a [u8]) -> Self {
        Self {
            id: header(webhook::ID_HEADER),
            timestamp: header(webhook::TIMESTAMP_HEADER),
            signature: header(webhook::SIGNATURE_HEADER),
            body,
        }
    }
}

/// Checks the signature and the age of a request and decodes its events. `now` is the current
/// time in seconds since the Unix epoch.
///
/// Answer with any status from 200 to 299 after the events were stored. The engine then sends the
/// next batch. Every other answer makes it repeat this one.
///
/// # Errors
///
/// Says which check failed. The request should then be refused with the status 400 or 401.
pub fn verify(
    secrets: &[Secret],
    request: &SinkRequest<'_>,
    now: i64,
) -> Result<EventBatch, VerifyError> {
    let SinkRequest {
        id,
        timestamp,
        signature,
        body,
    } = *request;
    webhook::verify(secrets, id, timestamp, signature, body, now)
        .map_err(VerifyError::Signature)?;
    serde_json::from_slice(body).map_err(VerifyError::Decode)
}

/// A request to a sink was not accepted.
#[derive(Debug)]
#[non_exhaustive]
pub enum VerifyError {
    /// The request does not come from the engine, or it is too old.
    Signature(InvalidSignature),
    /// The body does not contain events.
    Decode(serde_json::Error),
}

impl std::fmt::Display for VerifyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Signature(error) => error.fmt(f),
            Self::Decode(error) => write!(f, "unexpected JSON: {error}"),
        }
    }
}

impl std::error::Error for VerifyError {}

/// Identifies the outcome of a task. Store it with a unique index, in the same transaction as
/// everything that must happen once for each outcome, such as usage records.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct EventKey {
    /// ID of the graph.
    pub graph: String,
    /// Key of the task.
    pub task: String,
    /// Generation of the task.
    pub generation: u32,
}

impl EventKey {
    /// The key of a task event. Events of the graph itself have none.
    pub fn of(graph: &str, event: &Event) -> Option<Self> {
        let (task, generation) = (event.task.clone()?, event.generation?);
        Some(Self {
            graph: graph.to_owned(),
            task,
            generation,
        })
    }
}

impl std::fmt::Display for EventKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Names cannot contain this character.
        write!(f, "{}|{}|{}", self.graph, self.task, self.generation)
    }
}
