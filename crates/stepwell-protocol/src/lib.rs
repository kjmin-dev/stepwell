//! Message types of the public stepwell protocol, version 1.
//!
//! The engine, applications and executors exchange these types as JSON over HTTP.
//! `docs/protocol.md` in the repository is the specification.
//!
//! Types of requests refuse unknown fields when they are decoded, and types of responses ignore
//! them. Fields with a default can be left out.
//!
//! Types of responses and states can get more fields and values in a minor release, so they are
//! `#[non_exhaustive]`. The compiler does not enforce this in builds with the feature `testing` of
//! the crate `stepwell`, because the engine for tests has to create responses. The same applies to requests, although Rust does not enforce it there.
//! Create them with the crate `stepwell`, or decode them from JSON.

mod attempt;
mod error;
mod event;
mod graph;
mod json;
mod pool;
#[cfg(feature = "webhook")]
pub mod webhook;

pub use attempt::{
    AttemptMessage, AttemptRequest, Checkpoint, Claim, Claimed, Complete, Completed, Failed,
    Heartbeat, Input, Inputs, Lease, Outcome, Started, Succeeded, Waiting, reason,
};
pub use error::{ErrorBody, ErrorCode, ErrorInfo};
pub use event::{Event, EventBatch, EventKind, TaskError, Timing};
pub use graph::{
    Acknowledgment, Amendment, Applied, AttemptState, AttemptView, CanceledGraph, Condition,
    Dependency, EventCounts, EventList, GraphEntry, GraphList, GraphStatus, GraphView, KnownResult,
    Submission, TaskCounts, TaskDefinition, TaskDetail, TaskList, TaskState, TaskView, Woken,
};
pub use json::Json;
pub use pool::{Info, PoolList, PoolSettings, PoolState, PoolView, Rate, RateView, Reserved};

/// Version of the message format in `v`.
pub const VERSION: u32 = 1;
/// Header that carries the run token of a request without a body.
pub const RUN_TOKEN_HEADER: &str = "stepwell-run-token";
/// Header that identifies a request in the logs of all services.
pub const REQUEST_ID_HEADER: &str = "x-request-id";
