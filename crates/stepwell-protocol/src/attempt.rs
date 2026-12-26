//! Attempt messages, and requests and responses of executors.

use serde::{Deserialize, Serialize};

use crate::{Condition, Json, TaskError, TaskState};

/// An attempt that is offered to executors.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct AttemptMessage {
    /// Version of the format.
    pub v: u32,
    /// ID of the graph.
    pub graph: String,
    /// Key of the task.
    pub task: String,
    /// Kind of the task.
    pub kind: String,
    /// Number of the attempt, unique in the graph.
    pub attempt: u32,
    /// The run token.
    pub token: String,
}

/// Body of `POST /v1/routes/{route}/claim`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Claim {
    /// Highest number of attempts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// How long to wait if there are none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<i64>,
}

/// Response to a claim.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Claimed {
    /// The attempts. Each one has to be started within 30 seconds.
    pub attempts: Vec<AttemptMessage>,
}

/// Body of `attempts/start`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptRequest {
    /// Key of the task.
    pub task: String,
    /// Number of the attempt.
    pub attempt: u32,
    /// The run token.
    pub token: String,
    /// Random value that identifies the handling of one message.
    pub executor: String,
}

/// Body of `attempts/heartbeat`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Heartbeat {
    /// Key of the task.
    pub task: String,
    /// Number of the attempt.
    pub attempt: u32,
    /// The run token.
    pub token: String,
    /// Random value that identifies the handling of one message.
    pub executor: String,
    /// What the next attempt of this generation should know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<Checkpoint>,
}

/// A value that an attempt saves for the next attempt of the same generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    /// Position among the checkpoints of the generation, from 1. The engine keeps the value with
    /// the highest number.
    pub number: u32,
    /// The value.
    pub value: Json,
}

/// Response to `attempts/start`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Started {
    /// Generation of the task.
    pub generation: u32,
    /// The payload.
    pub payload: Json,
    /// Number of dependencies.
    pub inputs: u32,
    /// Tries that were used up before this attempt.
    pub tries: u32,
    /// Tries before the task fails.
    pub max_tries: u32,
    /// Started attempts of the task, including this one.
    pub attempts: u32,
    /// Started attempts before the task fails.
    pub max_attempts: u32,
    /// The last checkpoint of this generation.
    pub checkpoint: Option<Checkpoint>,
    /// Time until the lease ends without a heartbeat.
    pub lease_ms: i64,
    /// Interval for heartbeats.
    pub heartbeat_ms: i64,
    /// Time until the attempt has to end.
    pub remaining_ms: i64,
}

/// Response to `attempts/heartbeat`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Lease {
    /// Time until the lease ends without another heartbeat.
    pub lease_ms: i64,
    /// Time until the attempt has to end.
    pub remaining_ms: i64,
}

/// A dependency with its outcome.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Input {
    /// Key of the dependency.
    pub key: String,
    /// The condition.
    pub on: Condition,
    /// State of the dependency.
    pub state: TaskState,
    /// Its result, if it succeeded. It is also missing if the result is `null`.
    pub result: Option<Json>,
    /// Digest of its result, if it succeeded.
    pub digest: Option<String>,
    /// Its error, if it failed.
    pub error: Option<TaskError>,
}

/// Response to `attempts/inputs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Inputs {
    /// Dependencies in the order of their keys.
    pub inputs: Vec<Input>,
    /// Cursor of the next page.
    pub next: Option<String>,
}

/// A successful outcome.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Succeeded {
    /// The result.
    pub result: Json,
    /// Digest of the produced content, as `sha256:` and 64 lowercase hexadecimal digits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

/// A failed outcome.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failed {
    /// Error class: `transient`, `throttled`, `unavailable`, `permanent` or `operator`.
    pub class: String,
    /// Text for people.
    #[serde(default)]
    pub message: String,
    /// Shortest time before the next attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<i64>,
}

/// The task waits for a job outside.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Waiting {
    /// Time after which another executor looks after the job, unless the task is woken before.
    pub check_after_ms: i64,
}

/// How an attempt ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// It succeeded.
    Succeeded(Succeeded),
    /// It failed.
    Failed(Failed),
    /// It has begun a job outside that goes on without an executor.
    Waiting(Waiting),
}

/// Body of `attempts/complete`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Complete {
    /// Key of the task.
    pub task: String,
    /// Number of the attempt.
    pub attempt: u32,
    /// The run token.
    pub token: String,
    /// The value that was used to start the attempt.
    pub executor: String,
    /// The outcome.
    pub outcome: Outcome,
}

/// Response to `attempts/complete`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Completed {
    /// Whether the report was accepted.
    pub accepted: bool,
    /// Why it was not. See [`reason`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Values of [`Completed::reason`].
pub mod reason {
    /// Another attempt was faster.
    pub const TASK_FINISHED: &str = "task_finished";
    /// An amendment started a new generation or removed the task.
    pub const SUPERSEDED: &str = "superseded";
    /// The graph was canceled.
    pub const GRAPH_CANCELED: &str = "graph_canceled";
    /// The attempt failed after the engine had already given it up, or the graph is gone.
    pub const ATTEMPT_OVER: &str = "attempt_over";
}
