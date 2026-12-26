//! Requests and responses for graphs.

use serde::{Deserialize, Serialize};

use crate::{Event, Json, TaskError};

/// Condition of a dependency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Condition {
    /// The dependency has to succeed. Otherwise the task is skipped.
    #[default]
    Succeeded,
    /// The dependency has to finish in any way.
    Settled,
    /// A condition that this version does not know. The engine refuses it in requests.
    #[serde(other)]
    Unknown,
}

/// A task that is waited for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dependency {
    /// Key of the task.
    pub key: String,
    /// The condition.
    #[serde(default)]
    pub on: Condition,
}

/// A result that the application has kept from an earlier event or graph.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KnownResult {
    /// The result.
    #[serde(default)]
    pub result: Json,
    /// Digest of the result.
    pub digest: String,
    /// Identifies the inputs that produced the result.
    pub inputs_hash: String,
}

impl KnownResult {
    /// The result of a `task.succeeded` event.
    pub fn of(event: &Event) -> Option<Self> {
        Some(Self {
            result: event.result.clone()?,
            digest: event.digest.clone()?,
            inputs_hash: event.inputs_hash.clone()?,
        })
    }
}

/// The complete definition of a task.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDefinition {
    /// Identifies the task for the lifetime of the graph.
    pub key: String,
    /// Tells the executor what to do.
    pub kind: String,
    /// The pool that limits the task.
    pub pool: String,
    /// Priority from 0, the most urgent, to 9.
    pub class: u8,
    /// Tries before the task fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tries: Option<u32>,
    /// Started attempts before the task fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    /// Time that the task waits after its last dependency has finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<i64>,
    /// Dependencies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<Dependency>,
    /// Data for the executor.
    #[serde(default)]
    pub payload: Json,
    /// A result from before. The task takes it over instead of running if its inputs are the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<KnownResult>,
}

/// Body of `PUT /v1/graphs/{graph}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    /// The account used for fair sharing.
    pub owner: String,
    /// Name of a destination for pushed events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink: Option<String>,
    /// How long the graph is kept after it has settled and its events were acknowledged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_ms: Option<i64>,
    /// The tasks.
    pub tasks: Vec<TaskDefinition>,
}

/// Body of `PATCH /v1/graphs/{graph}`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Amendment {
    /// Revision that the caller last saw.
    pub base_revision: u32,
    /// Tasks to add or replace.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub put: Vec<TaskDefinition>,
    /// Keys of tasks to delete.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub remove: Vec<String>,
    /// Keys of tasks to run again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rerun: Vec<String>,
}

/// Response to a submission or an amendment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Applied {
    /// ID of the graph.
    pub graph: String,
    /// Tells apart graphs that used the same ID one after the other.
    pub incarnation: i64,
    /// The current revision.
    pub revision: u32,
    /// Whether the same request had already been applied.
    pub replayed: bool,
}

/// State of a graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum GraphStatus {
    /// Has unfinished tasks.
    Active,
    /// All tasks have finished.
    Settled,
    /// Was canceled.
    Canceled,
    /// A state that this version does not know.
    #[serde(other)]
    Unknown,
}

/// State of a task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TaskState {
    /// Waits for its dependencies.
    Blocked,
    /// Waits for a slot in its pool.
    Ready,
    /// Is offered to executors.
    Granted,
    /// An executor works on it.
    Running,
    /// Waits before it is tried again.
    RetryWait,
    /// Has a result.
    Succeeded,
    /// Has failed for good.
    Failed,
    /// Did not run, because a dependency did not succeed.
    Skipped,
    /// The graph was canceled before it finished.
    Canceled,
    /// A state that this version does not know.
    #[serde(other)]
    Unknown,
}

impl TaskState {
    /// The state as text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocked => "blocked",
            Self::Ready => "ready",
            Self::Granted => "granted",
            Self::Running => "running",
            Self::RetryWait => "retry_wait",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Canceled => "canceled",
            Self::Unknown => "unknown",
        }
    }
}

/// Number of tasks in each state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[allow(
    missing_docs,
    reason = "the fields are named after the states of a task"
)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct TaskCounts {
    pub blocked: u32,
    pub ready: u32,
    pub granted: u32,
    pub running: u32,
    pub retry_wait: u32,
    pub succeeded: u32,
    pub failed: u32,
    pub skipped: u32,
    pub canceled: u32,
}

impl TaskCounts {
    /// Number of all tasks.
    pub fn total(&self) -> u32 {
        self.open() + self.succeeded + self.failed + self.skipped + self.canceled
    }

    /// Number of tasks that have not finished.
    pub fn open(&self) -> u32 {
        self.blocked + self.ready + self.granted + self.running + self.retry_wait
    }
}

/// Position of the event feed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct EventCounts {
    /// Number of the last event.
    pub last_seq: i64,
    /// Highest acknowledged number.
    pub acked_seq: i64,
}

/// Response to `GET /v1/graphs/{graph}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct GraphView {
    /// ID of the graph.
    pub graph: String,
    /// Incarnation of the graph.
    pub incarnation: i64,
    /// The account used for fair sharing.
    pub owner: String,
    /// Destination of pushed events.
    pub sink: Option<String>,
    /// State of the graph.
    pub state: GraphStatus,
    /// Number of submissions and amendments.
    pub revision: u32,
    /// Time of the submission.
    pub created_at: i64,
    /// Time at which the graph settled or was canceled.
    pub settled_at: Option<i64>,
    /// How long the graph is kept after that.
    pub retain_ms: i64,
    /// Number of tasks in each state.
    pub tasks: TaskCounts,
    /// Position of the event feed.
    pub events: EventCounts,
}

/// Response to `POST /v1/graphs/{graph}/tasks/{task}/wake`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Woken {
    /// Whether an executor looks after the job. If not, the task does not wait for one.
    pub woken: bool,
}

/// Response to `POST /v1/graphs/{graph}/cancel`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct CanceledGraph {
    /// ID of the graph.
    pub graph: String,
    /// State of the graph.
    pub state: GraphStatus,
    /// The current revision.
    pub revision: u32,
}

/// A graph in a list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct GraphEntry {
    /// ID of the graph.
    pub graph: String,
    /// Incarnation of the graph.
    pub incarnation: i64,
    /// The account used for fair sharing.
    pub owner: String,
}

/// Response to `GET /v1/graphs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct GraphList {
    /// Graphs in no particular order.
    pub graphs: Vec<GraphEntry>,
    /// Cursor of the next page.
    pub next: Option<String>,
}

/// A task in a list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct TaskView {
    /// Key of the task.
    pub key: String,
    /// Kind of the task.
    pub kind: String,
    /// The pool.
    pub pool: String,
    /// Priority class.
    pub class: u8,
    /// Tries before the task fails.
    pub max_tries: u32,
    /// Started attempts before the task fails.
    pub max_attempts: u32,
    /// Time that the task waits after its last dependency has finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<i64>,
    /// State of the task.
    pub state: TaskState,
    /// Revision that last made the task run.
    pub generation: u32,
    /// Failed attempts that count toward `max_tries`.
    pub tries: u32,
    /// Started attempts.
    pub attempts: u32,
    /// The result of a task that succeeded. It is also missing if the result is `null`.
    pub result: Option<Json>,
    /// Digest of the result.
    pub digest: Option<String>,
    /// Identifies the inputs that produced the result.
    pub inputs_hash: Option<String>,
    /// The error of a task that failed.
    pub error: Option<TaskError>,
}

/// Response to `GET /v1/graphs/{graph}/tasks`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct TaskList {
    /// Tasks in submission order.
    pub tasks: Vec<TaskView>,
    /// Cursor of the next page.
    pub next: Option<String>,
}

/// State of an attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AttemptState {
    /// Is offered to executors.
    Granted,
    /// An executor works on it.
    Running,
    /// Its result was accepted.
    Succeeded,
    /// The executor has reported a failure.
    Failed,
    /// Nobody has started it in time, or its executor has disappeared.
    Lost,
    /// Its result is no longer wanted.
    Superseded,
    /// Its executor waits for a job outside, and the next attempt looks after it.
    Waited,
    /// A state that this version does not know.
    #[serde(other)]
    Unknown,
}

/// An attempt in the history of a task.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct AttemptView {
    /// Number of the attempt.
    pub attempt: u32,
    /// Generation that it belongs to.
    pub generation: u32,
    /// State of the attempt.
    pub state: AttemptState,
    /// The executor that was admitted.
    pub executor: Option<String>,
    /// Time of the grant.
    pub granted_at: i64,
    /// Time of the start.
    pub started_at: Option<i64>,
    /// Time of the end.
    pub ended_at: Option<i64>,
    /// Class of the error.
    pub error_class: Option<String>,
}

/// Response to `GET /v1/graphs/{graph}/tasks/{task}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[allow(missing_docs, reason = "the first fields are those of `TaskView`")]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct TaskDetail {
    pub key: String,
    pub kind: String,
    pub pool: String,
    pub class: u8,
    pub max_tries: u32,
    pub max_attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<i64>,
    pub state: TaskState,
    pub generation: u32,
    pub tries: u32,
    pub attempts: u32,
    pub result: Option<Json>,
    pub digest: Option<String>,
    pub inputs_hash: Option<String>,
    pub error: Option<TaskError>,
    /// Data for the executor.
    pub payload: Json,
    /// Dependencies in the order of their keys.
    pub after: Vec<Dependency>,
    /// The last 100 attempts, newest first.
    pub history: Vec<AttemptView>,
}

/// Response to `GET /v1/graphs/{graph}/events`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct EventList {
    /// ID of the graph.
    pub graph: String,
    /// Incarnation of the graph.
    pub incarnation: i64,
    /// Events in the order of their numbers.
    pub events: Vec<Event>,
    /// Number of the last event of the graph.
    pub last_seq: i64,
}

/// Body of `POST /v1/graphs/{graph}/events/ack`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acknowledgment {
    /// Incarnation from the response that contained the events.
    pub incarnation: i64,
    /// Number of the last processed event.
    pub seq: i64,
}
