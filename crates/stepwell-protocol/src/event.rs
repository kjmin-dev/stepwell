//! Events that tell the application what happened.

use serde::{Deserialize, Deserializer, Serialize};

use crate::{Json, TaskCounts};

/// Keeps a result that is `null`, which is different from no result.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Json>, D::Error> {
    Json::deserialize(deserializer).map(Some)
}

/// Why a task or an attempt failed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct TaskError {
    /// One of the error classes, or `lost` if the last executor disappeared.
    pub class: String,
    /// Text for people.
    pub message: String,
}

/// Attempts and times of a generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Timing {
    /// Attempts that were started.
    pub attempts: u32,
    /// Failed attempts that count toward `max_tries`.
    pub tries: u32,
    /// Time from when the task first became ready until the last attempt started.
    pub wait_ms: i64,
    /// Time from that start until the outcome was known.
    pub run_ms: i64,
}

/// An event of a graph. [`Event::kind`] gives access to the fields that belong to its type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Event {
    /// Number of the event in its graph.
    pub seq: i64,
    /// When it happened.
    pub at: i64,
    /// Type of the event, for example `task.succeeded`.
    #[serde(rename = "type")]
    pub type_name: String,
    /// Key of the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    /// Generation of the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u32>,
    /// The result of the task, which can be `null`.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub result: Option<Json>,
    /// Digest of the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// Identifies the inputs that produced the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inputs_hash: Option<String>,
    /// Whether the result existed before, so that no attempt ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reused: Option<bool>,
    /// Why the task failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<TaskError>,
    /// Attempts and times.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<Timing>,
    /// Key of the dependency because of which the task was skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency: Option<String>,
    /// Revision of the graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u32>,
    /// Number of tasks in each state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks: Option<TaskCounts>,
}

/// What an event says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventKind<'a> {
    /// A task has a result.
    #[non_exhaustive]
    Succeeded {
        /// Key of the task.
        task: &'a str,
        /// Generation of the task.
        generation: u32,
        /// The result.
        result: &'a Json,
        /// Digest of the result.
        digest: &'a str,
        /// Whether the result existed before, so that no attempt ran.
        reused: bool,
        /// Attempts and times.
        timing: Option<&'a Timing>,
    },
    /// A task has failed.
    #[non_exhaustive]
    Failed {
        /// Key of the task.
        task: &'a str,
        /// Generation of the task.
        generation: u32,
        /// Why it failed.
        error: &'a TaskError,
        /// Attempts and times.
        timing: Option<&'a Timing>,
    },
    /// A task was skipped.
    #[non_exhaustive]
    Skipped {
        /// Key of the task.
        task: &'a str,
        /// Generation of the task.
        generation: u32,
        /// Key of the dependency that did not succeed.
        dependency: &'a str,
    },
    /// All tasks of the graph have finished.
    #[non_exhaustive]
    Settled {
        /// Revision of the graph.
        revision: u32,
        /// Number of tasks in each state.
        tasks: &'a TaskCounts,
    },
    /// The graph was canceled.
    #[non_exhaustive]
    Canceled {
        /// Revision of the graph.
        revision: u32,
    },
    /// An event type that this version does not know. Acknowledge and ignore it.
    Unknown,
}

impl Event {
    /// What the event says.
    pub fn kind(&self) -> EventKind<'_> {
        self.known().unwrap_or(EventKind::Unknown)
    }

    fn known(&self) -> Option<EventKind<'_>> {
        let task = || Some((self.task.as_deref()?, self.generation?));
        Some(match self.type_name.as_str() {
            "task.succeeded" => {
                let (task, generation) = task()?;
                EventKind::Succeeded {
                    task,
                    generation,
                    result: self.result.as_ref()?,
                    digest: self.digest.as_deref()?,
                    reused: self.reused.unwrap_or(false),
                    timing: self.timing.as_ref(),
                }
            }
            "task.failed" => {
                let (task, generation) = task()?;
                let (error, timing) = (self.error.as_ref()?, self.timing.as_ref());
                EventKind::Failed {
                    task,
                    generation,
                    error,
                    timing,
                }
            }
            "task.skipped" => {
                let (task, generation) = task()?;
                EventKind::Skipped {
                    task,
                    generation,
                    dependency: self.dependency.as_deref()?,
                }
            }
            "graph.settled" => EventKind::Settled {
                revision: self.revision?,
                tasks: self.tasks.as_ref()?,
            },
            "graph.canceled" => EventKind::Canceled {
                revision: self.revision?,
            },
            _ => return None,
        })
    }
}

/// Body of a request to a sink.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct EventBatch {
    /// Version of the format.
    pub v: u32,
    /// ID of the graph.
    pub graph: String,
    /// Incarnation of the graph.
    pub incarnation: i64,
    /// Events in the order of their numbers.
    pub events: Vec<Event>,
}
