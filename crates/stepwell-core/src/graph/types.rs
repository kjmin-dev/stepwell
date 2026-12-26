//! Events, loads, rows, changes, commands and replies of a graph.

use std::fmt;
use std::sync::Arc;

use crate::Name;
use crate::hash::Hash;
use crate::message::{Gone, Grant, GraphRef};
use crate::model::{
    AttemptRow, AttemptState, Bytes, Checkpoint, Condition, EdgeRow, EventRow, GraphRow,
    GraphSlotRow, GraphState, LinkRow, Millis, Outcome, TaskRow, TaskState,
};

/// A dependency in a definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dependency {
    /// Key of the task that is waited for.
    pub key: Name,
    /// The condition.
    pub on: Condition,
}

/// A result that the application has kept, for example from a graph that was deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Known {
    /// The exact JSON bytes.
    pub result: Bytes,
    /// Digest of the content.
    pub digest: Hash,
    /// Hash of the inputs that produced it.
    pub inputs: Hash,
}

/// The definition of a task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskSpec {
    /// Identifies the task for the lifetime of the graph.
    pub key: Name,
    /// Tells the executor what to do.
    pub kind: Name,
    /// The pool.
    pub pool: Name,
    /// Priority from 0, the most urgent, to 9.
    pub class: u8,
    /// Tries before the task fails.
    pub max_tries: u32,
    /// Started attempts before the task fails.
    pub max_attempts: u32,
    /// How long each generation waits after its last dependency has finished.
    pub delay_ms: Option<Millis>,
    /// Dependencies in any order.
    pub after: Vec<Dependency>,
    /// The exact JSON bytes.
    pub payload: Bytes,
    /// The stored result of a new or changed task. It is used if its inputs are still the same.
    pub known: Option<Known>,
}

/// A new graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Submission {
    /// Account for fair sharing.
    pub owner: Name,
    /// Destination of pushed events.
    pub sink: Option<Name>,
    /// How long the graph is kept after it has settled.
    pub retain_ms: Millis,
    /// The tasks.
    pub tasks: Vec<TaskSpec>,
}

/// A change of an existing graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Amendment {
    /// Revision that the caller last saw.
    pub base_revision: u32,
    /// Tasks to add or replace.
    pub put: Vec<TaskSpec>,
    /// Keys of tasks to delete.
    pub remove: Vec<Name>,
    /// Keys of tasks to run again.
    pub rerun: Vec<Name>,
}

/// A checkpoint that an executor wants to save.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Save {
    /// Position among the checkpoints of the generation, from 1.
    pub number: u32,
    /// The exact JSON bytes.
    pub value: Bytes,
}

/// An executor that refers to an attempt. The host has verified the run token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Caller {
    /// Incarnation from the token.
    pub incarnation: Millis,
    /// Key of the task.
    pub task: Name,
    /// Number of the attempt.
    pub attempt: u32,
    /// Random value that identifies the handling of one message.
    pub executor: Name,
}

/// What an executor reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Report {
    /// The task succeeded.
    Succeeded {
        /// The exact JSON bytes.
        result: Bytes,
        /// Digest of the content, if the executor supplied one.
        digest: Option<Hash>,
    },
    /// The task failed.
    Failed {
        /// One of the error classes from `transient` to `operator`.
        class: Outcome,
        /// Text for people.
        message: Arc<str>,
        /// Shortest time before the next attempt.
        retry_after_ms: Millis,
    },
    /// The task waits for a job outside. The slot stays in use.
    Waiting {
        /// Time after which another executor looks after the job, unless it is woken before.
        check_after_ms: Millis,
    },
}

/// An incoming message or timer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// Create the graph.
    Submit(Submission),
    /// Change the graph.
    Amend(Amendment),
    /// Cancel all unfinished tasks.
    Cancel,
    /// Delete the graph.
    Delete,
    /// The application has processed all events up to `seq`.
    Ack {
        /// Incarnation that the application knows.
        incarnation: Millis,
        /// Number of the last processed event.
        seq: i64,
    },
    /// An executor wants to begin.
    Start(Caller),
    /// An executor is still working.
    Heartbeat(Caller, Option<Save>),
    /// An executor has finished.
    Complete(Caller, Report),
    /// The job outside that this task waits for has news.
    Wake(Name),
    /// A pool offers slots.
    Grant(Grant),
    /// The sink accepted all events up to `seq`.
    FeedAcked {
        /// Incarnation of the pushed events.
        incarnation: Millis,
        /// Number of the last event.
        seq: i64,
    },
    /// The sink did not accept the events.
    FeedFailed {
        /// Incarnation of the pushed events.
        incarnation: Millis,
    },
    /// The earliest `wake_at` has passed.
    Timer,
    /// A backup was restored.
    Recover,
}

/// A set of rows to read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Load {
    /// The graph row and all pool links. Part of the first load of every transaction.
    Graph,
    /// The request hash of one revision.
    Revision(u32),
    /// All tasks, all edges, and all slots in use with their attempts.
    Everything,
    /// All unfinished tasks, and all slots in use with their attempts.
    Unfinished,
    /// The task with this key, the given attempt and the current attempt, and their slots.
    Attempt {
        /// Key of the task.
        task: Name,
        /// Number of the attempt.
        attempt: u32,
        /// Also the payload, the checkpoint, and the number of dependencies.
        body: bool,
        /// Also the generation and the number of the checkpoint.
        checkpoint: bool,
        /// Also the edges to all direct dependents, and their tasks.
        dependents: bool,
    },
    /// The edges to all direct dependents of these tasks, and the tasks of the dependents.
    Dependents(Vec<u32>),
    /// All dependencies of these tasks.
    Resolve(Vec<u32>),
    /// The stored results of these tasks in the order of the list, up to the first one that
    /// exceeds the given number of bytes.
    Results {
        /// Tasks in the order of their numbers.
        tasks: Vec<u32>,
        /// Bytes after which no further result is read.
        bytes: usize,
    },
    /// The released slots of the pool, and the first ready tasks of each class.
    Ready {
        /// The pool.
        pool: Name,
        /// Classes and the number of tasks to read.
        classes: Vec<(u8, u32)>,
    },
    /// Tasks whose `wake_at` has passed with their current attempts and slots, and due slots
    /// with their attempts. The earliest come first.
    Due {
        /// The current time.
        now: Millis,
        /// Highest number of tasks, and of slots.
        limit: u32,
    },
    /// All slots of these pools, and the number of ready tasks in each class.
    Reports {
        /// The pools.
        pools: Vec<Name>,
        /// Where counting stops.
        cap: u32,
    },
    /// The number of tasks in each state.
    Counts,
    /// The number of slots in use.
    LiveSlots,
    /// The first unacknowledged events, up to the first one that exceeds 1 MiB.
    Events {
        /// Highest number of events.
        limit: u32,
    },
}

/// A dependency of a task with the state of the task that is waited for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DepRow {
    /// Number of the task that waits.
    pub child: u32,
    /// Key of the task that is waited for.
    pub key: Name,
    /// The condition.
    pub on: Condition,
    /// State of the task that is waited for.
    pub state: TaskState,
    /// Digest of its result.
    pub digest: Option<Hash>,
}

/// The rows of one or more loads. The order does not matter unless a field says so, and
/// repeated rows are harmless.
#[derive(Clone, Debug, Default)]
pub struct Rows {
    /// The graph, if it exists.
    pub graph: Option<GraphRow>,
    /// Pool links.
    pub links: Vec<LinkRow>,
    /// Tasks.
    pub tasks: Vec<TaskRow>,
    /// Edges.
    pub edges: Vec<EdgeRow>,
    /// Attempts.
    pub attempts: Vec<AttemptRow>,
    /// Slots.
    pub slots: Vec<GraphSlotRow>,
    /// Request hashes of revisions.
    pub revisions: Vec<(u32, Hash)>,
    /// Payloads.
    pub payloads: Vec<(u32, Bytes)>,
    /// Results of a [`Load::Results`].
    pub results: Vec<(u32, Bytes)>,
    /// Checkpoints of tasks: generation, number, and the value if it was asked for.
    pub checkpoints: Vec<(u32, u32, u32, Option<Bytes>)>,
    /// Number of dependencies of a task.
    pub dep_counts: Vec<(u32, u32)>,
    /// Dependencies with their states.
    pub deps: Vec<DepRow>,
    /// Ready tasks for each class.
    pub ready_counts: Vec<(Name, u8, u32)>,
    /// Tasks in each state.
    pub state_counts: Vec<(TaskState, u32)>,
    /// Slots in use.
    pub live_slots: u32,
    /// Events in the order of their numbers.
    pub events: Vec<EventRow>,
}

/// A row to insert, update or delete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// Insert the graph.
    InsertGraph(GraphRow),
    /// Update the graph.
    UpdateGraph(GraphRow),
    /// Insert a revision.
    InsertRevision {
        /// Number of the revision.
        revision: u32,
        /// Hash of the request.
        request_hash: Hash,
        /// Time of the request.
        applied_at: Millis,
    },
    /// Delete a task with its body, its attempts and the edges to its dependencies.
    DeleteTask(u32),
    /// Insert a task and its body.
    InsertTask(TaskRow, Bytes),
    /// Update all columns of a task except its key.
    UpdateTaskSpec(TaskRow),
    /// Replace the payload of a task.
    SetPayload(u32, Bytes),
    /// Update the scheduling columns of a task, from `generation` to `result_digest`.
    UpdateTask {
        /// The row.
        row: TaskRow,
        /// Whether `wake_at` has changed. If not, the statement leaves it out, because writing an
        /// indexed column also writes the index.
        timer: bool,
    },
    /// Update only `deps_left`.
    UpdateDepsLeft(u32, u32),
    /// Delete the edges from a task to its dependencies.
    DeleteEdges(u32),
    /// Insert an edge.
    InsertEdge(EdgeRow),
    /// Store an accepted result.
    SetResult(u32, Bytes),
    /// Store what an unfinished attempt has saved.
    SetCheckpoint(u32, Checkpoint),
    /// Store the last error.
    SetError(u32, Arc<str>),
    /// Insert an attempt.
    InsertAttempt(AttemptRow),
    /// Update the columns of an attempt that can change.
    UpdateAttempt(AttemptRow),
    /// Delete an attempt that was never started: the number of its task, and its own.
    DeleteAttempt(u32, u32),
    /// Insert a slot.
    InsertSlot(GraphSlotRow),
    /// Update `attempt`, `wake_at`, `outcome` and `released_seq` of a slot.
    UpdateSlot(GraphSlotRow),
    /// Delete a slot.
    DeleteSlot(Name, i64),
    /// Delete all slots.
    DeleteAllSlots,
    /// Insert or update a pool link.
    PutLink(LinkRow),
    /// Insert an event.
    InsertEvent(EventRow),
    /// Delete all events up to this number.
    DeleteEvents(i64),
    /// Delete all rows of the graph.
    Erase,
}

/// An attempt that is offered to executors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dispatch {
    /// The graph.
    pub graph: GraphRef,
    /// Route of the pool.
    pub route: Name,
    /// Priority class.
    pub class: u8,
    /// Key of the task.
    pub task: Name,
    /// Kind of the task.
    pub kind: Name,
    /// Number of the attempt.
    pub attempt: u32,
    /// Number of the secret that signs the run token.
    pub token_key: u32,
}

/// Work for the host after the commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// Deliver a report to its pool.
    SendReport(crate::message::Report),
    /// Tell a pool that the graph no longer exists.
    SendGone(Gone),
    /// Offer an attempt to executors.
    Dispatch(Dispatch),
    /// Withdraw an offer.
    Undispatch {
        /// Route of the pool.
        route: Name,
        /// Number of the attempt.
        attempt: u32,
    },
    /// Send events to the sink.
    PushEvents {
        /// The graph.
        graph: GraphRef,
        /// Name of the sink.
        sink: Name,
        /// The events.
        events: Vec<EventRow>,
    },
}

/// Something that happened, for logs and metrics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Note {
    /// The graph was created.
    Submitted {
        /// Number of tasks.
        tasks: usize,
    },
    /// The graph was amended.
    Amended {
        /// The new revision.
        revision: u32,
        /// Tasks that run again.
        affected: usize,
    },
    /// All tasks have finished.
    Settled {
        /// The revision.
        revision: u32,
    },
    /// The graph was canceled.
    Canceled,
    /// The graph has become invisible. Its rows are deleted when no slot is in use any more.
    Deleting {
        /// Its incarnation.
        incarnation: Millis,
    },
    /// The rows of the graph were deleted.
    Deleted {
        /// Its incarnation.
        incarnation: Millis,
    },
    /// An executor was admitted.
    Started {
        /// Pool of the task.
        pool: Name,
        /// Class of the task.
        class: u8,
        /// Time since the task became ready, for its first attempt in this generation.
        wait_ms: Option<Millis>,
    },
    /// A task has finished.
    Finished {
        /// Pool of the task.
        pool: Name,
        /// The state.
        state: TaskState,
    },
    /// The use of a slot has ended.
    Ended {
        /// The pool.
        pool: Name,
        /// How it ended.
        outcome: Outcome,
        /// Time since the start, if an executor started.
        run_ms: Option<Millis>,
    },
}

/// Error codes of the protocol that the core returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[allow(missing_docs, reason = "docs/protocol.md explains every code")]
pub enum Code {
    InvalidRequest,
    NotFound,
    GraphExists,
    RevisionConflict,
    IncarnationChanged,
    GraphActive,
    GraphCanceled,
    GraphDeleting,
    AlreadyStarted,
    NotStarted,
    AttemptOver,
    TooLarge,
    InvalidGraph,
}

/// Machine-readable part of an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Detail {
    /// Nothing.
    None,
    /// The current revision.
    Revision(u32),
    /// Up to 20 task keys.
    Tasks(Vec<Name>),
}

/// The event was refused and changed nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reject {
    /// Error code.
    pub code: Code,
    /// Text for people.
    pub message: String,
    /// Machine-readable part.
    pub detail: Detail,
}

impl Reject {
    pub(crate) fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: Detail::None,
        }
    }

    pub(crate) fn tasks(message: impl Into<String>, tasks: Vec<Name>) -> Self {
        Self {
            code: Code::InvalidGraph,
            message: message.into(),
            detail: Detail::Tasks(tasks),
        }
    }
}

impl fmt::Display for Reject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Reject {}

/// The attempt begins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Started {
    /// Generation of the task.
    pub generation: u32,
    /// The payload.
    pub payload: Bytes,
    /// Number of dependencies.
    pub inputs: u32,
    /// Tries that were used before.
    pub tries: u32,
    /// Tries before the task fails.
    pub max_tries: u32,
    /// Started attempts, including this one.
    pub attempts: u32,
    /// Started attempts before the task fails.
    pub max_attempts: u32,
    /// The last checkpoint of this generation.
    pub checkpoint: Option<Save>,
    /// The lease.
    pub lease: Lease,
    /// Interval for heartbeats.
    pub heartbeat_ms: Millis,
}

/// How long an executor may continue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease {
    /// Time until the lease ends without another heartbeat.
    pub lease_ms: Millis,
    /// Time until the attempt has to end.
    pub remaining_ms: Millis,
}

/// Why a report did not change the task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Another attempt was faster.
    TaskFinished,
    /// An amendment started a new generation or removed the task.
    Superseded,
    /// The graph was canceled.
    GraphCanceled,
    /// The attempt failed after the engine had already given it up, or the graph is gone.
    AttemptOver,
}

impl Reason {
    /// The name in the protocol.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TaskFinished => "task_finished",
            Self::Superseded => "superseded",
            Self::GraphCanceled => "graph_canceled",
            Self::AttemptOver => "attempt_over",
        }
    }
}

/// Whether a report changed the task.
pub type Completed = Result<(), Reason>;

/// The answer to one event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// Nothing to say.
    Done,
    /// A submission or amendment was applied.
    Applied {
        /// Incarnation of the graph.
        incarnation: Millis,
        /// The current revision.
        revision: u32,
        /// Whether the request had already been applied.
        replayed: bool,
    },
    /// The state after `Cancel` or `Delete`.
    State {
        /// The state.
        state: GraphState,
        /// The current revision.
        revision: u32,
    },
    /// The attempt begins.
    Started(Started),
    /// The lease was extended.
    Extended(Lease),
    /// The report was received.
    Completed(Completed),
    /// Whether an attempt goes on because of the news.
    Woken(bool),
    /// The event was refused.
    Rejected(Reject),
}

/// Decides whether an executor may read the inputs of its attempt. Hosts call this in the
/// transaction that reads the page.
///
/// # Errors
///
/// Returns `attempt_over` unless the attempt is running and belongs to the caller.
pub fn admit_inputs(
    graph: Option<&GraphRow>,
    attempt: Option<&AttemptRow>,
    caller: &Caller,
    now: Millis,
) -> Result<(), Reject> {
    let running = graph.is_some_and(|g| g.incarnation == caller.incarnation)
        && attempt.is_some_and(|a| {
            a.state == AttemptState::Running
                && a.executor.as_ref() == Some(&caller.executor)
                && now < a.lease_until
        });
    if running {
        Ok(())
    } else {
        Err(Reject::new(
            Code::AttemptOver,
            "the attempt has ended or was superseded",
        ))
    }
}
