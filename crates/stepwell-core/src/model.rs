//! The rows of graphs and pools, and the permanent integer codes of their states.

use std::sync::Arc;

use crate::Name;
use crate::hash::Hash;

/// Milliseconds since the Unix epoch, or a duration in milliseconds.
pub type Millis = i64;
/// The exact bytes of a payload or a result.
pub type Bytes = Arc<[u8]>;

macro_rules! codes {
    ($(#[$meta:meta])* $name:ident { $($(#[$doc:meta])* $variant:ident = $code:literal, $text:literal;)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($(#[$doc])* $variant,)+ }

        impl $name {
            /// All values in the order of their codes.
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            /// The permanent code in the database.
            pub const fn code(self) -> i64 {
                match self { $(Self::$variant => $code,)+ }
            }

            /// The value with this code.
            pub const fn from_code(code: i64) -> Option<Self> {
                match code { $($code => Some(Self::$variant),)+ _ => None }
            }

            /// The name in the protocol.
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text,)+ }
            }

            /// The value with this name in the protocol.
            pub fn from_name(name: &str) -> Option<Self> {
                match name { $($text => Some(Self::$variant),)+ _ => None }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

codes! {
    /// State of a task.
    TaskState {
        /// Waits for dependencies.
        Blocked = 0, "blocked";
        /// Waits for a slot.
        Ready = 1, "ready";
        /// Has a slot, and no executor has started yet.
        Granted = 2, "granted";
        /// An executor works on it.
        Running = 3, "running";
        /// Waits before the next attempt.
        RetryWait = 4, "retry_wait";
        /// A result was accepted.
        Succeeded = 5, "succeeded";
        /// All tries were used, or the error was final.
        Failed = 6, "failed";
        /// A dependency did not succeed.
        Skipped = 7, "skipped";
        /// The graph was canceled.
        Canceled = 8, "canceled";
    }
}

impl TaskState {
    /// Whether the task has reached its last state in this generation.
    pub const fn is_finished(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::Canceled
        )
    }
}

codes! {
    /// State of an attempt.
    AttemptState {
        /// Dispatched to executors.
        Granted = 0, "granted";
        /// Started by an executor.
        Running = 1, "running";
        /// Its result was accepted.
        Succeeded = 2, "succeeded";
        /// The executor reported a failure.
        Failed = 3, "failed";
        /// Nobody started it, or its lease ended.
        Lost = 4, "lost";
        /// Its result is no longer wanted.
        Superseded = 5, "superseded";
        /// Its executor waits for a job outside, and the next attempt goes on in the same slot.
        Waited = 6, "waited";
    }
}

codes! {
    /// State of a graph.
    GraphState {
        /// Has unfinished tasks.
        Active = 0, "active";
        /// All tasks have finished.
        Settled = 1, "settled";
        /// Was canceled.
        Canceled = 2, "canceled";
        /// Waits until its pools know that it is gone.
        Deleting = 3, "deleting";
    }
}

codes! {
    /// State of a pool.
    PoolState {
        /// Hands out slots.
        Open = 0, "open";
        /// The circuit breaker is open.
        Tripped = 1, "tripped";
        /// Tries one slot.
        Probing = 2, "probing";
        /// Waits for an operator.
        Stopped = 3, "stopped";
    }
}

codes! {
    /// Condition of a dependency.
    Condition {
        /// The dependency has to succeed.
        Succeeded = 0, "succeeded";
        /// The dependency has to finish in any way.
        Settled = 1, "settled";
    }
}

codes! {
    /// How the use of a slot ended. All but `succeeded` and `unused` are also error classes.
    Outcome {
        /// The attempt succeeded.
        Succeeded = 0, "succeeded";
        /// A broken connection or a similar temporary error.
        Transient = 1, "transient";
        /// The external service asked to slow down.
        Throttled = 2, "throttled";
        /// The external service is down.
        Unavailable = 3, "unavailable";
        /// The input is invalid.
        Permanent = 4, "permanent";
        /// An operator has to act.
        Operator = 5, "operator";
        /// The executor disappeared.
        Lost = 6, "lost";
        /// No executor started.
        Unused = 7, "unused";
        /// The executor had to stop, for example because it is replaced.
        Interrupted = 8, "interrupted";
        /// The attempt has reached its time limit.
        Timeout = 9, "timeout";
    }
}

impl Outcome {
    /// Whether an attempt that ended like this counts toward `max_tries`.
    pub const fn is_try(self) -> bool {
        matches!(
            self,
            Self::Transient | Self::Permanent | Self::Lost | Self::Timeout
        )
    }
}

/// The row of a graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphRow {
    /// Namespace of the graph.
    pub namespace: Name,
    /// ID within the namespace.
    pub graph_id: Name,
    /// Time at which the graph was created or recovered.
    pub incarnation: Millis,
    /// Account for fair sharing.
    pub owner: Name,
    /// Destination of pushed events.
    pub sink: Option<Name>,
    /// State of the graph.
    pub state: GraphState,
    /// Number of submissions and amendments that were applied.
    pub revision: u32,
    /// Tasks that have not finished.
    pub open_tasks: u32,
    /// Number of the next new task.
    pub next_task: u32,
    /// Number of the next attempt.
    pub next_attempt: u32,
    /// Number of the next event.
    pub next_seq: i64,
    /// Highest acknowledged event.
    pub acked_seq: i64,
    /// Failed pushes since the last success.
    pub feed_tries: u32,
    /// Time of the next push.
    pub feed_wake_at: Option<Millis>,
    /// Time of the submission.
    pub created_at: Millis,
    /// Time at which the graph settled or was canceled.
    pub settled_at: Option<Millis>,
    /// How long the graph is kept after that.
    pub retain_ms: Millis,
}

impl GraphRow {
    /// Number of the last event.
    pub fn last_seq(&self) -> i64 {
        self.next_seq - 1
    }

    /// The part of the next timer that follows from this row alone. The host combines it with the
    /// earliest `wake_at` of tasks, slots and pool links.
    pub fn wake_at(&self) -> Option<Millis> {
        let expiry = match self.state {
            GraphState::Settled | GraphState::Canceled if self.acked_seq == self.last_seq() => {
                self.settled_at.map(|at| at.saturating_add(self.retain_ms))
            }
            _ => None,
        };
        earliest(self.feed_wake_at, expiry)
    }
}

/// The earlier of two optional times.
pub fn earliest(a: Option<Millis>, b: Option<Millis>) -> Option<Millis> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The scheduling columns of a task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRow {
    /// Permanent number, in submission order.
    pub task_no: u32,
    /// Key chosen by the application.
    pub task_key: Name,
    /// Tells the executor what to do.
    pub kind: Name,
    /// Pool that limits the task.
    pub pool_id: Name,
    /// Priority class.
    pub class: u8,
    /// Tries before the task fails.
    pub max_tries: u32,
    /// Started attempts before the task fails.
    pub max_attempts: u32,
    /// Time between the end of the last dependency and the moment when the task becomes ready.
    pub delay_ms: Option<Millis>,
    /// Hash of the definition.
    pub spec_hash: Hash,
    /// Revision that last made the task run.
    pub generation: u32,
    /// State of the task.
    pub state: TaskState,
    /// Dependencies that have not finished.
    pub deps_left: u32,
    /// Tries that were used in this generation.
    pub tries: u32,
    /// Started attempts in this generation.
    pub attempts: u32,
    /// Number of the current attempt.
    pub last_attempt: Option<u32>,
    /// When this generation first became ready.
    pub ready_at: Option<Millis>,
    /// When the timer has to look at the task.
    pub wake_at: Option<Millis>,
    /// Hash of the inputs of this generation.
    pub inputs_hash: Option<Hash>,
    /// Hash of the inputs that produced the stored result.
    pub result_hash: Option<Hash>,
    /// Digest of the stored result.
    pub result_digest: Option<Hash>,
}

impl TaskRow {
    /// Whether the task waits for its delay. A task that waits for a retry was ready before.
    pub fn is_delayed(&self) -> bool {
        self.state == TaskState::RetryWait && self.ready_at.is_none()
    }
}

/// Payload, result and error of a task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BodyRow {
    /// The payload.
    pub payload: Bytes,
    /// The last accepted result.
    pub result: Option<Bytes>,
    /// The JSON object of the last error.
    pub error: Option<Arc<str>>,
    /// What unfinished attempts have saved.
    pub checkpoint: Option<Checkpoint>,
}

/// A value that an attempt saves for the next attempt of the same generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    /// Generation that it belongs to.
    pub generation: u32,
    /// Position among the checkpoints of the generation. A lower number is older.
    pub number: u32,
    /// The exact JSON bytes.
    pub value: Bytes,
}

/// A dependency between two tasks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EdgeRow {
    /// The task that waits.
    pub child: u32,
    /// The task that is waited for.
    pub parent: u32,
    /// The condition.
    pub on: Condition,
}

/// An attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttemptRow {
    /// Number of the task.
    pub task_no: u32,
    /// Number of the attempt, unique in the graph.
    pub attempt: u32,
    /// Generation that the attempt belongs to.
    pub generation: u32,
    /// State of the attempt.
    pub state: AttemptState,
    /// Number of the secret that signs its run token.
    pub token_key: u32,
    /// Pool of the slot.
    pub pool_id: Name,
    /// Number of the slot.
    pub slot_no: i64,
    /// The executor that was admitted.
    pub executor: Option<Name>,
    /// Time of the grant.
    pub granted_at: Millis,
    /// Time of the start.
    pub started_at: Option<Millis>,
    /// End of the start window or of the lease.
    pub lease_until: Millis,
    /// Latest end.
    pub deadline: Option<Millis>,
    /// Time of the end.
    pub ended_at: Option<Millis>,
    /// Class of the error.
    pub error_class: Option<Outcome>,
    /// Whether the job outside has reported while the attempt was running.
    pub woken: bool,
}

impl AttemptRow {
    /// Whether the attempt goes on after another one that waited. It then has the same slot and
    /// the same deadline, and does not count as another attempt.
    pub fn continues(&self) -> bool {
        self.state == AttemptState::Granted && self.deadline.is_some()
    }

    /// How long the attempt may run in total, or 0 if it was not started.
    pub fn limit(&self) -> Millis {
        match (self.started_at, self.deadline) {
            (Some(start), Some(end)) => end - start,
            _ => 0,
        }
    }
}

/// A slot as the graph sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphSlotRow {
    /// Pool of the slot.
    pub pool_id: Name,
    /// Number of the slot.
    pub slot_no: i64,
    /// Task that uses it. Empty if it was returned unused.
    pub task_no: Option<u32>,
    /// Attempt that uses it.
    pub attempt: Option<u32>,
    /// Route of the attempt.
    pub route: Name,
    /// Longest time of the attempt.
    pub max_attempt_ms: Millis,
    /// End of the lease of a superseded attempt.
    pub wake_at: Option<Millis>,
    /// How the use ended.
    pub outcome: Option<Outcome>,
    /// First report that contains the release. Empty while the slot is in use.
    pub released_seq: Option<i64>,
}

/// What a graph knows about one of its pools.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkRow {
    /// The pool.
    pub pool_id: Name,
    /// Number of the current report.
    pub seq: i64,
    /// Highest report that the pool has confirmed.
    pub acked_seq: i64,
    /// Highest slot number that was offered.
    pub last_slot: i64,
    /// When the report is sent or repeated.
    pub wake_at: Option<Millis>,
}

/// An event that the application has not acknowledged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRow {
    /// Number of the event.
    pub seq: i64,
    /// When it happened.
    pub recorded_at: Millis,
    /// Type in the protocol.
    pub kind: Arc<str>,
    /// Key of the task.
    pub task_key: Option<Name>,
    /// Generation of the task.
    pub generation: Option<u32>,
    /// JSON object with the other fields.
    pub body: Bytes,
}

/// The row of a pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolRow {
    /// Namespace of the pool.
    pub namespace: Name,
    /// Name within the namespace.
    pub pool_id: Name,
    /// Queue or claim channel for attempts.
    pub route: Name,
    /// Configured capacity.
    pub capacity: u32,
    /// Current limit.
    pub working: u32,
    /// Longest time of an attempt.
    pub max_attempt_ms: Millis,
    /// Highest number of slots of one owner.
    pub max_per_owner: Option<u32>,
    /// State of the pool.
    pub state: PoolState,
    /// End of the pause while tripped, or of the wait before more trials while probing.
    pub state_until: Option<Millis>,
    /// Consecutive failures of the service.
    pub failures: u32,
    /// Time of the last reduction.
    pub throttled_at: Option<Millis>,
    /// Time of the next increase.
    pub recover_at: Option<Millis>,
    /// First slot number after the last change of the state, except from probing to open.
    pub epoch_slot: i64,
    /// Number of the next slot.
    pub next_slot: i64,
    /// Number of the next turn.
    pub next_turn: i64,
    /// Highest number of slots that are granted in a period.
    pub rate_slots: Option<u32>,
    /// Length of the period.
    pub rate_ms: Option<Millis>,
    /// When the rate allows the next slot, if it holds back waiting tasks.
    pub rate_until: Option<Millis>,
}

/// Waiting tasks of one graph in one class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DemandRow {
    /// Account for fair sharing.
    pub owner: Name,
    /// Number of waiting tasks.
    pub waiting: u32,
}

/// The last report of a graph that a pool has applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolGraphRow {
    /// Incarnation of the graph.
    pub incarnation: Millis,
    /// Number of the report.
    pub seq: i64,
}

/// A slot as the pool sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolSlotRow {
    /// Graph that has the slot.
    pub graph_id: Name,
    /// Class that it was granted for.
    pub class: u8,
    /// Owner of the graph.
    pub owner: Name,
    /// Whether the graph has not confirmed the offer yet.
    pub offered: bool,
    /// Time of the grant.
    pub granted_at: Millis,
    /// When the pool takes the slot back without hearing from the graph.
    pub expires_at: Millis,
    /// When the offer is repeated.
    pub wake_at: Option<Millis>,
}
