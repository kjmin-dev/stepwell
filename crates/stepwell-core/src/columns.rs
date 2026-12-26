//! Columns of the tables, and turning rows of a result into the types of the core. All databases
//! share them.

use crate::event::EVENT_OVERHEAD;
use crate::graph::DepRow;
use crate::hash::Hash;
use crate::model::{
    AttemptRow, AttemptState, Checkpoint, Condition, EdgeRow, EventRow, GraphRow, GraphSlotRow,
    GraphState, LinkRow, Outcome, PoolRow, PoolState, TaskRow, TaskState,
};
use crate::view::ITEM_OVERHEAD;
use crate::{Bytes, Name};

/// Columns of [`graph`].
pub const GRAPH: &str = "namespace, graph_id, incarnation, owner, sink, state, revision, \
    open_tasks, next_task, next_attempt, next_seq, acked_seq, feed_tries, feed_wake_at, \
    created_at, settled_at, retain_ms";
/// Columns of [`task`] in the table `task t`.
pub const TASK: &str = "t.task_no, t.task_key, t.kind, t.pool_id, t.class, t.max_tries, \
    t.max_attempts, t.spec_hash, t.generation, t.state, t.deps_left, t.tries, t.attempts, t.last_attempt, \
    t.ready_at, t.wake_at, t.inputs_hash, t.result_hash, t.result_digest";
/// Number of columns in [`TASK`].
pub const TASK_COLUMNS: usize = 19;
/// Columns of [`attempt`] in the table `attempt a`.
pub const ATTEMPT: &str = "a.task_no, a.attempt, a.generation, a.state, a.token_key, \
    a.pool_id, a.slot_no, a.executor, a.granted_at, a.started_at, a.lease_until, a.deadline, \
    a.ended_at, a.error_class, a.woken";
/// Columns of [`slot`] in the table `graph_slot s`.
pub const SLOT: &str = "s.pool_id, s.slot_no, s.task_no, s.attempt, s.route, \
    s.max_attempt_ms, s.wake_at, s.outcome, s.released_seq";
/// Columns of [`link`].
pub const LINK: &str = "pool_id, seq, acked_seq, last_slot, wake_at";
/// Columns of [`event`].
pub const EVENT: &str = "seq, recorded_at, type, task_key, generation, body";
/// Columns of [`dep`] in a join of `edge e` with its parent `p`.
pub const DEP: &str = "e.child, p.task_key, e.satisfied_by, p.state, p.result_digest";
/// Number of columns in [`DEP`].
pub const DEP_COLUMNS: usize = 5;
/// Columns of [`pool`].
pub const POOL: &str = "namespace, pool_id, route, capacity, working, max_attempt_ms, \
    max_per_owner, state, state_until, failures, throttled_at, recover_at, epoch_slot, next_slot, next_turn";

/// What a list counts for the result and error of a task in the table `task_body b`. It is the same
/// as [`TaskItem::size`](crate::view::TaskItem::size) with its overhead.
pub fn item_size() -> String {
    format!(
        "coalesce(octet_length(b.result), 0) + coalesce(octet_length(b.error), 0) + {ITEM_OVERHEAD}"
    )
}

/// What a batch counts for an event in the table `event b`, the same as [`EventRow::json_len`].
pub fn event_size() -> String {
    format!("octet_length(b.body) + coalesce(octet_length(b.task_key), 0) + {EVENT_OVERHEAD}")
}

/// A parameter of a statement.
#[derive(Clone, Copy, Debug)]
pub enum Value<'a> {
    /// `NULL`
    Null,
    /// `INTEGER`
    Int(i64),
    /// `TEXT`
    Text(&'a str),
    /// `BLOB`
    Blob(&'a [u8]),
}

impl From<i64> for Value<'_> {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<u32> for Value<'_> {
    fn from(value: u32) -> Self {
        Self::Int(value.into())
    }
}

impl From<u8> for Value<'_> {
    fn from(value: u8) -> Self {
        Self::Int(value.into())
    }
}

impl<'a> From<&'a str> for Value<'a> {
    fn from(value: &'a str) -> Self {
        Self::Text(value)
    }
}

impl<'a> From<&'a [u8]> for Value<'a> {
    fn from(value: &'a [u8]) -> Self {
        Self::Blob(value)
    }
}

impl<'a, T: Into<Value<'a>>> From<Option<T>> for Value<'a> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// A row of a result. Columns are numbered from zero, and `None` stands for `NULL`.
pub trait Row {
    /// An integer.
    fn int(&self, column: usize) -> Option<i64>;
    /// A text.
    fn text(&self, column: usize) -> Option<String>;
    /// A blob.
    fn blob(&self, column: usize) -> Option<Bytes>;
}

/// The name of the column whose value is invalid.
pub type Invalid = &'static str;
/// A converted value, or the name of the column whose value is invalid.
pub type Read<T> = Result<T, Invalid>;

/// An integer that is not `NULL`.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn int(row: &dyn Row, column: usize, name: Invalid) -> Read<i64> {
    row.int(column).ok_or(name)
}

/// A number that is not negative.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn number(row: &dyn Row, column: usize, name: Invalid) -> Read<u32> {
    int(row, column, name).and_then(|value| u32::try_from(value).map_err(|_| name))
}

/// A priority class.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn class(row: &dyn Row, column: usize) -> Read<u8> {
    int(row, column, "class").and_then(|value| u8::try_from(value).map_err(|_| "class"))
}

fn optional_number(row: &dyn Row, column: usize, name: Invalid) -> Read<Option<u32>> {
    row.int(column)
        .map(u32::try_from)
        .transpose()
        .map_err(|_| name)
}

/// A name.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn name(row: &dyn Row, column: usize, name: Invalid) -> Read<Name> {
    row.text(column)
        .map(|text| Name::trusted(&text))
        .ok_or(name)
}

fn optional_name(row: &dyn Row, column: usize) -> Option<Name> {
    row.text(column).map(|text| Name::trusted(&text))
}

/// Bytes.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn bytes(row: &dyn Row, column: usize, name: Invalid) -> Read<Bytes> {
    row.blob(column).ok_or(name)
}

fn optional_hash(row: &dyn Row, column: usize, name: Invalid) -> Read<Option<Hash>> {
    row.blob(column)
        .map(|bytes| Hash::from_stored(&bytes).ok_or(name))
        .transpose()
}

/// A hash.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn hash(row: &dyn Row, column: usize, name: Invalid) -> Read<Hash> {
    optional_hash(row, column, name)?.ok_or(name)
}

/// Converts the columns [`GRAPH`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn graph(row: &dyn Row) -> Read<GraphRow> {
    Ok(GraphRow {
        namespace: name(row, 0, "graph.namespace")?,
        graph_id: name(row, 1, "graph.graph_id")?,
        incarnation: int(row, 2, "graph.incarnation")?,
        owner: name(row, 3, "graph.owner")?,
        sink: optional_name(row, 4),
        state: GraphState::from_code(int(row, 5, "graph.state")?).ok_or("graph.state")?,
        revision: number(row, 6, "graph.revision")?,
        open_tasks: number(row, 7, "graph.open_tasks")?,
        next_task: number(row, 8, "graph.next_task")?,
        next_attempt: number(row, 9, "graph.next_attempt")?,
        next_seq: int(row, 10, "graph.next_seq")?,
        acked_seq: int(row, 11, "graph.acked_seq")?,
        feed_tries: number(row, 12, "graph.feed_tries")?,
        feed_wake_at: row.int(13),
        created_at: int(row, 14, "graph.created_at")?,
        settled_at: row.int(15),
        retain_ms: int(row, 16, "graph.retain_ms")?,
    })
}

/// Converts the columns [`TASK`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn task(row: &dyn Row) -> Read<TaskRow> {
    Ok(TaskRow {
        task_no: number(row, 0, "task.task_no")?,
        task_key: name(row, 1, "task.task_key")?,
        kind: name(row, 2, "task.kind")?,
        pool_id: name(row, 3, "task.pool_id")?,
        class: class(row, 4)?,
        max_tries: number(row, 5, "task.max_tries")?,
        max_attempts: number(row, 6, "task.max_attempts")?,
        spec_hash: hash(row, 7, "task.spec_hash")?,
        generation: number(row, 8, "task.generation")?,
        state: TaskState::from_code(int(row, 9, "task.state")?).ok_or("task.state")?,
        deps_left: number(row, 10, "task.deps_left")?,
        tries: number(row, 11, "task.tries")?,
        attempts: number(row, 12, "task.attempts")?,
        last_attempt: optional_number(row, 13, "task.last_attempt")?,
        ready_at: row.int(14),
        wake_at: row.int(15),
        inputs_hash: optional_hash(row, 16, "task.inputs_hash")?,
        result_hash: optional_hash(row, 17, "task.result_hash")?,
        result_digest: optional_hash(row, 18, "task.result_digest")?,
    })
}

/// Converts the columns `checkpoint`, `checkpoint_generation` and `checkpoint_no`, which start at
/// this position.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn checkpoint(row: &dyn Row, at: usize) -> Read<Option<Checkpoint>> {
    let Some(value) = row.blob(at) else {
        return Ok(None);
    };
    Ok(Some(Checkpoint {
        value,
        generation: number(row, at + 1, "task_body.checkpoint_generation")?,
        number: number(row, at + 2, "task_body.checkpoint_no")?,
    }))
}

/// Converts the columns [`ATTEMPT`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn attempt(row: &dyn Row) -> Read<AttemptRow> {
    let class = row
        .int(13)
        .map(|code| Outcome::from_code(code).ok_or("attempt.error_class"));
    Ok(AttemptRow {
        task_no: number(row, 0, "attempt.task_no")?,
        attempt: number(row, 1, "attempt.attempt")?,
        generation: number(row, 2, "attempt.generation")?,
        state: AttemptState::from_code(int(row, 3, "attempt.state")?).ok_or("attempt.state")?,
        token_key: number(row, 4, "attempt.token_key")?,
        pool_id: name(row, 5, "attempt.pool_id")?,
        slot_no: int(row, 6, "attempt.slot_no")?,
        executor: optional_name(row, 7),
        granted_at: int(row, 8, "attempt.granted_at")?,
        started_at: row.int(9),
        lease_until: int(row, 10, "attempt.lease_until")?,
        deadline: row.int(11),
        ended_at: row.int(12),
        error_class: class.transpose()?,
        woken: int(row, 14, "attempt.woken")? != 0,
    })
}

/// Converts the columns [`SLOT`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn slot(row: &dyn Row) -> Read<GraphSlotRow> {
    let outcome = row
        .int(7)
        .map(|code| Outcome::from_code(code).ok_or("graph_slot.outcome"));
    Ok(GraphSlotRow {
        pool_id: name(row, 0, "graph_slot.pool_id")?,
        slot_no: int(row, 1, "graph_slot.slot_no")?,
        task_no: optional_number(row, 2, "graph_slot.task_no")?,
        attempt: optional_number(row, 3, "graph_slot.attempt")?,
        route: name(row, 4, "graph_slot.route")?,
        max_attempt_ms: int(row, 5, "graph_slot.max_attempt_ms")?,
        wake_at: row.int(6),
        outcome: outcome.transpose()?,
        released_seq: row.int(8),
    })
}

/// Converts the columns [`LINK`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn link(row: &dyn Row) -> Read<LinkRow> {
    Ok(LinkRow {
        pool_id: name(row, 0, "pool_link.pool_id")?,
        seq: int(row, 1, "pool_link.seq")?,
        acked_seq: int(row, 2, "pool_link.acked_seq")?,
        last_slot: int(row, 3, "pool_link.last_slot")?,
        wake_at: row.int(4),
    })
}

fn condition(row: &dyn Row, column: usize) -> Read<Condition> {
    let code = int(row, column, "edge.satisfied_by")?;
    Condition::from_code(code).ok_or("edge.satisfied_by")
}

/// Converts `child`, `parent` and `satisfied_by`.
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn edge(row: &dyn Row) -> Read<EdgeRow> {
    Ok(EdgeRow {
        child: number(row, 0, "edge.child")?,
        parent: number(row, 1, "edge.parent")?,
        on: condition(row, 2)?,
    })
}

/// Converts the columns [`DEP`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn dep(row: &dyn Row) -> Read<DepRow> {
    Ok(DepRow {
        child: number(row, 0, "edge.child")?,
        key: name(row, 1, "task.task_key")?,
        on: condition(row, 2)?,
        state: TaskState::from_code(int(row, 3, "task.state")?).ok_or("task.state")?,
        digest: optional_hash(row, 4, "task.result_digest")?,
    })
}

/// Converts the columns [`EVENT`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn event(row: &dyn Row) -> Read<EventRow> {
    Ok(EventRow {
        seq: int(row, 0, "event.seq")?,
        recorded_at: int(row, 1, "event.recorded_at")?,
        kind: row.text(2).ok_or("event.type")?.into(),
        task_key: optional_name(row, 3),
        generation: optional_number(row, 4, "event.generation")?,
        body: bytes(row, 5, "event.body")?,
    })
}

/// Converts the columns [`POOL`].
///
/// # Errors
///
/// Returns the name of a column whose value is invalid.
pub fn pool(row: &dyn Row) -> Read<PoolRow> {
    Ok(PoolRow {
        namespace: name(row, 0, "pool.namespace")?,
        pool_id: name(row, 1, "pool.pool_id")?,
        route: name(row, 2, "pool.route")?,
        capacity: number(row, 3, "pool.capacity")?,
        working: number(row, 4, "pool.working")?,
        max_attempt_ms: int(row, 5, "pool.max_attempt_ms")?,
        max_per_owner: optional_number(row, 6, "pool.max_per_owner")?,
        state: PoolState::from_code(int(row, 7, "pool.state")?).ok_or("pool.state")?,
        state_until: row.int(8),
        failures: number(row, 9, "pool.failures")?,
        throttled_at: row.int(10),
        recover_at: row.int(11),
        epoch_slot: int(row, 12, "pool.epoch_slot")?,
        next_slot: int(row, 13, "pool.next_slot")?,
        next_turn: int(row, 14, "pool.next_turn")?,
    })
}
