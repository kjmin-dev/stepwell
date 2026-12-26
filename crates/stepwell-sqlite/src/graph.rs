//! Loading and writing the rows of a graph.

use stepwell_core::Millis;
use stepwell_core::columns::tables::{
    attempt, edge, event, graph, graph_slot, revision, task, task_body,
};
use stepwell_core::columns::{
    AttemptProgress, Computed, Finished, GraphProgress, Set, SlotUse, TaskDefinition, TaskProgress,
    Text,
};
use stepwell_core::graph::{Change, DepRow, Dispatch, Load, Rows};
use stepwell_core::message::GraphRef;
use stepwell_core::model::{
    AttemptRow, Checkpoint, EdgeRow, EventRow, GraphRow, GraphSlotRow, GraphState, LinkRow,
    TaskRow, TaskState,
};

use crate::statement::statements;
use crate::until::{events_until, until};
use crate::{Connection, Error};

statements! { ALL;
    GRAPH: () => GraphRow = "SELECT {columns} FROM graph";
    IDENTITY: () => (graph::namespace, graph::graph_id) = "SELECT {columns} FROM graph";
    INSERT_GRAPH: GraphRow => () = "INSERT INTO graph (id, {names}) VALUES (1, {values})";
    UPDATE_GRAPH: GraphProgress => () = "UPDATE graph SET {set}";
    DELETE_GRAPH: () => () = "DELETE FROM graph";

    INCARNATION: () => Computed<Option<Millis>> = "SELECT max(incarnation) FROM graph";
    INCARNATION_IN: graph::state => Computed<Option<Millis>> =
        "SELECT max(incarnation) FROM graph WHERE state = +?1";
    INTERRUPTED_PUSH: () => Computed<Option<Millis>> =
        "SELECT min(incarnation) FROM graph WHERE feed_wake_at IS NOT NULL AND feed_tries = 0";
    WAKE_AT: () => Computed<Option<Millis>> =
        "SELECT min(at) FROM ( \
           SELECT min(wake_at) AS at FROM task WHERE wake_at IS NOT NULL \
           UNION ALL SELECT min(wake_at) FROM graph_slot \
           UNION ALL SELECT min(wake_at) FROM pool_link \
           UNION ALL SELECT feed_wake_at FROM graph \
           UNION ALL SELECT settled_at + retain_ms FROM graph \
             WHERE state IN (1, 2) AND acked_seq = next_seq - 1)";

    REVISION: revision::revision => (revision::revision, revision::request_hash) =
        "SELECT {columns} FROM revision WHERE revision = ?1";
    INSERT_REVISION: (revision::revision, revision::request_hash, revision::applied_at) => () =
        "INSERT INTO revision ({names}) VALUES ({values})";
    DELETE_REVISIONS: () => () = "DELETE FROM revision";

    TASKS: () => TaskRow = "SELECT {columns} FROM task t";
    UNFINISHED_TASKS: () => TaskRow = "SELECT {columns} FROM task t WHERE t.state < 5";
    TASK: task::task_key => TaskRow = "SELECT {columns} FROM task t WHERE t.task_key = ?1";
    TASK_NO: task::task_key => task::task_no =
        "SELECT {columns} FROM task t WHERE t.task_key = ?1";
    READY_TASKS: (task::pool_id, task::class, Computed<u32>) => TaskRow =
        "SELECT {columns} FROM task t WHERE t.state = 1 AND t.pool_id = ?1 AND t.class = +?2 \
         ORDER BY t.task_no LIMIT +?3";
    DUE_TASKS: (Computed<Millis>, Computed<u32>) => TaskRow =
        "SELECT {columns} FROM task t WHERE t.wake_at IS NOT NULL AND t.wake_at <= ?1 \
         ORDER BY t.wake_at, t.task_no LIMIT +?2";
    /// The tasks that wait for one of those in the list.
    DEPENDENT_TASKS: Text => TaskRow =
        "SELECT {columns} FROM task t WHERE t.task_no IN \
         (SELECT child FROM edge WHERE parent IN (SELECT value FROM json_each(?1)))";
    STATE_COUNTS: () => (task::state, Computed<u32>) =
        "SELECT {columns}, count(*) FROM task t GROUP BY t.state";
    /// The classes with ready tasks. This jumps from one class to the next. `DISTINCT` would read
    /// every ready task.
    READY_CLASSES: task::pool_id => Computed<u8> =
        "WITH RECURSIVE found(class) AS ( \
         SELECT min(class) FROM task WHERE state = 1 AND pool_id = ?1 \
         UNION ALL SELECT (SELECT min(t.class) FROM task t \
           WHERE t.state = 1 AND t.pool_id = ?1 AND t.class > found.class) \
         FROM found WHERE found.class IS NOT NULL) \
         SELECT class FROM found WHERE class IS NOT NULL";
    /// Counts ready tasks up to a limit.
    READY_COUNT: (task::pool_id, task::class, Computed<u32>) => Computed<u32> =
        "SELECT count(*) FROM (SELECT 1 FROM task \
         WHERE state = 1 AND pool_id = ?1 AND class = +?2 LIMIT +?3)";
    INSERT_TASK: TaskRow => () = "INSERT INTO task ({names}) VALUES ({values})";
    UPDATE_TASK_DEFINITION: TaskDefinition => () = "UPDATE task SET {set} WHERE task_no = ?1";
    UPDATE_TASK: TaskProgress => () = "UPDATE task SET {set} WHERE task_no = ?1";
    UPDATE_TASK_AND_TIMER: (TaskProgress, task::wake_at) => () =
        "UPDATE task SET {set} WHERE task_no = ?1";
    UPDATE_DEPS_LEFT: (task::task_no, task::deps_left) => () =
        "UPDATE task SET {set} WHERE task_no = ?1";
    DELETE_TASK: task::task_no => () = "DELETE FROM task WHERE task_no = ?1";
    DELETE_TASKS: () => () = "DELETE FROM task";

    /// The payload of a task, and the number of its dependencies.
    PAYLOAD: task_body::task_no => (task_body::payload, Computed<u32>) =
        "SELECT {columns}, (SELECT count(*) FROM edge WHERE child = ?1) \
         FROM task_body b WHERE b.task_no = ?1";
    CHECKPOINT: task_body::task_no => Checkpoint =
        "SELECT {columns} FROM task_body b WHERE b.task_no = ?1 AND b.checkpoint_no IS NOT NULL";
    /// The same without the value.
    CHECKPOINT_NO: task_body::task_no => CheckpointNo =
        "SELECT {columns} FROM task_body b WHERE b.task_no = ?1 AND b.checkpoint_no IS NOT NULL";
    /// Results of the tasks in the list, up to a number of bytes.
    RESULTS: (Text, Computed<i64>) => (task_body::task_no, task_body::result) = until!(
        "SELECT value AS no, value AS place FROM json_each(?1)",
        ("task_body", "task_no", "coalesce(octet_length(b.result), 0)"),
        "?2",
        "SELECT {columns} FROM chosen c CROSS JOIN task_body b ON b.task_no = c.no"
    );
    INSERT_BODY: (task_body::task_no, task_body::payload) => () =
        "INSERT INTO task_body ({names}) VALUES ({values})";
    UPDATE_PAYLOAD: (task_body::task_no, task_body::payload) => () =
        "UPDATE task_body SET {set} WHERE task_no = ?1";
    UPDATE_RESULT: Finished<task_body::result> => () =
        "UPDATE task_body SET {set} WHERE task_no = ?1";
    UPDATE_ERROR: Finished<task_body::error> => () =
        "UPDATE task_body SET {set} WHERE task_no = ?1";
    UPDATE_CHECKPOINT: (task_body::task_no, Checkpoint) => () =
        "UPDATE task_body SET {set} WHERE task_no = ?1";
    DELETE_BODY: task_body::task_no => () = "DELETE FROM task_body WHERE task_no = ?1";
    DELETE_BODIES: () => () = "DELETE FROM task_body";

    EDGES: () => EdgeRow = "SELECT {columns} FROM edge e";
    /// The edges to the parents in the list.
    EDGES_TO: Text => EdgeRow =
        "SELECT {columns} FROM edge e WHERE e.parent IN (SELECT value FROM json_each(?1))";
    /// The dependencies of the tasks in the list.
    DEPENDENCIES: Text => DepRow =
        "SELECT {columns} FROM edge e JOIN task t ON t.task_no = e.parent \
         WHERE e.child IN (SELECT value FROM json_each(?1))";
    INSERT_EDGE: EdgeRow => () = "INSERT INTO edge ({names}) VALUES ({values})";
    DELETE_EDGES_OF: edge::child => () = "DELETE FROM edge WHERE child = ?1";
    DELETE_EDGES: () => () = "DELETE FROM edge";

    ATTEMPT: (attempt::task_no, attempt::attempt) => AttemptRow =
        "SELECT {columns} FROM attempt a WHERE a.task_no = ?1 AND a.attempt = ?2";
    /// Attempts that have a slot.
    LIVE_ATTEMPTS: () => AttemptRow =
        "SELECT {columns} FROM graph_slot s JOIN attempt a \
         ON a.task_no = s.task_no AND a.attempt = s.attempt WHERE s.released_seq IS NULL";
    /// Attempts that wait for an executor.
    GRANTED: Computed<Millis> => Granted =
        "SELECT {columns} FROM graph_slot s \
         JOIN attempt a ON a.task_no = s.task_no AND a.attempt = s.attempt \
         JOIN task t ON t.task_no = s.task_no \
         WHERE s.released_seq IS NULL AND a.state = 0 AND a.granted_at <= ?1 ORDER BY a.attempt";
    INSERT_ATTEMPT: AttemptRow => () = "INSERT INTO attempt ({names}) VALUES ({values})";
    UPDATE_ATTEMPT: AttemptProgress => () =
        "UPDATE attempt SET {set} WHERE task_no = ?1 AND attempt = ?2";
    DELETE_ATTEMPT: (attempt::task_no, attempt::attempt) => () =
        "DELETE FROM attempt WHERE task_no = ?1 AND attempt = ?2";
    DELETE_ATTEMPTS_OF: attempt::task_no => () = "DELETE FROM attempt WHERE task_no = ?1";
    DELETE_ATTEMPTS: () => () = "DELETE FROM attempt";

    SLOT: (graph_slot::pool_id, graph_slot::slot_no) => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.pool_id = ?1 AND s.slot_no = ?2";
    LIVE_SLOTS: () => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.released_seq IS NULL";
    LIVE_SLOT_COUNT: () => Computed<u32> =
        "SELECT count(*) FROM graph_slot WHERE released_seq IS NULL";
    SLOTS_OF: graph_slot::pool_id => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.pool_id = ?1";
    RELEASED_SLOTS_OF: graph_slot::pool_id => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.pool_id = ?1 AND s.released_seq IS NOT NULL";
    DUE_SLOTS: (Computed<Millis>, Computed<u32>) => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.wake_at <= ?1 \
         ORDER BY s.pool_id, s.slot_no LIMIT +?2";
    INSERT_SLOT: GraphSlotRow => () = "INSERT INTO graph_slot ({names}) VALUES ({values})";
    UPDATE_SLOT: SlotUse => () = "UPDATE graph_slot SET {set} WHERE pool_id = ?1 AND slot_no = ?2";
    DELETE_SLOT: (graph_slot::pool_id, graph_slot::slot_no) => () =
        "DELETE FROM graph_slot WHERE pool_id = ?1 AND slot_no = ?2";
    DELETE_SLOTS: () => () = "DELETE FROM graph_slot";

    LINKS: () => LinkRow = "SELECT {columns} FROM pool_link";
    PUT_LINK: LinkRow => () =
        "INSERT INTO pool_link ({names}) VALUES ({values}) ON CONFLICT (pool_id) DO UPDATE SET {set}";
    DELETE_LINKS: () => () = "DELETE FROM pool_link";

    EVENTS: Computed<u32> => EventRow =
        events_until!("SELECT seq AS no, seq AS place FROM event ORDER BY seq LIMIT +?1");
    INSERT_EVENT: EventRow => () = "INSERT INTO event ({names}) VALUES ({values})";
    DELETE_EVENTS_TO: event::seq => () = "DELETE FROM event WHERE seq <= ?1";
    DELETE_EVENTS: () => () = "DELETE FROM event";
}

type CheckpointNo = (
    Set<task_body::checkpoint_generation>,
    Set<task_body::checkpoint_no>,
);
type Granted = (
    graph_slot::route,
    task::class,
    task::task_key,
    task::kind,
    attempt::attempt,
    attempt::token_key,
);

/// A list of numbers as JSON, for `json_each`.
fn list(numbers: impl IntoIterator<Item = u32>) -> String {
    let mut text = String::from("[");
    for number in numbers {
        if text.len() > 1 {
            text.push(',');
        }
        text.push_str(&number.to_string());
    }
    text.push(']');
    text
}

fn attempts<C: Connection>(
    db: &C,
    of: &TaskRow,
    numbers: [Option<u32>; 2],
    rows: &mut Rows,
) -> Result<(), Error<C::Error>> {
    let [first, second] = numbers;
    for number in [first, second.filter(|_| second != first)]
        .into_iter()
        .flatten()
    {
        if let Some(found) = ATTEMPT.first(db, (&of.task_no, &number))? {
            rows.slots
                .extend(SLOT.first(db, (&found.pool_id, &found.slot_no))?);
            rows.attempts.push(found);
        }
    }
    Ok(())
}

/// Slots in use and their attempts.
fn live<C: Connection>(db: &C, rows: &mut Rows) -> Result<(), Error<C::Error>> {
    rows.slots.extend(LIVE_SLOTS.read(db, ())?);
    rows.attempts.extend(LIVE_ATTEMPTS.read(db, ())?);
    Ok(())
}

fn dependents<C: Connection>(
    db: &C,
    parents: &str,
    rows: &mut Rows,
) -> Result<(), Error<C::Error>> {
    let found = EDGES_TO.read(db, parents)?;
    if !found.is_empty() {
        rows.tasks.extend(DEPENDENT_TASKS.read(db, parents)?);
        rows.edges.extend(found);
    }
    Ok(())
}

pub(crate) fn load<C: Connection>(db: &C, loads: &[Load]) -> Result<Rows, Error<C::Error>> {
    let mut rows = Rows::default();
    for load in loads {
        load_one(db, load, &mut rows)?;
    }
    Ok(rows)
}

fn load_one<C: Connection>(db: &C, load: &Load, rows: &mut Rows) -> Result<(), Error<C::Error>> {
    match load {
        Load::Graph => {
            rows.graph = GRAPH.first(db, ())?;
            if rows.graph.is_some() {
                rows.links = LINKS.read(db, ())?;
            }
        }
        Load::Revision(revision) => rows.revisions.extend(REVISION.read(db, revision)?),
        Load::Everything => {
            rows.tasks.extend(TASKS.read(db, ())?);
            rows.edges.extend(EDGES.read(db, ())?);
            live(db, rows)?;
        }
        Load::Unfinished => {
            rows.tasks.extend(UNFINISHED_TASKS.read(db, ())?);
            live(db, rows)?;
        }
        Load::Attempt {
            task: key,
            attempt,
            body,
            checkpoint,
            dependents: with_dependents,
        } => {
            let Some(found) = TASK.first(db, key)? else {
                return Ok(());
            };
            attempts(db, &found, [Some(*attempt), found.last_attempt], rows)?;
            let no = found.task_no;
            if *body {
                if let Some((payload, count)) = PAYLOAD.first(db, &no)? {
                    rows.payloads.push((no, payload));
                    rows.dep_counts.push((no, count));
                }
                let saved = CHECKPOINT.first(db, &no)?;
                rows.checkpoints.extend(
                    saved.map(|saved| (no, saved.generation, saved.number, Some(saved.value))),
                );
            } else if *checkpoint {
                let saved = CHECKPOINT_NO.first(db, &no)?;
                rows.checkpoints
                    .extend(saved.map(|(generation, number)| (no, generation, number, None)));
            }
            if *with_dependents {
                dependents(db, &list([no]), rows)?;
            }
            rows.tasks.push(found);
        }
        Load::Dependents(parents) => dependents(db, &list(parents.iter().copied()), rows)?,
        Load::Resolve(tasks) => {
            let tasks = list(tasks.iter().copied());
            rows.deps.extend(DEPENDENCIES.read(db, &tasks)?);
        }
        Load::Results { tasks, bytes } => {
            let tasks = list(tasks.iter().copied());
            let limit = i64::try_from(*bytes).unwrap_or(i64::MAX);
            let found = RESULTS.read(db, (&tasks, &limit))?;
            let stored = found
                .into_iter()
                .filter_map(|(no, result)| Some((no, result?)));
            rows.results.extend(stored);
        }
        Load::Ready { pool, classes } => {
            rows.slots.extend(RELEASED_SLOTS_OF.read(db, pool)?);
            for (class, limit) in classes {
                rows.tasks
                    .extend(READY_TASKS.read(db, (pool, class, limit))?);
            }
        }
        Load::Due { now, limit } => {
            for found in DUE_TASKS.read(db, (now, limit))? {
                let is_active = matches!(found.state, TaskState::Granted | TaskState::Running);
                if is_active {
                    attempts(db, &found, [found.last_attempt, None], rows)?;
                }
                rows.tasks.push(found);
            }
            let slots = DUE_SLOTS.read(db, (now, limit))?;
            for slot in &slots {
                if let (Some(task), Some(attempt)) = (&slot.task_no, &slot.attempt) {
                    rows.attempts.extend(ATTEMPT.first(db, (task, attempt))?);
                }
            }
            rows.slots.extend(slots);
        }
        Load::Reports { pools, cap } => {
            for pool in pools {
                rows.slots.extend(SLOTS_OF.read(db, pool)?);
                for class in READY_CLASSES.read(db, pool)? {
                    let waiting = READY_COUNT.first(db, (pool, &class, cap))?;
                    rows.ready_counts
                        .extend(waiting.map(|count| (pool.clone(), class, count)));
                }
            }
        }
        Load::Counts => rows.state_counts = STATE_COUNTS.read(db, ())?,
        Load::LiveSlots => rows.live_slots = LIVE_SLOT_COUNT.first(db, ())?.unwrap_or(0),
        Load::Events { limit } => rows.events.extend(EVENTS.read(db, limit)?),
    }
    Ok(())
}

pub(crate) fn write<C: Connection>(db: &C, change: &Change) -> Result<(), Error<C::Error>> {
    match change {
        Change::InsertGraph(row) => INSERT_GRAPH.run(db, row),
        Change::UpdateGraph(row) => UPDATE_GRAPH.run(db, row),
        Change::InsertRevision {
            revision,
            request_hash,
            applied_at,
        } => INSERT_REVISION.run(db, (revision, request_hash, applied_at)),
        Change::DeleteTask(no) => {
            DELETE_TASK.run(db, no)?;
            DELETE_BODY.run(db, no)?;
            DELETE_EDGES_OF.run(db, no)?;
            DELETE_ATTEMPTS_OF.run(db, no)
        }
        Change::InsertTask(row, payload) => {
            INSERT_TASK.run(db, row)?;
            INSERT_BODY.run(db, (&row.task_no, payload))
        }
        Change::UpdateTaskSpec(row) => {
            UPDATE_TASK_DEFINITION.run(db, row)?;
            UPDATE_TASK_AND_TIMER.run(db, (row, &row.wake_at))
        }
        Change::SetPayload(no, payload) => UPDATE_PAYLOAD.run(db, (no, payload)),
        // An index is also written if the new value of its column is the old one.
        Change::UpdateTask { row, timer: false } => UPDATE_TASK.run(db, row),
        Change::UpdateTask { row, timer: true } => {
            UPDATE_TASK_AND_TIMER.run(db, (row, &row.wake_at))
        }
        Change::UpdateDepsLeft(no, left) => UPDATE_DEPS_LEFT.run(db, (no, left)),
        Change::DeleteEdges(child) => DELETE_EDGES_OF.run(db, child),
        Change::InsertEdge(row) => INSERT_EDGE.run(db, row),
        Change::SetResult(no, result) => UPDATE_RESULT.run(db, (no, result, None)),
        Change::SetCheckpoint(no, checkpoint) => UPDATE_CHECKPOINT.run(db, (no, checkpoint)),
        Change::SetError(no, error) => UPDATE_ERROR.run(db, (no, error, None)),
        Change::InsertAttempt(row) => INSERT_ATTEMPT.run(db, row),
        Change::UpdateAttempt(row) => UPDATE_ATTEMPT.run(db, row),
        Change::DeleteAttempt(task, attempt) => DELETE_ATTEMPT.run(db, (task, attempt)),
        Change::InsertSlot(row) => INSERT_SLOT.run(db, row),
        Change::UpdateSlot(row) => UPDATE_SLOT.run(db, row),
        Change::DeleteSlot(pool, no) => DELETE_SLOT.run(db, (pool, no)),
        Change::DeleteAllSlots => DELETE_SLOTS.run(db, ()),
        Change::PutLink(row) => PUT_LINK.run(db, row),
        Change::InsertEvent(row) => INSERT_EVENT.run(db, row),
        Change::DeleteEvents(up_to) => DELETE_EVENTS_TO.run(db, up_to),
        Change::Erase => [
            &DELETE_EVENTS,
            &DELETE_LINKS,
            &DELETE_SLOTS,
            &DELETE_ATTEMPTS,
            &DELETE_EDGES,
            &DELETE_BODIES,
            &DELETE_TASKS,
            &DELETE_REVISIONS,
            &DELETE_GRAPH,
        ]
        .into_iter()
        .try_for_each(|delete| delete.run(db, ())),
    }
}

/// The incarnation of the graph, if it has rows.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn incarnation<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    Ok(INCARNATION.first(db, ())?.flatten())
}

/// The incarnation of the graph, if its deletion has begun and it still has rows. The host may have
/// stopped before it [told the catalog](crate::catalog::hide_graph).
///
/// # Errors
///
/// Fails if the statement fails.
pub fn deleting<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    Ok(INCARNATION_IN.first(db, &GraphState::Deleting)?.flatten())
}

/// The incarnation of a graph whose events were being pushed when the host stopped. A host that is
/// the only one can report [`FeedFailed`](stepwell_core::graph::Event::FeedFailed) at once instead
/// of waiting for the timeout.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn interrupted_push<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    Ok(INTERRUPTED_PUSH.first(db, ())?.flatten())
}

pub(crate) fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    Ok(WAKE_AT.first(db, ())?.flatten())
}

/// Attempts that wait for an executor at this time. One that waits for a job outside is not among
/// them before its time has come. A host that keeps its offers in memory calls
/// this after a restart.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn granted<C: Connection>(db: &C, now: Millis) -> Result<Vec<Dispatch>, Error<C::Error>> {
    let Some(row) = GRAPH.first(db, ())? else {
        return Ok(Vec::new());
    };
    let of = GraphRef {
        namespace: row.namespace,
        id: row.graph_id,
        incarnation: row.incarnation,
    };
    let found = GRANTED.read(db, &now)?.into_iter();
    Ok(found
        .map(|(route, class, task, kind, attempt, token_key)| Dispatch {
            graph: of.clone(),
            route,
            class,
            task,
            kind,
            attempt,
            token_key,
        })
        .collect())
}
