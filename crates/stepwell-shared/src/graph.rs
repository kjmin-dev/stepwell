//! Reading and writing the rows of a graph.

use stepwell_core::Name;
use stepwell_core::columns::{
    ATTEMPT, DEP, GRAPH, LINK, Read, Row as _, SLOT, TASK, Value, attempt, bytes, checkpoint, dep,
    edge, event, graph, hash, int, link, name, number, slot, task,
};
use stepwell_core::graph::{Change, Command, Graph, Load, Rows};
use stepwell_core::model::{Checkpoint, Outcome, TaskRow, TaskState};

use crate::batch::{Param, Query, Writes, events_until, until};
use crate::database::Machine;
use crate::driver::Row;
use crate::tables::{
    ATTEMPTS, BODIES, DISPATCHES, EDGES, EVENTS, GRAPHS, LINKS, REVISIONS, SLOTS, TASKS,
};

type Queries<'a> = Vec<Query<'a, Rows>>;

fn ints(numbers: &[u32]) -> Param<'static> {
    Param::Ints(numbers.iter().map(|number| i64::from(*number)).collect())
}

fn texts<'a>(names: impl IntoIterator<Item = &'a Name>) -> Param<'a> {
    Param::Texts(names.into_iter().map(Name::as_str).collect())
}

pub(crate) fn add_task(row: &Row, rows: &mut Rows) -> Read<()> {
    rows.tasks.push(task(row)?);
    Ok(())
}

fn add_edge(row: &Row, rows: &mut Rows) -> Read<()> {
    rows.edges.push(edge(row)?);
    Ok(())
}

/// A left join can find no attempt.
fn add_attempt(row: &Row, rows: &mut Rows) -> Read<()> {
    if row.int(0).is_some() {
        rows.attempts.push(attempt(row)?);
    }
    Ok(())
}

/// A left join can find no slot.
fn add_slot(row: &Row, rows: &mut Rows) -> Read<()> {
    if row.int(1).is_some() {
        rows.slots.push(slot(row)?);
    }
    Ok(())
}

/// Slots in use and their attempts.
fn live(no: i64, queries: &mut Queries<'_>) {
    queries.push(Query::new(
        format!("SELECT {SLOT} FROM graph_slot s WHERE s.graph_no = $1 AND s.released_seq IS NULL"),
        vec![no.into()],
        add_slot,
    ));
    queries.push(Query::new(
        format!(
            "SELECT {ATTEMPT} FROM graph_slot s LEFT JOIN attempt a ON a.graph_no = s.graph_no \
             AND a.task_no = s.task_no AND a.attempt = s.attempt \
             WHERE s.graph_no = $1 AND s.released_seq IS NULL"
        ),
        vec![no.into()],
        add_attempt,
    ));
}

/// Numbers of the tasks with the keys in `$2`. These are subqueries instead of joins, so that the
/// planner cannot start with the wrong table.
const OF: &str = "SELECT task_no FROM task WHERE graph_no = $1 AND task_key = ANY($2)";
/// Numbers of the current attempts of these tasks.
const CURRENT: &str = "SELECT last_attempt FROM task WHERE graph_no = $1 AND task_key = ANY($2)";

/// The tasks and attempts of all `Load::Attempt` in one step share their queries.
#[derive(Default)]
struct Attempts<'a> {
    tasks: Vec<&'a Name>,
    numbers: Vec<u32>,
    bodies: Vec<&'a Name>,
    checkpoints: Vec<&'a Name>,
    parents: Vec<&'a Name>,
}

impl<'a> Attempts<'a> {
    fn queries(&self, no: i64, queries: &mut Queries<'a>) {
        if self.tasks.is_empty() {
            return;
        }
        let names = |names: &[&'a Name]| texts(names.iter().copied());
        queries.push(Query::new(
            format!("SELECT {TASK} FROM task t WHERE t.graph_no = $1 AND t.task_key = ANY($2)"),
            vec![no.into(), names(&self.tasks)],
            add_task,
        ));
        queries.push(Query::new(
            format!(
                "SELECT {ATTEMPT} FROM attempt a WHERE a.graph_no = $1 AND a.task_no IN {{{OF}}} \
                 AND (a.attempt = ANY($3) OR a.attempt IN {{{CURRENT}}})"
            ),
            vec![no.into(), names(&self.tasks), ints(&self.numbers)],
            add_attempt,
        ));
        queries.push(Query::new(
            format!(
                "SELECT {SLOT} FROM graph_slot s WHERE s.graph_no = $1 \
                 AND (s.attempt = ANY($3) OR s.attempt IN {{{CURRENT}}})"
            ),
            vec![no.into(), names(&self.tasks), ints(&self.numbers)],
            add_slot,
        ));
        if !self.bodies.is_empty() {
            queries.push(Query::new(
                format!(
                    "SELECT b.task_no, b.payload, (SELECT count(*) FROM edge e \
                     WHERE e.graph_no = b.graph_no AND e.child = b.task_no), \
                     b.checkpoint, b.checkpoint_generation, b.checkpoint_no \
                     FROM task_body b WHERE b.graph_no = $1 AND b.task_no IN {{{OF}}}"
                ),
                vec![no.into(), names(&self.bodies)],
                |row, rows| {
                    let no = number(row, 0, "task.task_no")?;
                    rows.payloads
                        .push((no, bytes(row, 1, "task_body.payload")?));
                    rows.dep_counts.push((no, number(row, 2, "count")?));
                    if let Some(saved) = checkpoint(row, 3)? {
                        let value = Some(saved.value);
                        rows.checkpoints
                            .push((no, saved.generation, saved.number, value));
                    }
                    Ok(())
                },
            ));
        }
        if !self.checkpoints.is_empty() {
            queries.push(Query::new(
                format!(
                    "SELECT task_no, checkpoint_generation, checkpoint_no FROM task_body \
                     WHERE graph_no = $1 AND task_no IN {{{OF}}} AND checkpoint_no IS NOT NULL"
                ),
                vec![no.into(), names(&self.checkpoints)],
                |row, rows| {
                    let generation = number(row, 1, "task_body.checkpoint_generation")?;
                    let position = number(row, 2, "task_body.checkpoint_no")?;
                    let no = number(row, 0, "task_body.task_no")?;
                    rows.checkpoints.push((no, generation, position, None));
                    Ok(())
                },
            ));
        }
        if !self.parents.is_empty() {
            queries.push(Query::new(
                format!(
                    "SELECT child, parent, satisfied_by FROM edge \
                     WHERE graph_no = $1 AND parent IN {{{OF}}}"
                ),
                vec![no.into(), names(&self.parents)],
                add_edge,
            ));
            queries.push(Query::new(
                format!(
                    "SELECT {TASK} FROM task t WHERE t.graph_no = $1 AND t.task_no IN \
                     {{SELECT child FROM edge WHERE graph_no = $1 AND parent IN {{{OF}}}}}"
                ),
                vec![no.into(), names(&self.parents)],
                add_task,
            ));
        }
    }
}

fn dependents(no: i64, parents: &[u32], queries: &mut Queries<'_>) {
    queries.push(Query::new(
        "SELECT child, parent, satisfied_by FROM edge WHERE graph_no = $1 AND parent = ANY($2)",
        vec![no.into(), ints(parents)],
        add_edge,
    ));
    queries.push(Query::new(
        format!(
            "SELECT {TASK} FROM task t WHERE t.graph_no = $1 AND t.task_no IN \
             {{SELECT child FROM edge WHERE graph_no = $1 AND parent = ANY($2)}}"
        ),
        vec![no.into(), ints(parents)],
        add_task,
    ));
}

fn resolve<'a>(no: i64, tasks: &[u32]) -> Query<'a, Rows> {
    Query::new(
        format!(
            "SELECT {DEP} FROM edge e LEFT JOIN task p ON p.graph_no = e.graph_no \
             AND p.task_no = e.parent WHERE e.graph_no = $1 AND e.child = ANY($2)"
        ),
        vec![no.into(), ints(tasks)],
        |row, rows| {
            rows.deps.push(dep(row)?);
            Ok(())
        },
    )
}

fn results<'a>(no: i64, tasks: &[u32], limit: usize) -> Query<'a, Rows> {
    let sql = until(
        "SELECT task_no AS no, task_no AS place FROM task_body \
         WHERE graph_no = $1 AND task_no = ANY($2)",
        (
            "task_body",
            "task_no",
            "coalesce(octet_length(b.result), 0)",
        ),
        "$3",
        "b.task_no, b.result",
        "LEFT JOIN task_body b ON b.graph_no = $1 AND b.task_no = c.no",
    );
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    Query::new(
        sql,
        vec![no.into(), ints(tasks), limit.into()],
        |row, rows| {
            if let Some(result) = row.blob(1) {
                rows.results
                    .push((number(row, 0, "task_body.task_no")?, result));
            }
            Ok(())
        },
    )
}

fn due(no: i64, now: i64, limit: u32, queries: &mut Queries<'_>) {
    let params = || vec![no.into(), now.into(), limit.into()];
    let active = "FROM (SELECT task_no, state, last_attempt FROM task WHERE graph_no = $1 \
         AND wake_at IS NOT NULL AND wake_at <= $2 ORDER BY wake_at, task_no LIMIT $3) d \
         LEFT JOIN attempt a ON a.graph_no = $1 AND a.task_no = d.task_no \
         AND a.attempt = d.last_attempt";
    queries.push(Query::new(
        format!(
            "SELECT {TASK} FROM task t WHERE t.graph_no = $1 AND t.wake_at IS NOT NULL \
             AND t.wake_at <= $2 ORDER BY t.wake_at, t.task_no LIMIT $3"
        ),
        params(),
        add_task,
    ));
    queries.push(Query::new(
        format!("SELECT {ATTEMPT} {active} WHERE d.state IN (2, 3)"),
        params(),
        add_attempt,
    ));
    queries.push(Query::new(
        format!(
            "SELECT {SLOT} {active} LEFT JOIN graph_slot s ON s.graph_no = $1 \
             AND s.pool_id = a.pool_id AND s.slot_no = a.slot_no WHERE d.state IN (2, 3)"
        ),
        params(),
        add_slot,
    ));
    queries.push(Query::new(
        format!(
            "SELECT {SLOT} FROM graph_slot s WHERE s.graph_no = $1 AND s.wake_at <= $2 \
             ORDER BY s.pool_id, s.slot_no LIMIT $3"
        ),
        params(),
        add_slot,
    ));
    queries.push(Query::new(
        format!(
            "SELECT {ATTEMPT} FROM (SELECT task_no, attempt FROM graph_slot WHERE graph_no = $1 \
             AND wake_at <= $2 ORDER BY pool_id, slot_no LIMIT $3) d \
             LEFT JOIN attempt a ON a.graph_no = $1 AND a.task_no = d.task_no \
             AND a.attempt = d.attempt"
        ),
        params(),
        add_attempt,
    ));
}

/// Counts at most `$3` ready tasks in each class.
fn ready_counts() -> String {
    use std::fmt::Write;
    let mut sql = String::from("SELECT $2");
    for class in 0..10 {
        let _ = write!(
            sql,
            ", (SELECT count(*) FROM (SELECT 1 AS one FROM task WHERE graph_no = $1 \
             AND state = 1 AND pool_id = $2 AND class = {class} LIMIT $3) c{class})"
        );
    }
    sql
}

pub(crate) const COUNTS: &str =
    "SELECT state, count(*) FROM task WHERE graph_no = $1 GROUP BY state";

pub(crate) fn state_count(row: &Row) -> Read<(TaskState, u32)> {
    let state = TaskState::from_code(int(row, 0, "task.state")?).ok_or("task.state")?;
    Ok((state, number(row, 1, "count")?))
}

fn hash_value(hash: Option<&stepwell_core::hash::Hash>) -> Value<'_> {
    hash.map(|hash| hash.as_bytes().as_slice()).into()
}

/// The timer comes last, because it is left out if it has not changed.
const TASK_STATE: &[&str] = &[
    "task_no",
    "generation",
    "state",
    "deps_left",
    "tries",
    "attempts",
    "last_attempt",
    "ready_at",
    "inputs_hash",
    "result_hash",
    "result_digest",
    "wake_at",
];

const FINISHED_WITH_RESULT: [&str; 5] = [
    "task_no",
    "result",
    "checkpoint",
    "checkpoint_generation",
    "checkpoint_no",
];
const FINISHED_WITH_ERROR: [&str; 5] = [
    "task_no",
    "error",
    "checkpoint",
    "checkpoint_generation",
    "checkpoint_no",
];

/// Values for the columns above. A finished task does not need its checkpoint any more.
fn finished(no: u32, outcome: Value<'_>) -> Vec<Value<'_>> {
    vec![no.into(), outcome, Value::Null, Value::Null, Value::Null]
}

fn update_task<'a>(row: &'a TaskRow, timer: bool, writes: &mut Writes<'a>) {
    let mut values = vec![
        row.task_no.into(),
        row.generation.into(),
        row.state.code().into(),
        row.deps_left.into(),
        row.tries.into(),
        row.attempts.into(),
        row.last_attempt.into(),
        row.ready_at.into(),
        hash_value(row.inputs_hash.as_ref()),
        hash_value(row.result_hash.as_ref()),
        hash_value(row.result_digest.as_ref()),
    ];
    if timer {
        values.push(row.wake_at.into());
    }
    writes.update(&TASKS, &TASK_STATE[..values.len()], values);
}

impl Machine for Graph {
    const PARENT: &'static crate::tables::Table = &GRAPHS;

    const WAKE: &'static str = "UPDATE graph SET wake_at = (SELECT min(at) FROM ( \
        SELECT min(wake_at) AS at FROM task WHERE graph_no = $1 AND wake_at IS NOT NULL \
        UNION ALL SELECT min(wake_at) FROM graph_slot WHERE graph_no = $1 \
        UNION ALL SELECT min(wake_at) FROM pool_link WHERE graph_no = $1) w) \
        WHERE graph_no = $1";

    // MySQL cannot read the updated table in a subquery, so the columns of the row itself come
    // afterwards.
    const WAKE_SELF: &'static str = "UPDATE graph SET wake_at = nullif(least( \
        coalesce(wake_at, 9223372036854775807), coalesce(feed_wake_at, 9223372036854775807), \
        CASE WHEN state IN (1, 2) AND acked_seq = next_seq - 1 THEN settled_at + retain_ms \
        ELSE 9223372036854775807 END), 9223372036854775807) WHERE graph_no = $1";

    #[allow(clippy::too_many_lines, reason = "one arm for each kind of load")]
    fn queries(no: i64, loads: &[Load]) -> Queries<'_> {
        let mut queries: Queries<'_> = Vec::new();
        let mut attempts = Attempts::default();
        for load in loads {
            match load {
                Load::Graph => {
                    queries.push(Query::new(
                        format!("SELECT {GRAPH} FROM graph WHERE graph_no = $1"),
                        vec![no.into()],
                        |row, rows| {
                            rows.graph = Some(graph(row)?);
                            Ok(())
                        },
                    ));
                    queries.push(Query::new(
                        format!("SELECT {LINK} FROM pool_link WHERE graph_no = $1"),
                        vec![no.into()],
                        |row, rows| {
                            rows.links.push(link(row)?);
                            Ok(())
                        },
                    ));
                }
                Load::Revision(revision) => queries.push(Query::new(
                    "SELECT revision, request_hash FROM revision \
                     WHERE graph_no = $1 AND revision = $2",
                    vec![no.into(), (*revision).into()],
                    |row, rows| {
                        let hash = hash(row, 1, "revision.request_hash")?;
                        rows.revisions
                            .push((number(row, 0, "revision.revision")?, hash));
                        Ok(())
                    },
                )),
                Load::Everything => {
                    queries.push(Query::new(
                        format!("SELECT {TASK} FROM task t WHERE t.graph_no = $1"),
                        vec![no.into()],
                        add_task,
                    ));
                    queries.push(Query::new(
                        "SELECT child, parent, satisfied_by FROM edge WHERE graph_no = $1",
                        vec![no.into()],
                        add_edge,
                    ));
                    live(no, &mut queries);
                }
                Load::Unfinished => {
                    queries.push(Query::new(
                        format!("SELECT {TASK} FROM task t WHERE t.graph_no = $1 AND t.state < 5"),
                        vec![no.into()],
                        add_task,
                    ));
                    live(no, &mut queries);
                }
                Load::Attempt {
                    task,
                    attempt,
                    body,
                    checkpoint,
                    dependents,
                } => {
                    attempts.tasks.push(task);
                    attempts.numbers.push(*attempt);
                    if *body {
                        attempts.bodies.push(task);
                    }
                    if *checkpoint {
                        attempts.checkpoints.push(task);
                    }
                    if *dependents {
                        attempts.parents.push(task);
                    }
                }
                Load::Dependents(parents) => dependents(no, parents, &mut queries),
                Load::Resolve(tasks) => queries.push(resolve(no, tasks)),
                Load::Results { tasks, bytes } => queries.push(results(no, tasks, *bytes)),
                Load::Ready { pool, classes } => {
                    queries.push(Query::new(
                        format!(
                            "SELECT {SLOT} FROM graph_slot s WHERE s.graph_no = $1 \
                             AND s.pool_id = $2 AND s.released_seq IS NOT NULL"
                        ),
                        vec![no.into(), pool.as_str().into()],
                        add_slot,
                    ));
                    for (class, limit) in classes {
                        queries.push(Query::new(
                            format!(
                                "SELECT {TASK} FROM task t WHERE t.graph_no = $1 AND t.state = 1 \
                                 AND t.pool_id = $2 AND t.class = $3 ORDER BY t.task_no LIMIT $4"
                            ),
                            vec![
                                no.into(),
                                pool.as_str().into(),
                                (*class).into(),
                                (*limit).into(),
                            ],
                            add_task,
                        ));
                    }
                }
                Load::Due { now, limit } => due(no, *now, *limit, &mut queries),
                Load::Reports { pools, cap } => {
                    if pools.is_empty() {
                        continue;
                    }
                    queries.push(Query::new(
                        format!(
                            "SELECT {SLOT} FROM graph_slot s \
                             WHERE s.graph_no = $1 AND s.pool_id = ANY($2)"
                        ),
                        vec![no.into(), texts(pools)],
                        add_slot,
                    ));
                    for pool in pools {
                        queries.push(Query::new(
                            ready_counts(),
                            vec![no.into(), pool.as_str().into(), (*cap).into()],
                            |row, rows| {
                                let pool = name(row, 0, "task.pool_id")?;
                                for of in 0..10u8 {
                                    let count = number(row, usize::from(of) + 1, "count")?;
                                    if count > 0 {
                                        rows.ready_counts.push((pool.clone(), of, count));
                                    }
                                }
                                Ok(())
                            },
                        ));
                    }
                }
                Load::Counts => queries.push(Query::new(COUNTS, vec![no.into()], |row, rows| {
                    rows.state_counts.push(state_count(row)?);
                    Ok(())
                })),
                Load::LiveSlots => queries.push(Query::new(
                    "SELECT count(*) FROM graph_slot WHERE graph_no = $1 AND released_seq IS NULL",
                    vec![no.into()],
                    |row, rows| {
                        rows.live_slots = number(row, 0, "count")?;
                        Ok(())
                    },
                )),
                Load::Events { limit } => queries.push(Query::new(
                    events_until(
                        "SELECT seq AS no, seq AS place FROM event WHERE graph_no = $1 \
                         ORDER BY seq LIMIT $2",
                    ),
                    vec![no.into(), (*limit).into()],
                    |row, rows| {
                        rows.events.push(event(row)?);
                        Ok(())
                    },
                )),
            }
        }
        attempts.queries(no, &mut queries);
        queries
    }

    fn inserted(change: &Change) -> Option<Vec<Value<'_>>> {
        let Change::InsertGraph(row) = change else {
            return None;
        };
        Some(vec![
            row.namespace.as_str().into(),
            row.graph_id.as_str().into(),
            row.incarnation.into(),
            row.owner.as_str().into(),
            row.sink.as_deref().into(),
            row.state.code().into(),
            row.revision.into(),
            row.open_tasks.into(),
            row.next_task.into(),
            row.next_attempt.into(),
            row.next_seq.into(),
            row.acked_seq.into(),
            row.feed_tries.into(),
            row.feed_wake_at.into(),
            row.created_at.into(),
            row.settled_at.into(),
            row.retain_ms.into(),
        ])
    }

    fn is_erase(change: &Change) -> bool {
        matches!(change, Change::Erase)
    }

    #[allow(clippy::too_many_lines, reason = "one arm for each kind of change")]
    fn write<'a>(change: &'a Change, writes: &mut Writes<'a>) {
        match change {
            // The caller handles it because it creates the number of the graph.
            Change::InsertGraph(_) => {}
            Change::UpdateGraph(row) => writes.update(
                &GRAPHS,
                &[
                    "incarnation",
                    "state",
                    "revision",
                    "open_tasks",
                    "next_task",
                    "next_attempt",
                    "next_seq",
                    "acked_seq",
                    "feed_tries",
                    "feed_wake_at",
                    "settled_at",
                ],
                vec![
                    row.incarnation.into(),
                    row.state.code().into(),
                    row.revision.into(),
                    row.open_tasks.into(),
                    row.next_task.into(),
                    row.next_attempt.into(),
                    row.next_seq.into(),
                    row.acked_seq.into(),
                    row.feed_tries.into(),
                    row.feed_wake_at.into(),
                    row.settled_at.into(),
                ],
            ),
            Change::InsertRevision {
                revision,
                request_hash,
                applied_at,
            } => writes.insert(
                &REVISIONS,
                vec![
                    (*revision).into(),
                    request_hash.as_bytes().as_slice().into(),
                    (*applied_at).into(),
                ],
            ),
            Change::DeleteTask(no) => {
                for table in [&TASKS, &BODIES, &EDGES, &ATTEMPTS] {
                    writes.delete(table, vec![(*no).into()]);
                }
            }
            Change::InsertTask(row, payload) => {
                writes.insert(
                    &TASKS,
                    vec![
                        row.task_no.into(),
                        row.task_key.as_str().into(),
                        row.kind.as_str().into(),
                        row.pool_id.as_str().into(),
                        row.class.into(),
                        row.max_tries.into(),
                        row.max_attempts.into(),
                        row.spec_hash.as_bytes().as_slice().into(),
                        row.generation.into(),
                        row.state.code().into(),
                        row.deps_left.into(),
                        row.tries.into(),
                        row.attempts.into(),
                        row.last_attempt.into(),
                        row.ready_at.into(),
                        row.wake_at.into(),
                        hash_value(row.inputs_hash.as_ref()),
                        hash_value(row.result_hash.as_ref()),
                        hash_value(row.result_digest.as_ref()),
                    ],
                );
                writes.insert(&BODIES, vec![row.task_no.into(), (&**payload).into()]);
            }
            Change::UpdateTaskSpec(row) => {
                writes.update(
                    &TASKS,
                    &[
                        "task_no",
                        "kind",
                        "pool_id",
                        "class",
                        "max_tries",
                        "max_attempts",
                        "spec_hash",
                    ],
                    vec![
                        row.task_no.into(),
                        row.kind.as_str().into(),
                        row.pool_id.as_str().into(),
                        row.class.into(),
                        row.max_tries.into(),
                        row.max_attempts.into(),
                        row.spec_hash.as_bytes().as_slice().into(),
                    ],
                );
                update_task(row, true, writes);
            }
            Change::SetPayload(no, payload) => {
                let row = vec![(*no).into(), (&**payload).into()];
                writes.update(&BODIES, &["task_no", "payload"], row);
            }
            Change::UpdateTask { row, timer } => update_task(row, *timer, writes),
            Change::UpdateDepsLeft(no, left) => {
                writes.update(
                    &TASKS,
                    &["task_no", "deps_left"],
                    vec![(*no).into(), (*left).into()],
                );
            }
            Change::DeleteEdges(child) => writes.delete(&EDGES, vec![(*child).into()]),
            Change::InsertEdge(row) => writes.insert(
                &EDGES,
                vec![row.child.into(), row.parent.into(), row.on.code().into()],
            ),
            Change::SetResult(no, result) => {
                let row = finished(*no, (&**result).into());
                writes.update(&BODIES, &FINISHED_WITH_RESULT, row);
            }
            Change::SetCheckpoint(no, checkpoint) => {
                let Checkpoint {
                    generation,
                    number,
                    value,
                } = checkpoint;
                let row = vec![
                    (*no).into(),
                    (&**value).into(),
                    (*generation).into(),
                    (*number).into(),
                ];
                let columns = &[
                    "task_no",
                    "checkpoint",
                    "checkpoint_generation",
                    "checkpoint_no",
                ];
                writes.update(&BODIES, columns, row);
            }
            Change::SetError(no, error) => {
                let row = finished(*no, (&**error).into());
                writes.update(&BODIES, &FINISHED_WITH_ERROR, row);
            }
            Change::InsertAttempt(row) => writes.insert(
                &ATTEMPTS,
                vec![
                    row.task_no.into(),
                    row.attempt.into(),
                    row.generation.into(),
                    row.state.code().into(),
                    row.token_key.into(),
                    row.pool_id.as_str().into(),
                    row.slot_no.into(),
                    row.executor.as_deref().into(),
                    row.granted_at.into(),
                    row.started_at.into(),
                    row.lease_until.into(),
                    row.deadline.into(),
                    row.ended_at.into(),
                    row.error_class.map(Outcome::code).into(),
                    i64::from(row.woken).into(),
                ],
            ),
            Change::UpdateAttempt(row) => writes.update(
                &ATTEMPTS,
                &[
                    "task_no",
                    "attempt",
                    "state",
                    "executor",
                    "granted_at",
                    "started_at",
                    "lease_until",
                    "deadline",
                    "ended_at",
                    "error_class",
                    "woken",
                ],
                vec![
                    row.task_no.into(),
                    row.attempt.into(),
                    row.state.code().into(),
                    row.executor.as_deref().into(),
                    row.granted_at.into(),
                    row.started_at.into(),
                    row.lease_until.into(),
                    row.deadline.into(),
                    row.ended_at.into(),
                    row.error_class.map(Outcome::code).into(),
                    i64::from(row.woken).into(),
                ],
            ),
            Change::DeleteAttempt(task, attempt) => {
                writes.delete(&ATTEMPTS, vec![(*task).into(), (*attempt).into()]);
            }
            Change::InsertSlot(row) => writes.insert(
                &SLOTS,
                vec![
                    row.pool_id.as_str().into(),
                    row.slot_no.into(),
                    row.task_no.into(),
                    row.attempt.into(),
                    row.route.as_str().into(),
                    row.max_attempt_ms.into(),
                    row.wake_at.into(),
                    row.outcome.map(Outcome::code).into(),
                    row.released_seq.into(),
                ],
            ),
            Change::UpdateSlot(row) => writes.update(
                &SLOTS,
                &[
                    "pool_id",
                    "slot_no",
                    "attempt",
                    "wake_at",
                    "outcome",
                    "released_seq",
                ],
                vec![
                    row.pool_id.as_str().into(),
                    row.slot_no.into(),
                    row.attempt.into(),
                    row.wake_at.into(),
                    row.outcome.map(Outcome::code).into(),
                    row.released_seq.into(),
                ],
            ),
            Change::DeleteSlot(pool, no) => {
                writes.delete(&SLOTS, vec![pool.as_str().into(), (*no).into()]);
            }
            Change::DeleteAllSlots => {
                writes.other(
                    &SLOTS,
                    "DELETE FROM graph_slot WHERE graph_no = $1".into(),
                    vec![],
                );
                // Offers of lost attempts are pointless after a restore.
                let sql = "DELETE FROM dispatch WHERE graph_no = $1";
                writes.other(&DISPATCHES, sql.into(), vec![]);
            }
            Change::PutLink(row) => writes.upsert(
                &LINKS,
                vec![
                    row.pool_id.as_str().into(),
                    row.seq.into(),
                    row.acked_seq.into(),
                    row.last_slot.into(),
                    row.wake_at.into(),
                ],
            ),
            Change::InsertEvent(row) => writes.insert(
                &EVENTS,
                vec![
                    row.seq.into(),
                    row.recorded_at.into(),
                    (&*row.kind).into(),
                    row.task_key.as_deref().into(),
                    row.generation.into(),
                    (&*row.body).into(),
                ],
            ),
            Change::DeleteEvents(up_to) => writes.other(
                &EVENTS,
                "DELETE FROM event WHERE graph_no = $1 AND seq <= $2".into(),
                vec![(*up_to).into()],
            ),
            Change::Erase => {
                for table in [
                    &DISPATCHES,
                    &EVENTS,
                    &LINKS,
                    &SLOTS,
                    &ATTEMPTS,
                    &EDGES,
                    &BODIES,
                    &TASKS,
                    &REVISIONS,
                    &GRAPHS,
                ] {
                    let sql = format!("DELETE FROM {} WHERE graph_no = $1", table.name);
                    writes.other(table, sql, vec![]);
                }
            }
        }
    }

    fn write_command<'a>(command: &'a Command, now: i64, writes: &mut Writes<'a>) {
        match command {
            // If the row exists, an executor may have claimed it a moment ago.
            Command::Dispatch(offer) => writes.insert_new(
                &DISPATCHES,
                vec![
                    offer.attempt.into(),
                    offer.graph.namespace.as_str().into(),
                    offer.route.as_str().into(),
                    offer.class.into(),
                    offer.graph.id.as_str().into(),
                    offer.graph.incarnation.into(),
                    offer.task.as_str().into(),
                    offer.kind.as_str().into(),
                    offer.token_key.into(),
                    0u32.into(),
                    now.into(),
                ],
            ),
            Command::Undispatch { attempt, .. } => {
                writes.delete(&DISPATCHES, vec![(*attempt).into()]);
            }
            Command::SendReport(_) | Command::SendGone(_) | Command::PushEvents { .. } => {}
        }
    }
}
