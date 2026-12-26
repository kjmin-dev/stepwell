//! Loading and writing the rows of a graph.

use stepwell_core::graph::{Change, Dispatch, Load, Rows};
use stepwell_core::message::GraphRef;
use stepwell_core::model::{GraphSlotRow, GraphState, Outcome, TaskRow, TaskState};
use stepwell_core::{Bytes, Millis, Name};

use crate::rows::{
    ATTEMPT, DEP, GRAPH, LINK, SLOT, TASK, attempt, bytes, class, dep, edge, event, events_until,
    graph, hash, int, link, name, number, read, read_int, slot, task, until,
};
use crate::{Connection, Error, Value};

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
    let sql = format!("SELECT {ATTEMPT} FROM attempt a WHERE a.task_no = ?1 AND a.attempt = ?2");
    let [first, second] = numbers;
    for number in [first, second.filter(|_| second != first)]
        .into_iter()
        .flatten()
    {
        for found in read(db, &sql, &[of.task_no.into(), number.into()], attempt)? {
            let sql =
                format!("SELECT {SLOT} FROM graph_slot s WHERE s.pool_id = ?1 AND s.slot_no = ?2");
            let key = [found.pool_id.as_str().into(), found.slot_no.into()];
            rows.slots.extend(read(db, &sql, &key, slot)?);
            rows.attempts.push(found);
        }
    }
    Ok(())
}

/// Slots in use and their attempts.
fn live<C: Connection>(db: &C, rows: &mut Rows) -> Result<(), Error<C::Error>> {
    let sql = format!("SELECT {SLOT} FROM graph_slot s WHERE s.released_seq IS NULL");
    rows.slots.extend(read(db, &sql, &[], slot)?);
    let sql = format!(
        "SELECT {ATTEMPT} FROM graph_slot s JOIN attempt a \
         ON a.task_no = s.task_no AND a.attempt = s.attempt WHERE s.released_seq IS NULL"
    );
    rows.attempts.extend(read(db, &sql, &[], attempt)?);
    Ok(())
}

fn dependents<C: Connection>(
    db: &C,
    parents: &str,
    rows: &mut Rows,
) -> Result<(), Error<C::Error>> {
    let edges = "SELECT child, parent, satisfied_by FROM edge \
                 WHERE parent IN (SELECT value FROM json_each(?1))";
    let found = read(db, edges, &[parents.into()], edge)?;
    let tasks = format!(
        "SELECT {TASK} FROM task t WHERE t.task_no IN \
         (SELECT child FROM edge WHERE parent IN (SELECT value FROM json_each(?1)))"
    );
    if !found.is_empty() {
        rows.tasks
            .extend(read(db, &tasks, &[parents.into()], task)?);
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

#[allow(clippy::too_many_lines, reason = "one arm for each kind of load")]
fn load_one<C: Connection>(db: &C, load: &Load, rows: &mut Rows) -> Result<(), Error<C::Error>> {
    match load {
        Load::Graph => {
            rows.graph = read(db, &format!("SELECT {GRAPH} FROM graph"), &[], graph)?.pop();
            if rows.graph.is_some() {
                rows.links = read(db, &format!("SELECT {LINK} FROM pool_link"), &[], link)?;
            }
        }
        Load::Revision(revision) => {
            let sql = "SELECT revision, request_hash FROM revision WHERE revision = ?1";
            rows.revisions
                .extend(read(db, sql, &[(*revision).into()], |row| {
                    Ok((
                        number(row, 0, "revision.revision")?,
                        hash(row, 1, "revision.request_hash")?,
                    ))
                })?);
        }
        Load::Everything => {
            rows.tasks
                .extend(read(db, &format!("SELECT {TASK} FROM task t"), &[], task)?);
            rows.edges.extend(read(
                db,
                "SELECT child, parent, satisfied_by FROM edge",
                &[],
                edge,
            )?);
            live(db, rows)?;
        }
        Load::Unfinished => {
            let sql = format!("SELECT {TASK} FROM task t WHERE t.state < 5");
            rows.tasks.extend(read(db, &sql, &[], task)?);
            live(db, rows)?;
        }
        Load::Attempt {
            task: key,
            attempt,
            body,
            checkpoint,
            dependents: with_dependents,
        } => {
            let sql = format!("SELECT {TASK} FROM task t WHERE t.task_key = ?1");
            let Some(found) = read(db, &sql, &[key.as_str().into()], task)?.pop() else {
                return Ok(());
            };
            attempts(db, &found, [Some(*attempt), found.last_attempt], rows)?;
            let no = found.task_no;
            if *body {
                let sql = "SELECT payload, (SELECT count(*) FROM edge WHERE child = ?1) \
                           FROM task_body WHERE task_no = ?1";
                for (payload, count) in read(db, sql, &[no.into()], |row| {
                    Ok((
                        bytes(row, 0, "task_body.payload")?,
                        number(row, 1, "count")?,
                    ))
                })? {
                    rows.payloads.push((no, payload));
                    rows.dep_counts.push((no, count));
                }
            }
            if *body || *checkpoint {
                let value = if *body { "checkpoint" } else { "NULL" };
                let sql = format!(
                    "SELECT checkpoint_generation, checkpoint_no, {value} FROM task_body \
                     WHERE task_no = ?1 AND checkpoint_no IS NOT NULL"
                );
                rows.checkpoints.extend(read(db, &sql, &[no.into()], |row| {
                    let generation = number(row, 0, "task_body.checkpoint_generation")?;
                    let position = number(row, 1, "task_body.checkpoint_no")?;
                    Ok((no, generation, position, row.blob(2)))
                })?);
            }
            if *with_dependents {
                dependents(db, &list([no]), rows)?;
            }
            rows.tasks.push(found);
        }
        Load::Dependents(parents) => dependents(db, &list(parents.iter().copied()), rows)?,
        Load::Resolve(tasks) => {
            let sql = format!(
                "SELECT {DEP} FROM edge e JOIN task p ON p.task_no = e.parent \
                 WHERE e.child IN (SELECT value FROM json_each(?1))"
            );
            let tasks = list(tasks.iter().copied());
            rows.deps
                .extend(read(db, &sql, &[tasks.as_str().into()], dep)?);
        }
        Load::Results { tasks, bytes } => {
            let sql = until(
                "SELECT value AS no, value AS place FROM json_each(?1)",
                (
                    "task_body",
                    "task_no",
                    "coalesce(octet_length(b.result), 0)",
                ),
                "?2",
                "SELECT b.task_no, b.result FROM chosen c \
                 CROSS JOIN task_body b ON b.task_no = c.no",
            );
            let tasks = list(tasks.iter().copied());
            let limit = i64::try_from(*bytes).unwrap_or(i64::MAX);
            let found = read(db, &sql, &[tasks.as_str().into(), limit.into()], |row| {
                Ok((number(row, 0, "task_body.task_no")?, row.blob(1)))
            })?;
            let stored = |(no, result): (u32, Option<Bytes>)| result.map(|result| (no, result));
            rows.results.extend(found.into_iter().filter_map(stored));
        }
        Load::Ready { pool, classes } => {
            let sql = format!(
                "SELECT {SLOT} FROM graph_slot s \
                 WHERE s.pool_id = ?1 AND s.released_seq IS NOT NULL"
            );
            rows.slots
                .extend(read(db, &sql, &[pool.as_str().into()], slot)?);
            let sql = format!(
                "SELECT {TASK} FROM task t WHERE t.state = 1 AND t.pool_id = ?1 AND t.class = ?2 \
                 ORDER BY t.task_no LIMIT ?3"
            );
            for (class, limit) in classes {
                let params = [pool.as_str().into(), (*class).into(), (*limit).into()];
                rows.tasks.extend(read(db, &sql, &params, task)?);
            }
        }
        Load::Due { now, limit } => {
            let params = [(*now).into(), (*limit).into()];
            let sql = format!(
                "SELECT {TASK} FROM task t WHERE t.wake_at IS NOT NULL AND t.wake_at <= ?1 \
                 ORDER BY t.wake_at, t.task_no LIMIT ?2"
            );
            for found in read(db, &sql, &params, task)? {
                let is_active = matches!(found.state, TaskState::Granted | TaskState::Running);
                if is_active {
                    attempts(db, &found, [found.last_attempt, None], rows)?;
                }
                rows.tasks.push(found);
            }
            let sql = format!(
                "SELECT {SLOT} FROM graph_slot s WHERE s.wake_at <= ?1 \
                 ORDER BY s.pool_id, s.slot_no LIMIT ?2"
            );
            let slots: Vec<GraphSlotRow> = read(db, &sql, &params, slot)?;
            let sql =
                format!("SELECT {ATTEMPT} FROM attempt a WHERE a.task_no = ?1 AND a.attempt = ?2");
            for slot in &slots {
                let params = [slot.task_no.into(), slot.attempt.into()];
                rows.attempts.extend(read(db, &sql, &params, attempt)?);
            }
            rows.slots.extend(slots);
        }
        Load::Reports { pools, cap } => {
            let slots = format!("SELECT {SLOT} FROM graph_slot s WHERE s.pool_id = ?1");
            // This jumps from one class to the next. DISTINCT would read every ready task.
            let classes = "WITH RECURSIVE found(class) AS ( \
                           SELECT min(class) FROM task WHERE state = 1 AND pool_id = ?1 \
                           UNION ALL SELECT (SELECT min(t.class) FROM task t \
                             WHERE t.state = 1 AND t.pool_id = ?1 AND t.class > found.class) \
                           FROM found WHERE found.class IS NOT NULL) \
                           SELECT class FROM found WHERE class IS NOT NULL";
            let count = "SELECT count(*) FROM (SELECT 1 FROM task \
                         WHERE state = 1 AND pool_id = ?1 AND class = ?2 LIMIT ?3)";
            for pool in pools {
                rows.slots
                    .extend(read(db, &slots, &[pool.as_str().into()], slot)?);
                for of in read(db, classes, &[pool.as_str().into()], |row| class(row, 0))? {
                    let params = [pool.as_str().into(), of.into(), (*cap).into()];
                    let waiting = read(db, count, &params, |row| number(row, 0, "count"))?;
                    let waiting = waiting.into_iter().map(|count| (pool.clone(), of, count));
                    rows.ready_counts.extend(waiting);
                }
            }
        }
        Load::Counts => rows.state_counts = counts(db)?,
        Load::LiveSlots => {
            let sql = "SELECT count(*) FROM graph_slot WHERE released_seq IS NULL";
            rows.live_slots = read(db, sql, &[], |row| number(row, 0, "count"))?
                .pop()
                .unwrap_or(0);
        }
        Load::Events { limit } => {
            let sql =
                events_until("SELECT seq AS no, seq AS place FROM event ORDER BY seq LIMIT ?1");
            rows.events
                .extend(read(db, &sql, &[(*limit).into()], event)?);
        }
    }
    Ok(())
}

pub(crate) fn counts<C: Connection>(db: &C) -> Result<Vec<(TaskState, u32)>, Error<C::Error>> {
    read(
        db,
        "SELECT state, count(*) FROM task GROUP BY state",
        &[],
        |row| {
            let state = TaskState::from_code(int(row, 0, "task.state")?).ok_or("task.state")?;
            Ok((state, number(row, 1, "count")?))
        },
    )
}

#[allow(clippy::too_many_lines, reason = "one arm for each kind of change")]
pub(crate) fn write<C: Connection>(db: &C, change: &Change) -> Result<(), Error<C::Error>> {
    let run = |sql: &str, params: &[Value<'_>]| Ok(db.execute(sql, params)?);
    match change {
        Change::InsertGraph(row) => run(
            "INSERT INTO graph (id, namespace, graph_id, incarnation, owner, sink, state, \
             revision, open_tasks, next_task, next_attempt, next_seq, acked_seq, feed_tries, \
             feed_wake_at, created_at, settled_at, retain_ms) \
             VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            &[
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
            ],
        ),
        Change::UpdateGraph(row) => run(
            "UPDATE graph SET incarnation = ?1, state = ?2, revision = ?3, open_tasks = ?4, \
             next_task = ?5, next_attempt = ?6, next_seq = ?7, acked_seq = ?8, feed_tries = ?9, \
             feed_wake_at = ?10, settled_at = ?11",
            &[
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
        } => run(
            "INSERT INTO revision (revision, request_hash, applied_at) VALUES (?1, ?2, ?3)",
            &[
                (*revision).into(),
                request_hash.as_bytes().as_slice().into(),
                (*applied_at).into(),
            ],
        ),
        Change::DeleteTask(no) => {
            for sql in [
                "DELETE FROM task WHERE task_no = ?1",
                "DELETE FROM task_body WHERE task_no = ?1",
                "DELETE FROM edge WHERE child = ?1",
                "DELETE FROM attempt WHERE task_no = ?1",
            ] {
                run(sql, &[(*no).into()])?;
            }
            Ok(())
        }
        Change::InsertTask(row, payload) => {
            run(
                "INSERT INTO task (task_no, task_key, kind, pool_id, class, max_tries, \
                 max_attempts, spec_hash, generation, state, deps_left, tries, attempts, \
                 last_attempt, ready_at, wake_at, \
                 inputs_hash, result_hash, result_digest) VALUES \
                 (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, \
                 ?19)",
                &[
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
                    row.inputs_hash
                        .as_ref()
                        .map(|hash| hash.as_bytes().as_slice())
                        .into(),
                    row.result_hash
                        .as_ref()
                        .map(|hash| hash.as_bytes().as_slice())
                        .into(),
                    row.result_digest
                        .as_ref()
                        .map(|hash| hash.as_bytes().as_slice())
                        .into(),
                ],
            )?;
            run(
                "INSERT INTO task_body (task_no, payload) VALUES (?1, ?2)",
                &[row.task_no.into(), (&**payload).into()],
            )
        }
        Change::UpdateTaskSpec(row) => {
            run(
                "UPDATE task SET kind = ?2, pool_id = ?3, class = ?4, max_tries = ?5, \
                 max_attempts = ?6, spec_hash = ?7 WHERE task_no = ?1",
                &[
                    row.task_no.into(),
                    row.kind.as_str().into(),
                    row.pool_id.as_str().into(),
                    row.class.into(),
                    row.max_tries.into(),
                    row.max_attempts.into(),
                    row.spec_hash.as_bytes().as_slice().into(),
                ],
            )?;
            update_task(db, row, true)
        }
        Change::SetPayload(no, payload) => run(
            "UPDATE task_body SET payload = ?2 WHERE task_no = ?1",
            &[(*no).into(), (&**payload).into()],
        ),
        Change::UpdateTask { row, timer } => update_task(db, row, *timer),
        Change::UpdateDepsLeft(no, left) => run(
            "UPDATE task SET deps_left = ?2 WHERE task_no = ?1",
            &[(*no).into(), (*left).into()],
        ),
        Change::DeleteEdges(child) => run("DELETE FROM edge WHERE child = ?1", &[(*child).into()]),
        Change::InsertEdge(row) => run(
            "INSERT INTO edge (child, parent, satisfied_by) VALUES (?1, ?2, ?3)",
            &[row.child.into(), row.parent.into(), row.on.code().into()],
        ),
        Change::SetResult(no, result) => run(
            "UPDATE task_body SET result = ?2, checkpoint = NULL, checkpoint_generation = NULL, \
             checkpoint_no = NULL WHERE task_no = ?1",
            &[(*no).into(), (&**result).into()],
        ),
        Change::SetCheckpoint(no, checkpoint) => run(
            "UPDATE task_body SET checkpoint = ?2, checkpoint_generation = ?3, checkpoint_no = ?4 \
             WHERE task_no = ?1",
            &[
                (*no).into(),
                (&*checkpoint.value).into(),
                checkpoint.generation.into(),
                checkpoint.number.into(),
            ],
        ),
        Change::SetError(no, error) => run(
            "UPDATE task_body SET error = ?2, checkpoint = NULL, checkpoint_generation = NULL, \
             checkpoint_no = NULL WHERE task_no = ?1",
            &[(*no).into(), (&**error).into()],
        ),
        Change::InsertAttempt(row) => run(
            "INSERT INTO attempt (task_no, attempt, generation, state, token_key, pool_id, \
             slot_no, executor, granted_at, started_at, lease_until, deadline, ended_at, \
             error_class, woken) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            &[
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
        Change::UpdateAttempt(row) => run(
            "UPDATE attempt SET state = ?3, executor = ?4, granted_at = ?5, started_at = ?6, \
             lease_until = ?7, deadline = ?8, ended_at = ?9, error_class = ?10, woken = ?11 \
             WHERE task_no = ?1 AND attempt = ?2",
            &[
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
        Change::DeleteAttempt(task, attempt) => run(
            "DELETE FROM attempt WHERE task_no = ?1 AND attempt = ?2",
            &[(*task).into(), (*attempt).into()],
        ),
        Change::InsertSlot(row) => run(
            "INSERT INTO graph_slot (pool_id, slot_no, task_no, attempt, route, max_attempt_ms, \
             wake_at, outcome, released_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            &[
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
        Change::UpdateSlot(row) => run(
            "UPDATE graph_slot SET attempt = ?3, wake_at = ?4, outcome = ?5, released_seq = ?6 \
             WHERE pool_id = ?1 AND slot_no = ?2",
            &[
                row.pool_id.as_str().into(),
                row.slot_no.into(),
                row.attempt.into(),
                row.wake_at.into(),
                row.outcome.map(Outcome::code).into(),
                row.released_seq.into(),
            ],
        ),
        Change::DeleteSlot(pool, no) => run(
            "DELETE FROM graph_slot WHERE pool_id = ?1 AND slot_no = ?2",
            &[pool.as_str().into(), (*no).into()],
        ),
        Change::DeleteAllSlots => run("DELETE FROM graph_slot", &[]),
        Change::PutLink(row) => run(
            "INSERT INTO pool_link (pool_id, seq, acked_seq, last_slot, wake_at) \
             VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (pool_id) DO UPDATE SET seq = ?2, \
             acked_seq = ?3, last_slot = ?4, wake_at = ?5",
            &[
                row.pool_id.as_str().into(),
                row.seq.into(),
                row.acked_seq.into(),
                row.last_slot.into(),
                row.wake_at.into(),
            ],
        ),
        Change::InsertEvent(row) => run(
            "INSERT INTO event (seq, recorded_at, type, task_key, generation, body) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            &[
                row.seq.into(),
                row.recorded_at.into(),
                (&*row.kind).into(),
                row.task_key.as_deref().into(),
                row.generation.into(),
                (&*row.body).into(),
            ],
        ),
        Change::DeleteEvents(up_to) => run("DELETE FROM event WHERE seq <= ?1", &[(*up_to).into()]),
        Change::Erase => {
            for sql in [
                "DELETE FROM event",
                "DELETE FROM pool_link",
                "DELETE FROM graph_slot",
                "DELETE FROM attempt",
                "DELETE FROM edge",
                "DELETE FROM task_body",
                "DELETE FROM task",
                "DELETE FROM revision",
                "DELETE FROM graph",
            ] {
                run(sql, &[])?;
            }
            Ok(())
        }
    }
}

fn update_task<C: Connection>(db: &C, row: &TaskRow, timer: bool) -> Result<(), Error<C::Error>> {
    let params = [
        row.task_no.into(),
        row.generation.into(),
        row.state.code().into(),
        row.deps_left.into(),
        row.tries.into(),
        row.attempts.into(),
        row.last_attempt.into(),
        row.ready_at.into(),
        row.inputs_hash
            .as_ref()
            .map(|hash| hash.as_bytes().as_slice())
            .into(),
        row.result_hash
            .as_ref()
            .map(|hash| hash.as_bytes().as_slice())
            .into(),
        row.result_digest
            .as_ref()
            .map(|hash| hash.as_bytes().as_slice())
            .into(),
        row.wake_at.into(),
    ];
    // An index is also written if the new value of its column is the old one.
    if timer {
        db.execute(
            "UPDATE task SET generation = ?2, state = ?3, deps_left = ?4, tries = ?5, \
             attempts = ?6, last_attempt = ?7, ready_at = ?8, inputs_hash = ?9, \
             result_hash = ?10, result_digest = ?11, wake_at = ?12 WHERE task_no = ?1",
            &params,
        )?;
    } else {
        db.execute(
            "UPDATE task SET generation = ?2, state = ?3, deps_left = ?4, tries = ?5, \
             attempts = ?6, last_attempt = ?7, ready_at = ?8, inputs_hash = ?9, \
             result_hash = ?10, result_digest = ?11 WHERE task_no = ?1",
            &params[..11],
        )?;
    }
    Ok(())
}

/// The incarnation of the graph, if it has rows.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn incarnation<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    read_int(db, "SELECT max(incarnation) FROM graph", &[])
}

/// The incarnation of the graph, if its deletion has begun and it still has rows. The host may have
/// stopped before it [told the catalog](crate::catalog::hide_graph).
///
/// # Errors
///
/// Fails if the statement fails.
pub fn deleting<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    let sql = "SELECT max(incarnation) FROM graph WHERE state = ?1";
    read_int(db, sql, &[(GraphState::Deleting as i64).into()])
}

/// The incarnation of a graph whose events were being pushed when the host stopped. A host that is
/// the only one can report [`FeedFailed`](stepwell_core::graph::Event::FeedFailed) at once instead
/// of waiting for the timeout.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn interrupted_push<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    read_int(
        db,
        "SELECT min(incarnation) FROM graph WHERE feed_wake_at IS NOT NULL AND feed_tries = 0",
        &[],
    )
}

pub(crate) fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    read_int(
        db,
        "SELECT min(at) FROM ( \
           SELECT min(wake_at) AS at FROM task WHERE wake_at IS NOT NULL \
           UNION ALL SELECT min(wake_at) FROM graph_slot \
           UNION ALL SELECT min(wake_at) FROM pool_link \
           UNION ALL SELECT feed_wake_at FROM graph \
           UNION ALL SELECT settled_at + retain_ms FROM graph \
             WHERE state IN (1, 2) AND acked_seq = next_seq - 1)",
        &[],
    )
}

/// Attempts that wait for an executor at this time. One that waits for a job outside is not among
/// them before its time has come. A host that keeps its offers in memory calls
/// this after a restart.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn granted<C: Connection>(db: &C, now: Millis) -> Result<Vec<Dispatch>, Error<C::Error>> {
    let Some(row) = read(db, &format!("SELECT {GRAPH} FROM graph"), &[], graph)?.pop() else {
        return Ok(Vec::new());
    };
    let of = GraphRef {
        namespace: row.namespace,
        id: row.graph_id,
        incarnation: row.incarnation,
    };
    read(
        db,
        "SELECT s.route, t.class, t.task_key, t.kind, a.attempt, a.token_key \
         FROM graph_slot s \
         JOIN attempt a ON a.task_no = s.task_no AND a.attempt = s.attempt \
         JOIN task t ON t.task_no = s.task_no \
         WHERE s.released_seq IS NULL AND a.state = 0 AND a.granted_at <= ?1 ORDER BY a.attempt",
        &[now.into()],
        |row| {
            Ok(Dispatch {
                graph: of.clone(),
                route: name(row, 0, "graph_slot.route")?,
                class: class(row, 1)?,
                task: name(row, 2, "task.task_key")?,
                kind: name(row, 3, "task.kind")?,
                attempt: number(row, 4, "attempt.attempt")?,
                token_key: number(row, 5, "attempt.token_key")?,
            })
        },
    )
}

/// Used by the catalog, which stores names as well.
pub(crate) fn trusted(row: &dyn crate::Row, column: usize) -> Result<Name, &'static str> {
    name(row, column, "name")
}
