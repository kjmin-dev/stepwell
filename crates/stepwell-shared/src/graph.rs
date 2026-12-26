//! Reading and writing the rows of a graph.

use stepwell_core::Name;
use stepwell_core::columns::tables::{revision, task, task_body};
use stepwell_core::columns::{Computed, Set};
use stepwell_core::graph::{Change, Command, DepRow, Graph, Load, Rows};
use stepwell_core::model::{
    AttemptRow, Checkpoint, EdgeRow, EventRow, GraphRow, GraphSlotRow, LinkRow, TaskRow,
};

use crate::batch::{Query, Statement, Write, Writes, events_until, until};
use crate::database::{Machine, Parent, graphs};
use crate::statement::{Int, Ints, Select, Text, Texts, statements};
use crate::tables::{
    ATTEMPTS, BODIES, DELETE_ATTEMPT, DELETE_ATTEMPTS_OF, DELETE_BODY, DELETE_DISPATCH,
    DELETE_EDGES_OF, DELETE_SLOT, DELETE_TASK, DISPATCHES, EDGES, EVENTS, GRAPHS, INSERT_ATTEMPT,
    INSERT_BODY, INSERT_DISPATCH, INSERT_EDGE, INSERT_EVENT, INSERT_GRAPH, INSERT_REVISION,
    INSERT_SLOT, INSERT_TASK, LINKS, PUT_LINK, REVISIONS, SLOTS, TASKS, UPDATE_ATTEMPT,
    UPDATE_CHECKPOINT, UPDATE_DEPS_LEFT, UPDATE_ERROR, UPDATE_GRAPH, UPDATE_PAYLOAD, UPDATE_RESULT,
    UPDATE_SLOT, UPDATE_TASK, UPDATE_TASK_AND_TIMER, UPDATE_TASK_DEFINITION,
};

/// Numbers of the tasks with the keys in `$2`. These are subqueries instead of joins, so that the
/// planner cannot start with the wrong table.
macro_rules! of {
    () => {
        "SELECT task_no FROM task WHERE graph_no = $1 AND task_key = ANY($2)"
    };
}

/// Numbers of the current attempts of these tasks.
macro_rules! current {
    () => {
        "SELECT last_attempt FROM task WHERE graph_no = $1 AND task_key = ANY($2)"
    };
}

/// The current attempts of due tasks, `d`.
macro_rules! due_tasks {
    () => {
        "FROM (SELECT task_no, state, last_attempt FROM task WHERE graph_no = $1 \
         AND wake_at IS NOT NULL AND wake_at <= $2 ORDER BY wake_at, task_no LIMIT $3) d \
         LEFT JOIN attempt a ON a.graph_no = $1 AND a.task_no = d.task_no \
         AND a.attempt = d.last_attempt"
    };
}

/// Counts the ready tasks of a class up to `$3`.
macro_rules! ready_in {
    ($class:literal) => {
        concat!(
            "(SELECT count(*) FROM (SELECT 1 AS one FROM task WHERE graph_no = $1 \
             AND state = 1 AND pool_id = $2 AND class = ",
            $class,
            " LIMIT $3) c",
            $class,
            ")"
        )
    };
}

until!(
    RESULTS_UNTIL = "SELECT task_no AS no, task_no AS place FROM task_body \
                     WHERE graph_no = $1 AND task_no = ANY($2)",
    (
        "task_body",
        "task_no",
        "coalesce(octet_length(b.result), 0)"
    ),
    "$3",
    "LEFT JOIN task_body b ON b.graph_no = $1 AND b.task_no = c.no"
);
events_until!(
    EVENTS_UNTIL =
        "SELECT seq AS no, seq AS place FROM event WHERE graph_no = $1 ORDER BY seq LIMIT $2"
);

statements! { ALL;
    GRAPH: Int => GraphRow = "SELECT {columns} FROM graph WHERE graph_no = $1";
    /// Stores the time of the next timer. MySQL cannot read the updated table in a subquery, so
    /// `WAKE_SELF` adds the columns of the row itself.
    WAKE: Int => () =
        "UPDATE graph SET wake_at = (SELECT min(at) FROM ( \
         SELECT min(wake_at) AS at FROM task WHERE graph_no = $1 AND wake_at IS NOT NULL \
         UNION ALL SELECT min(wake_at) FROM graph_slot WHERE graph_no = $1 \
         UNION ALL SELECT min(wake_at) FROM pool_link WHERE graph_no = $1) w) \
         WHERE graph_no = $1";
    WAKE_SELF: Int => () =
        "UPDATE graph SET wake_at = nullif(least( \
         coalesce(wake_at, 9223372036854775807), coalesce(feed_wake_at, 9223372036854775807), \
         CASE WHEN state IN (1, 2) AND acked_seq = next_seq - 1 THEN settled_at + retain_ms \
         ELSE 9223372036854775807 END), 9223372036854775807) WHERE graph_no = $1";
    DELETE_GRAPH: Int => () = "DELETE FROM graph WHERE graph_no = $1";

    REVISION: (Int, Int) => (revision::revision, revision::request_hash) =
        "SELECT {columns} FROM revision WHERE graph_no = $1 AND revision = $2";
    DELETE_REVISIONS: Int => () = "DELETE FROM revision WHERE graph_no = $1";

    ALL_TASKS: Int => TaskRow = "SELECT {columns} FROM task t WHERE t.graph_no = $1";
    UNFINISHED_TASKS: Int => TaskRow =
        "SELECT {columns} FROM task t WHERE t.graph_no = $1 AND t.state < 5";
    TASKS_BY_KEY: (Int, Texts) => TaskRow =
        "SELECT {columns} FROM task t WHERE t.graph_no = $1 AND t.task_key = ANY($2)";
    /// The first ready tasks of a pool in a class.
    READY_TASKS: (Int, Text, Int, Int) => TaskRow =
        "SELECT {columns} FROM task t WHERE t.graph_no = $1 AND t.state = 1 \
         AND t.pool_id = $2 AND t.class = $3 ORDER BY t.task_no LIMIT $4";
    /// The number of ready tasks of a pool in each class.
    READY_COUNTS: (Int, Text, Int) => [Computed<u32>; 10] = concat!(
        "SELECT ",
        ready_in!(0), ", ", ready_in!(1), ", ", ready_in!(2), ", ", ready_in!(3), ", ",
        ready_in!(4), ", ", ready_in!(5), ", ", ready_in!(6), ", ", ready_in!(7), ", ",
        ready_in!(8), ", ", ready_in!(9)
    );
    DUE_TASKS: (Int, Int, Int) => TaskRow =
        "SELECT {columns} FROM task t WHERE t.graph_no = $1 AND t.wake_at IS NOT NULL \
         AND t.wake_at <= $2 ORDER BY t.wake_at, t.task_no LIMIT $3";
    /// The tasks that wait for those with these keys.
    DEPENDENT_TASKS_BY_KEY: (Int, Texts) => TaskRow = concat!(
        "SELECT {columns} FROM task t WHERE t.graph_no = $1 AND t.task_no IN \
         {SELECT child FROM edge WHERE graph_no = $1 AND parent IN {",
        of!(),
        "}}"
    );
    DEPENDENT_TASKS: (Int, Ints) => TaskRow =
        "SELECT {columns} FROM task t WHERE t.graph_no = $1 AND t.task_no IN \
         {SELECT child FROM edge WHERE graph_no = $1 AND parent = ANY($2)}";
    STATE_COUNTS: Int => (task::state, Computed<u32>) =
        "SELECT {columns}, count(*) FROM task t WHERE t.graph_no = $1 GROUP BY t.state";
    DELETE_TASKS: Int => () = "DELETE FROM task WHERE graph_no = $1";

    /// Payloads and checkpoints, and the number of dependencies.
    BODIES_BY_KEY: (Int, Texts) => Body = concat!(
        "SELECT {columns}, (SELECT count(*) FROM edge e \
         WHERE e.graph_no = b.graph_no AND e.child = b.task_no) \
         FROM task_body b WHERE b.graph_no = $1 AND b.task_no IN {",
        of!(),
        "}"
    );
    /// The numbers of the checkpoints without their values.
    CHECKPOINTS_BY_KEY: (Int, Texts) => CheckpointNo = concat!(
        "SELECT {columns} FROM task_body b WHERE b.graph_no = $1 AND b.task_no IN {",
        of!(),
        "} AND b.checkpoint_no IS NOT NULL"
    );
    RESULTS: (Int, Ints, Int) => (task_body::task_no, task_body::result) =
        RESULTS_UNTIL.postgres, mysql RESULTS_UNTIL.mysql;
    DELETE_BODIES: Int => () = "DELETE FROM task_body WHERE graph_no = $1";

    ALL_EDGES: Int => EdgeRow = "SELECT {columns} FROM edge e WHERE e.graph_no = $1";
    EDGES_TO_KEYS: (Int, Texts) => EdgeRow = concat!(
        "SELECT {columns} FROM edge e WHERE e.graph_no = $1 AND e.parent IN {",
        of!(),
        "}"
    );
    EDGES_TO: (Int, Ints) => EdgeRow =
        "SELECT {columns} FROM edge e WHERE e.graph_no = $1 AND e.parent = ANY($2)";
    DEPENDENCIES: (Int, Ints) => DepRow =
        "SELECT {columns} FROM edge e LEFT JOIN task t ON t.graph_no = e.graph_no \
         AND t.task_no = e.parent WHERE e.graph_no = $1 AND e.child = ANY($2)";
    DELETE_EDGES: Int => () = "DELETE FROM edge WHERE graph_no = $1";

    /// The attempts with these numbers, and the current ones, of the tasks with these keys.
    ATTEMPTS_BY_KEY: (Int, Texts, Ints) => AttemptRow = concat!(
        "SELECT {columns} FROM attempt a WHERE a.graph_no = $1 AND a.task_no IN {",
        of!(),
        "} AND (a.attempt = ANY($3) OR a.attempt IN {",
        current!(),
        "})"
    );
    /// Attempts that have a slot.
    LIVE_ATTEMPTS: Int => Option<AttemptRow> =
        "SELECT {columns} FROM graph_slot s LEFT JOIN attempt a ON a.graph_no = s.graph_no \
         AND a.task_no = s.task_no AND a.attempt = s.attempt \
         WHERE s.graph_no = $1 AND s.released_seq IS NULL";
    ATTEMPTS_OF_DUE_TASKS: (Int, Int, Int) => Option<AttemptRow> =
        concat!("SELECT {columns} ", due_tasks!(), " WHERE d.state IN (2, 3)");
    ATTEMPTS_OF_DUE_SLOTS: (Int, Int, Int) => Option<AttemptRow> =
        "SELECT {columns} FROM (SELECT task_no, attempt FROM graph_slot WHERE graph_no = $1 \
         AND wake_at <= $2 ORDER BY pool_id, slot_no LIMIT $3) d \
         LEFT JOIN attempt a ON a.graph_no = $1 AND a.task_no = d.task_no \
         AND a.attempt = d.attempt";
    DELETE_ATTEMPTS: Int => () = "DELETE FROM attempt WHERE graph_no = $1";

    LIVE_SLOTS: Int => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.graph_no = $1 AND s.released_seq IS NULL";
    LIVE_SLOT_COUNT: Int => Computed<u32> =
        "SELECT count(*) FROM graph_slot WHERE graph_no = $1 AND released_seq IS NULL";
    /// The slots of the attempts of [`ATTEMPTS_BY_KEY`].
    SLOTS_BY_KEY: (Int, Texts, Ints) => GraphSlotRow = concat!(
        "SELECT {columns} FROM graph_slot s WHERE s.graph_no = $1 \
         AND (s.attempt = ANY($3) OR s.attempt IN {",
        current!(),
        "})"
    );
    SLOTS_OF_POOLS: (Int, Texts) => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.graph_no = $1 AND s.pool_id = ANY($2)";
    RELEASED_SLOTS_OF: (Int, Text) => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.graph_no = $1 \
         AND s.pool_id = $2 AND s.released_seq IS NOT NULL";
    SLOTS_OF_DUE_TASKS: (Int, Int, Int) => Option<GraphSlotRow> = concat!(
        "SELECT {columns} ",
        due_tasks!(),
        " LEFT JOIN graph_slot s ON s.graph_no = $1 \
         AND s.pool_id = a.pool_id AND s.slot_no = a.slot_no WHERE d.state IN (2, 3)"
    );
    DUE_SLOTS: (Int, Int, Int) => GraphSlotRow =
        "SELECT {columns} FROM graph_slot s WHERE s.graph_no = $1 AND s.wake_at <= $2 \
         ORDER BY s.pool_id, s.slot_no LIMIT $3";
    DELETE_SLOTS: Int => () = "DELETE FROM graph_slot WHERE graph_no = $1";

    ALL_LINKS: Int => LinkRow = "SELECT {columns} FROM pool_link WHERE graph_no = $1";
    DELETE_LINKS: Int => () = "DELETE FROM pool_link WHERE graph_no = $1";

    FIRST_EVENTS: (Int, Int) => EventRow = EVENTS_UNTIL.postgres, mysql EVENTS_UNTIL.mysql;
    DELETE_EVENTS_TO: (Int, Int) => () = "DELETE FROM event WHERE graph_no = $1 AND seq <= $2";
    DELETE_EVENTS: Int => () = "DELETE FROM event WHERE graph_no = $1";

    DELETE_DISPATCHES: Int => () = "DELETE FROM dispatch WHERE graph_no = $1";
}

type Body = (
    task_body::task_no,
    task_body::payload,
    Option<Checkpoint>,
    Computed<u32>,
);
type CheckpointNo = (
    task_body::task_no,
    Set<task_body::checkpoint_generation>,
    Set<task_body::checkpoint_no>,
);
type Queries<'a> = Vec<Query<'a, Rows>>;

fn ints(numbers: &[u32]) -> Vec<i64> {
    numbers.iter().copied().map(i64::from).collect()
}

fn texts<'a>(names: impl IntoIterator<Item = &'a Name>) -> Vec<&'a str> {
    names.into_iter().map(Name::as_str).collect()
}

fn add_task(row: TaskRow, rows: &mut Rows) {
    rows.tasks.push(row);
}

fn add_edge(row: EdgeRow, rows: &mut Rows) {
    rows.edges.push(row);
}

/// Slots in use and their attempts.
fn live(no: i64, queries: &mut Queries<'_>) {
    queries.push(LIVE_SLOTS.each(no, |row, rows: &mut Rows| rows.slots.push(row)));
    queries.push(LIVE_ATTEMPTS.each(no, |row, rows: &mut Rows| rows.attempts.extend(row)));
}

/// The tasks and attempts of all `Load::Attempt` in one step share their queries.
#[derive(Default)]
struct Attempts<'a> {
    tasks: Vec<&'a str>,
    numbers: Vec<i64>,
    bodies: Vec<&'a str>,
    checkpoints: Vec<&'a str>,
    parents: Vec<&'a str>,
}

impl<'a> Attempts<'a> {
    fn queries(self, no: i64, queries: &mut Queries<'a>) {
        let Self {
            tasks,
            numbers,
            bodies,
            checkpoints,
            parents,
        } = self;
        if tasks.is_empty() {
            return;
        }
        queries.push(TASKS_BY_KEY.each((no, tasks.clone()), add_task));
        let params = (no, tasks.clone(), numbers.clone());
        queries.push(ATTEMPTS_BY_KEY.each(params, |row, rows: &mut Rows| rows.attempts.push(row)));
        queries.push(
            SLOTS_BY_KEY.each((no, tasks, numbers), |row, rows: &mut Rows| {
                rows.slots.push(row);
            }),
        );
        if !bodies.is_empty() {
            queries.push(BODIES_BY_KEY.each((no, bodies), |row, rows: &mut Rows| {
                let (no, payload, checkpoint, count) = row;
                rows.payloads.push((no, payload));
                rows.dep_counts.push((no, count));
                rows.checkpoints.extend(
                    checkpoint.map(|saved| (no, saved.generation, saved.number, Some(saved.value))),
                );
            }));
        }
        if !checkpoints.is_empty() {
            queries.push(
                CHECKPOINTS_BY_KEY.each((no, checkpoints), |row, rows: &mut Rows| {
                    let (no, generation, number) = row;
                    rows.checkpoints.push((no, generation, number, None));
                }),
            );
        }
        if !parents.is_empty() {
            queries.push(EDGES_TO_KEYS.each((no, parents.clone()), add_edge));
            queries.push(DEPENDENT_TASKS_BY_KEY.each((no, parents), add_task));
        }
    }
}

fn due(no: i64, now: i64, limit: u32, queries: &mut Queries<'_>) {
    let params = (no, now, i64::from(limit));
    queries.push(DUE_TASKS.each(params, add_task));
    for attempts in [&ATTEMPTS_OF_DUE_TASKS, &ATTEMPTS_OF_DUE_SLOTS] {
        queries.push(attempts.each(params, |row, rows: &mut Rows| rows.attempts.extend(row)));
    }
    queries.push(SLOTS_OF_DUE_TASKS.each(params, |row, rows: &mut Rows| rows.slots.extend(row)));
    queries.push(DUE_SLOTS.each(params, |row, rows: &mut Rows| rows.slots.push(row)));
}

impl Machine for Graph {
    const PARENT: &'static Parent = &graphs::PARENT;
    const WAKE: [&'static Select<Int, ()>; 2] = [&WAKE, &WAKE_SELF];

    #[allow(clippy::too_many_lines, reason = "one arm for each kind of load")]
    fn queries(no: i64, loads: &[Load]) -> Queries<'_> {
        let mut queries: Queries<'_> = Vec::new();
        let mut attempts = Attempts::default();
        for load in loads {
            match load {
                Load::Graph => {
                    queries.push(GRAPH.each(no, |row, rows: &mut Rows| rows.graph = Some(row)));
                    queries.push(ALL_LINKS.each(no, |row, rows: &mut Rows| rows.links.push(row)));
                }
                Load::Revision(revision) => {
                    let params = (no, i64::from(*revision));
                    queries.push(
                        REVISION.each(params, |row, rows: &mut Rows| rows.revisions.push(row)),
                    );
                }
                Load::Everything => {
                    queries.push(ALL_TASKS.each(no, add_task));
                    queries.push(ALL_EDGES.each(no, add_edge));
                    live(no, &mut queries);
                }
                Load::Unfinished => {
                    queries.push(UNFINISHED_TASKS.each(no, add_task));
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
                    attempts.numbers.push(i64::from(*attempt));
                    for (is_needed, tasks) in [
                        (*body, &mut attempts.bodies),
                        (*checkpoint, &mut attempts.checkpoints),
                        (*dependents, &mut attempts.parents),
                    ] {
                        if is_needed {
                            tasks.push(task);
                        }
                    }
                }
                Load::Dependents(parents) => {
                    queries.push(EDGES_TO.each((no, ints(parents)), add_edge));
                    queries.push(DEPENDENT_TASKS.each((no, ints(parents)), add_task));
                }
                Load::Resolve(tasks) => {
                    let params = (no, ints(tasks));
                    queries.push(
                        DEPENDENCIES.each(params, |row, rows: &mut Rows| rows.deps.push(row)),
                    );
                }
                Load::Results { tasks, bytes } => {
                    let limit = i64::try_from(*bytes).unwrap_or(i64::MAX);
                    let params = (no, ints(tasks), limit);
                    queries.push(RESULTS.each(params, |(no, result), rows: &mut Rows| {
                        rows.results.extend(result.map(|result| (no, result)));
                    }));
                }
                Load::Ready { pool, classes } => {
                    let params = (no, pool.as_str());
                    queries.push(
                        RELEASED_SLOTS_OF.each(params, |row, rows: &mut Rows| rows.slots.push(row)),
                    );
                    for (class, limit) in classes {
                        let params = (no, pool.as_str(), i64::from(*class), i64::from(*limit));
                        queries.push(READY_TASKS.each(params, add_task));
                    }
                }
                Load::Due { now, limit } => due(no, *now, *limit, &mut queries),
                Load::Reports { pools, cap } => {
                    if pools.is_empty() {
                        continue;
                    }
                    let params = (no, texts(pools));
                    queries.push(
                        SLOTS_OF_POOLS.each(params, |row, rows: &mut Rows| rows.slots.push(row)),
                    );
                    for pool in pools {
                        let params = (no, pool.as_str(), i64::from(*cap));
                        let pool = pool.clone();
                        queries.push(READY_COUNTS.each(params, move |counts, rows: &mut Rows| {
                            let counts = (0u8..).zip(counts).filter(|(_, count)| *count > 0);
                            rows.ready_counts
                                .extend(counts.map(|(class, count)| (pool.clone(), class, count)));
                        }));
                    }
                }
                Load::Counts => queries.push(
                    STATE_COUNTS.each(no, |row, rows: &mut Rows| rows.state_counts.push(row)),
                ),
                Load::LiveSlots => queries.push(
                    LIVE_SLOT_COUNT.each(no, |count, rows: &mut Rows| rows.live_slots = count),
                ),
                Load::Events { limit } => {
                    let params = (no, i64::from(*limit));
                    queries.push(
                        FIRST_EVENTS.each(params, |row, rows: &mut Rows| rows.events.push(row)),
                    );
                }
            }
        }
        attempts.queries(no, &mut queries);
        queries
    }

    fn inserted(change: &Change) -> Option<Write<'_>> {
        let Change::InsertGraph(row) = change else {
            return None;
        };
        Some(INSERT_GRAPH.write(row))
    }

    fn is_erase(change: &Change) -> bool {
        matches!(change, Change::Erase)
    }

    fn write<'a>(change: &'a Change, writes: &mut Writes<'a>) {
        match change {
            // The caller handles it because it creates the number of the graph.
            Change::InsertGraph(_) => {}
            Change::UpdateGraph(row) => writes.add(&UPDATE_GRAPH, row),
            Change::InsertRevision {
                revision,
                request_hash,
                applied_at,
            } => writes.add(&INSERT_REVISION, (revision, request_hash, applied_at)),
            Change::DeleteTask(no) => {
                writes.add(&DELETE_TASK, no);
                writes.add(&DELETE_BODY, no);
                writes.add(&DELETE_EDGES_OF, no);
                writes.add(&DELETE_ATTEMPTS_OF, no);
            }
            Change::InsertTask(row, payload) => {
                writes.add(&INSERT_TASK, row);
                writes.add(&INSERT_BODY, (&row.task_no, payload));
            }
            Change::UpdateTaskSpec(row) => {
                writes.add(&UPDATE_TASK_DEFINITION, row);
                writes.add(&UPDATE_TASK_AND_TIMER, (row, &row.wake_at));
            }
            Change::SetPayload(no, payload) => writes.add(&UPDATE_PAYLOAD, (no, payload)),
            Change::UpdateTask { row, timer: false } => writes.add(&UPDATE_TASK, row),
            Change::UpdateTask { row, timer: true } => {
                writes.add(&UPDATE_TASK_AND_TIMER, (row, &row.wake_at));
            }
            Change::UpdateDepsLeft(no, left) => writes.add(&UPDATE_DEPS_LEFT, (no, left)),
            Change::DeleteEdges(child) => writes.add(&DELETE_EDGES_OF, child),
            Change::InsertEdge(row) => writes.add(&INSERT_EDGE, row),
            Change::SetResult(no, result) => writes.add(&UPDATE_RESULT, (no, result, None)),
            Change::SetCheckpoint(no, checkpoint) => {
                writes.add(&UPDATE_CHECKPOINT, (no, checkpoint));
            }
            Change::SetError(no, error) => writes.add(&UPDATE_ERROR, (no, error, None)),
            Change::InsertAttempt(row) => writes.add(&INSERT_ATTEMPT, row),
            Change::UpdateAttempt(row) => writes.add(&UPDATE_ATTEMPT, row),
            Change::DeleteAttempt(task, attempt) => writes.add(&DELETE_ATTEMPT, (task, attempt)),
            Change::InsertSlot(row) => writes.add(&INSERT_SLOT, row),
            Change::UpdateSlot(row) => writes.add(&UPDATE_SLOT, row),
            Change::DeleteSlot(pool, no) => writes.add(&DELETE_SLOT, (pool, no)),
            Change::DeleteAllSlots => {
                writes.other(&SLOTS, |no| DELETE_SLOTS.with(no));
                // Offers of lost attempts are pointless after a restore.
                writes.other(&DISPATCHES, |no| DELETE_DISPATCHES.with(no));
            }
            Change::PutLink(row) => writes.add(&PUT_LINK, row),
            Change::InsertEvent(row) => writes.add(&INSERT_EVENT, row),
            Change::DeleteEvents(up_to) => {
                writes.other(&EVENTS, |no| DELETE_EVENTS_TO.with((no, *up_to)));
            }
            Change::Erase => {
                for (table, delete) in [
                    (&DISPATCHES, &DELETE_DISPATCHES),
                    (&EVENTS, &DELETE_EVENTS),
                    (&LINKS, &DELETE_LINKS),
                    (&SLOTS, &DELETE_SLOTS),
                    (&ATTEMPTS, &DELETE_ATTEMPTS),
                    (&EDGES, &DELETE_EDGES),
                    (&BODIES, &DELETE_BODIES),
                    (&TASKS, &DELETE_TASKS),
                    (&REVISIONS, &DELETE_REVISIONS),
                    (&GRAPHS, &DELETE_GRAPH),
                ] {
                    writes.other(table, |no| -> Statement<'_> { delete.with(no) });
                }
            }
        }
    }

    fn write_command<'a>(command: &'a Command, now: &'a i64, writes: &mut Writes<'a>) {
        match command {
            // If the row exists, an executor may have claimed it a moment ago.
            Command::Dispatch(offer) => writes.add(&INSERT_DISPATCH, (offer, &0, now)),
            Command::Undispatch { attempt, .. } => writes.add(&DELETE_DISPATCH, attempt),
            Command::SendReport(_) | Command::SendGone(_) | Command::PushEvents { .. } => {}
        }
    }
}
