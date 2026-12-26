//! Reading a graph for clients and executors.

use stepwell_core::columns::ITEM_SIZE;
use stepwell_core::columns::tables::{revision, task_body};
use stepwell_core::constants::PAGE_BYTES;
use stepwell_core::graph::{DepRow, admit_inputs};
use stepwell_core::memory::GraphData;
use stepwell_core::model::{AttemptRow, BodyRow, EventRow, GraphRow, GraphSlotRow, GraphState};
use stepwell_core::view::{HISTORY, Input, Page, Query as ViewQuery, TaskDetail, TaskItem, View};
use stepwell_core::{UnitId, event as events};

use crate::batch::{Query, Statement, events_until, until};
use crate::database::Shared;
use crate::driver::Row;
use crate::error::Result;
use crate::graph::{ALL_EDGES, ALL_LINKS, ALL_TASKS, GRAPH, STATE_COUNTS};
use crate::statement::{Int, Text, statements};

/// The number of the task with the key `$2`.
macro_rules! of {
    () => {
        "(SELECT task_no FROM task WHERE graph_no = $1 AND task_key = $2)"
    };
}

/// The tasks that `$keys` selects.
macro_rules! tasks_until {
    ($name:ident = $keys:literal) => {
        until!(
            $name = $keys,
            ("task_body", "task_no", ITEM_SIZE),
            stepwell_core::decimal!(PAGE_BYTES),
            "LEFT JOIN task t ON t.graph_no = $1 AND t.task_no = c.no \
             LEFT JOIN task_body b ON b.graph_no = $1 AND b.task_no = c.no"
        );
    };
}

tasks_until!(
    ITEMS_UNTIL = "SELECT t.task_no AS no, t.task_no AS place FROM task t \
                   WHERE t.graph_no = $1 AND t.task_no > $2 ORDER BY t.task_no LIMIT $3"
);
tasks_until!(
    ITEMS_IN_UNTIL = "SELECT t.task_no AS no, t.task_no AS place FROM task t \
         WHERE t.graph_no = $1 AND t.task_no > $2 AND t.state = $4 ORDER BY t.task_no LIMIT $3"
);
until!(
    INPUTS_UNTIL = concat!(
        "SELECT e.parent AS no, t.task_key AS place FROM edge e \
         LEFT JOIN task t ON t.graph_no = e.graph_no AND t.task_no = e.parent \
         WHERE e.graph_no = $1 AND e.child = ",
        of!(),
        " AND coalesce(t.task_key, '') > $3 ORDER BY t.task_key LIMIT $4"
    ),
    ("task_body", "task_no", ITEM_SIZE),
    stepwell_core::decimal!(PAGE_BYTES),
    concat!(
        "LEFT JOIN edge e ON e.graph_no = $1 AND e.child = ",
        of!(),
        " AND e.parent = c.no \
         LEFT JOIN task t ON t.graph_no = $1 AND t.task_no = c.no \
         LEFT JOIN task_body b ON b.graph_no = $1 AND b.task_no = c.no"
    )
);
events_until!(
    EVENTS_AFTER_UNTIL = "SELECT seq AS no, seq AS place FROM event \
                          WHERE graph_no = $1 AND seq > $2 ORDER BY seq LIMIT $3"
);

statements! { ALL;
    TASK_ITEMS: (Int, Int, Int) => TaskItem = ITEMS_UNTIL.postgres, mysql ITEMS_UNTIL.mysql;
    /// Only tasks in the state `$4`.
    TASK_ITEMS_IN: (Int, Int, Int, Int) => TaskItem =
        ITEMS_IN_UNTIL.postgres, mysql ITEMS_IN_UNTIL.mysql;
    TASK_DETAIL: (Int, Text) => (TaskItem, task_body::payload) =
        "SELECT {columns} FROM task t \
         LEFT JOIN task_body b ON b.graph_no = t.graph_no AND b.task_no = t.task_no \
         WHERE t.graph_no = $1 AND t.task_key = $2";
    TASK_DEPENDENCIES: (Int, Text) => DepRow = concat!(
        "SELECT {columns} FROM edge e LEFT JOIN task t ON t.graph_no = e.graph_no \
         AND t.task_no = e.parent WHERE e.graph_no = $1 AND e.child = ",
        of!(),
        " ORDER BY t.task_key"
    );
    TASK_HISTORY: (Int, Text, Int) => AttemptRow = concat!(
        "SELECT {columns} FROM attempt a WHERE a.graph_no = $1 AND a.task_no = ",
        of!(),
        " ORDER BY a.attempt DESC LIMIT $3"
    );
    ATTEMPT: (Int, Text, Int) => AttemptRow = concat!(
        "SELECT {columns} FROM attempt a WHERE a.graph_no = $1 AND a.task_no = ",
        of!(),
        " AND a.attempt = $3"
    );
    /// The outcomes of the dependencies of a task whose keys come later than `$3`.
    INPUTS: (Int, Text, Text, Int) => Input = INPUTS_UNTIL.postgres, mysql INPUTS_UNTIL.mysql;
    EVENTS_AFTER: (Int, Int, Int) => EventRow =
        EVENTS_AFTER_UNTIL.postgres, mysql EVENTS_AFTER_UNTIL.mysql;

    DUMP_REVISIONS: Int => (revision::revision, (revision::request_hash, revision::applied_at)) =
        "SELECT {columns} FROM revision WHERE graph_no = $1";
    DUMP_BODIES: Int => (task_body::task_no, BodyRow) =
        "SELECT {columns} FROM task_body b WHERE b.graph_no = $1";
    DUMP_ATTEMPTS: Int => AttemptRow = "SELECT {columns} FROM attempt a WHERE a.graph_no = $1";
    DUMP_SLOTS: Int => GraphSlotRow = "SELECT {columns} FROM graph_slot s WHERE s.graph_no = $1";
    DUMP_EVENTS: Int => EventRow = "SELECT {columns} FROM event WHERE graph_no = $1";
}

/// The statements that answer a query, after the one that reads the graph.
fn statements(no: i64, query: &ViewQuery) -> Vec<Statement<'_>> {
    match query {
        ViewQuery::Graph => vec![STATE_COUNTS.with(no)],
        ViewQuery::Tasks {
            state,
            after,
            limit,
        } => {
            let (after, more) = (i64::from(*after), i64::from(limit + 1));
            vec![match state {
                Some(state) => TASK_ITEMS_IN.with((no, after, more, state.code())),
                None => TASK_ITEMS.with((no, after, more)),
            }]
        }
        ViewQuery::Task(key) => vec![
            TASK_DETAIL.with((no, key)),
            TASK_DEPENDENCIES.with((no, key)),
            TASK_HISTORY.with((no, key, i64::from(HISTORY))),
        ],
        ViewQuery::Events { after, limit } => {
            vec![EVENTS_AFTER.with((no, *after, i64::from(*limit)))]
        }
        ViewQuery::Inputs {
            caller,
            after,
            limit,
            ..
        } => {
            let after = after.as_deref().unwrap_or("");
            vec![
                ATTEMPT.with((no, &caller.task, i64::from(caller.attempt))),
                INPUTS.with((no, &caller.task, after, i64::from(limit + 1))),
            ]
        }
    }
}

impl Shared {
    /// Answers a query.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn view(&self, id: &UnitId, query: &ViewQuery) -> Result<View> {
        for _ in 0..2 {
            let Some(no) = self.lookup(id).await? else {
                break;
            };
            let mut all = vec![GRAPH.with(no)];
            all.extend(statements(no, query));
            let answers = self.read(all).await?;
            if let Some(row) = GRAPH.first(&answers[0])? {
                return convert(row, query, &answers[1..]);
            }
            // The graph was deleted. Another one with the same ID may exist.
            self.set_number(id, None);
        }
        Ok(GraphData::default().view(query))
    }
}

fn convert(found: GraphRow, query: &ViewQuery, rows: &[Vec<Row>]) -> Result<View> {
    let found = Some(found).filter(|graph| graph.state != GraphState::Deleting);
    if let ViewQuery::Inputs {
        caller, limit, now, ..
    } = query
    {
        let running = ATTEMPT.first(&rows[0])?;
        if let Err(reject) = admit_inputs(found.as_ref(), running.as_ref(), caller, *now) {
            return Ok(View::Refused(reject));
        }
        let inputs = INPUTS.rows(&rows[1])?;
        return Ok(View::Inputs(Page::cut(inputs, *limit, Input::size)));
    }
    let Some(found) = found else {
        return Ok(View::Missing);
    };
    Ok(match query {
        ViewQuery::Graph => {
            let mut numbers = [0; 9];
            for (state, count) in STATE_COUNTS.rows(&rows[0])? {
                numbers[state as usize] = count;
            }
            View::Graph(found, numbers)
        }
        // Both statements return the same columns.
        ViewQuery::Tasks { limit, .. } => View::Tasks(Page::cut(
            TASK_ITEMS.rows(&rows[0])?,
            *limit,
            TaskItem::size,
        )),
        ViewQuery::Task(_) => {
            let Some((item, payload)) = TASK_DETAIL.first(&rows[0])? else {
                return Ok(View::Missing);
            };
            View::Task(Box::new(TaskDetail {
                item,
                payload,
                deps: TASK_DEPENDENCIES.rows(&rows[1])?,
                history: TASK_HISTORY.rows(&rows[2])?,
            }))
        }
        ViewQuery::Events { .. } => {
            let mut found_events = EVENTS_AFTER.rows(&rows[0])?;
            found_events.truncate(events::batch_len(&found_events, PAGE_BYTES));
            View::Events(found, found_events)
        }
        ViewQuery::Inputs { .. } => View::Missing,
    })
}

/// The queries for all rows of a graph.
pub(crate) fn dump(no: i64) -> Vec<Query<'static, GraphData>> {
    vec![
        GRAPH.each(no, |row, data: &mut GraphData| data.graph = Some(row)),
        DUMP_REVISIONS.each(no, |row, data: &mut GraphData| data.revisions.extend([row])),
        ALL_TASKS.each(no, |row, data: &mut GraphData| {
            data.tasks.insert(row.task_no, row);
        }),
        DUMP_BODIES.each(no, |row, data: &mut GraphData| data.bodies.extend([row])),
        ALL_EDGES.each(no, |row, data: &mut GraphData| {
            data.edges.insert((row.child, row.parent), row.on);
        }),
        DUMP_ATTEMPTS.each(no, |row, data: &mut GraphData| {
            data.attempts.insert((row.task_no, row.attempt), row);
        }),
        DUMP_SLOTS.each(no, |row, data: &mut GraphData| {
            data.slots.insert((row.pool_id.clone(), row.slot_no), row);
        }),
        ALL_LINKS.each(no, |row, data: &mut GraphData| {
            data.links.insert(row.pool_id.clone(), row);
        }),
        DUMP_EVENTS.each(no, |row, data: &mut GraphData| {
            data.events.insert(row.seq, row);
        }),
    ]
}
