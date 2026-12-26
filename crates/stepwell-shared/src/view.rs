//! Reading a graph for clients and executors.

use std::sync::Arc;

use stepwell_core::columns::{
    ATTEMPT, DEP, DEP_COLUMNS, EVENT, GRAPH, LINK, Read, Row as _, SLOT, TASK, TASK_COLUMNS,
    attempt, bytes, checkpoint, dep, edge, event, graph, hash, int, item_size, link, number, slot,
    task,
};
use stepwell_core::constants::PAGE_BYTES;
use stepwell_core::graph::admit_inputs;
use stepwell_core::memory::GraphData;
use stepwell_core::model::{BodyRow, GraphState};
use stepwell_core::view::{HISTORY, Input, Page, Query as ViewQuery, TaskDetail, TaskItem, View};
use stepwell_core::{UnitId, event as events};

use crate::batch::{Query, Statement, events_until, until};
use crate::database::Shared;
use crate::driver::Row;
use crate::error::{Error, Result};
use crate::graph::{COUNTS, state_count};

fn item(row: &Row) -> Read<TaskItem> {
    Ok(TaskItem {
        task: task(row)?,
        result: row.blob(TASK_COLUMNS),
        error: row.text(TASK_COLUMNS + 1).map(Arc::from),
    })
}

fn input(row: &Row) -> Read<Input> {
    Ok(Input {
        dep: dep(row)?,
        result: row.blob(DEP_COLUMNS),
        error: row.text(DEP_COLUMNS + 1).map(Arc::from),
    })
}

fn list<T>(rows: &[Row], convert: impl Fn(&Row) -> Read<T>) -> Result<Vec<T>> {
    rows.iter()
        .map(convert)
        .collect::<Read<_>>()
        .map_err(Error::Corrupt)
}

/// The statements that answer a query, after the one that reads the graph.
#[allow(clippy::too_many_lines, reason = "one arm for each query")]
fn statements(no: i64, query: &ViewQuery) -> Vec<Statement<'_>> {
    match query {
        ViewQuery::Graph => vec![Statement::sql(COUNTS, vec![no.into()])],
        ViewQuery::Tasks {
            state,
            after,
            limit,
        } => {
            let filter = if state.is_some() {
                "AND t.state = $4"
            } else {
                ""
            };
            let sql = until(
                &format!(
                    "SELECT t.task_no AS no, t.task_no AS place FROM task t \
                     WHERE t.graph_no = $1 AND t.task_no > $2 {filter} ORDER BY t.task_no LIMIT $3"
                ),
                ("task_body", "task_no", &item_size()),
                PAGE_BYTES,
                &format!("{TASK}, b.result, b.error"),
                "LEFT JOIN task t ON t.graph_no = $1 AND t.task_no = c.no \
                 LEFT JOIN task_body b ON b.graph_no = $1 AND b.task_no = c.no",
            );
            let mut params = vec![no.into(), (*after).into(), (limit + 1).into()];
            params.extend(state.map(|state| state.code().into()));
            vec![Statement::sql(sql, params)]
        }
        ViewQuery::Task(key) => {
            let of = "(SELECT task_no FROM task WHERE graph_no = $1 AND task_key = $2)";
            let params = || vec![no.into(), key.as_str().into()];
            let mut history = params();
            history.push(HISTORY.into());
            vec![
                Statement::sql(
                    format!(
                        "SELECT {TASK}, b.result, b.error, b.payload FROM task t \
                         LEFT JOIN task_body b ON b.graph_no = t.graph_no AND b.task_no = t.task_no \
                         WHERE t.graph_no = $1 AND t.task_key = $2"
                    ),
                    params(),
                ),
                Statement::sql(
                    format!(
                        "SELECT {DEP} FROM edge e LEFT JOIN task p ON p.graph_no = e.graph_no \
                         AND p.task_no = e.parent WHERE e.graph_no = $1 AND e.child = {of} \
                         ORDER BY p.task_key"
                    ),
                    params(),
                ),
                Statement::sql(
                    format!(
                        "SELECT {ATTEMPT} FROM attempt a WHERE a.graph_no = $1 \
                         AND a.task_no = {of} ORDER BY a.attempt DESC LIMIT $3"
                    ),
                    history,
                ),
            ]
        }
        ViewQuery::Events { after, limit } => vec![Statement::sql(
            events_until(
                "SELECT seq AS no, seq AS place FROM event WHERE graph_no = $1 AND seq > $2 \
                 ORDER BY seq LIMIT $3",
            ),
            vec![no.into(), (*after).into(), (*limit).into()],
        )],
        ViewQuery::Inputs {
            caller,
            after,
            limit,
            ..
        } => {
            let of = "(SELECT task_no FROM task WHERE graph_no = $1 AND task_key = $2)";
            let key = caller.task.as_str();
            vec![
                Statement::sql(
                    format!(
                        "SELECT {ATTEMPT} FROM attempt a WHERE a.graph_no = $1 \
                         AND a.task_no = {of} AND a.attempt = $3"
                    ),
                    vec![no.into(), key.into(), caller.attempt.into()],
                ),
                Statement::sql(
                    until(
                        &format!(
                            "SELECT e.parent AS no, p.task_key AS place FROM edge e \
                             LEFT JOIN task p ON p.graph_no = e.graph_no AND p.task_no = e.parent \
                             WHERE e.graph_no = $1 AND e.child = {of} \
                             AND coalesce(p.task_key, '') > $3 ORDER BY p.task_key LIMIT $4"
                        ),
                        ("task_body", "task_no", &item_size()),
                        PAGE_BYTES,
                        &format!("{DEP}, b.result, b.error"),
                        &format!(
                            "LEFT JOIN edge e ON e.graph_no = $1 AND e.child = {of} AND e.parent = c.no \
                             LEFT JOIN task p ON p.graph_no = $1 AND p.task_no = c.no \
                             LEFT JOIN task_body b ON b.graph_no = $1 AND b.task_no = c.no"
                        ),
                    ),
                    vec![
                        no.into(),
                        key.into(),
                        after.as_deref().unwrap_or("").into(),
                        (limit + 1).into(),
                    ],
                ),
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
            let sql = format!("SELECT {GRAPH} FROM graph WHERE graph_no = $1");
            let mut all = vec![Statement::sql(sql, vec![no.into()])];
            all.extend(statements(no, query));
            let mut answers = self.read(&all).await?;
            let rows = answers.split_off(1);
            if let Some(row) = list(&answers[0], |row| graph(row))?.pop() {
                return convert(row, query, &rows);
            }
            // The graph was deleted. Another one with the same ID may exist.
            self.set_number(id, None);
        }
        Ok(GraphData::default().view(query))
    }
}

fn convert(
    found: stepwell_core::model::GraphRow,
    query: &ViewQuery,
    rows: &[Vec<Row>],
) -> Result<View> {
    let found = Some(found).filter(|graph| graph.state != GraphState::Deleting);
    if let ViewQuery::Inputs {
        caller, limit, now, ..
    } = query
    {
        let running = list(&rows[0], |row| attempt(row))?.pop();
        if let Err(reject) = admit_inputs(found.as_ref(), running.as_ref(), caller, *now) {
            return Ok(View::Refused(reject));
        }
        return Ok(View::Inputs(Page::cut(
            list(&rows[1], input)?,
            *limit,
            Input::size,
        )));
    }
    let Some(found) = found else {
        return Ok(View::Missing);
    };
    Ok(match query {
        ViewQuery::Graph => {
            let mut numbers = [0; 9];
            for (state, count) in list(&rows[0], state_count)? {
                numbers[state as usize] = count;
            }
            View::Graph(found, numbers)
        }
        ViewQuery::Tasks { limit, .. } => {
            View::Tasks(Page::cut(list(&rows[0], item)?, *limit, TaskItem::size))
        }
        ViewQuery::Task(_) => {
            let payload = |row: &Row| {
                Ok((
                    item(row)?,
                    bytes(row, TASK_COLUMNS + 2, "task_body.payload")?,
                ))
            };
            let Some((item, payload)) = list(&rows[0], payload)?.pop() else {
                return Ok(View::Missing);
            };
            View::Task(Box::new(TaskDetail {
                item,
                payload,
                deps: list(&rows[1], |row| dep(row))?,
                history: list(&rows[2], |row| attempt(row))?,
            }))
        }
        ViewQuery::Events { .. } => {
            let mut found_events = list(&rows[0], |row| event(row))?;
            found_events.truncate(events::batch_len(&found_events, PAGE_BYTES));
            View::Events(found, found_events)
        }
        ViewQuery::Inputs { .. } => View::Missing,
    })
}

/// The queries for all rows of a graph.
pub(crate) fn dump(no: i64) -> Vec<Query<'static, GraphData>> {
    let query = |columns: &str, table: &str, each: fn(&Row, &mut GraphData) -> Read<()>| {
        let sql = format!("SELECT {columns} FROM {table} WHERE graph_no = $1");
        Query::new(sql, vec![no.into()], each)
    };
    vec![
        query(GRAPH, "graph", |row, data| {
            data.graph = Some(graph(row)?);
            Ok(())
        }),
        query(
            "revision, request_hash, applied_at",
            "revision",
            |row, data| {
                let value = (hash(row, 1, "revision")?, int(row, 2, "revision")?);
                data.revisions.insert(number(row, 0, "revision")?, value);
                Ok(())
            },
        ),
        query(TASK, "task t", |row, data| {
            let row = task(row)?;
            data.tasks.insert(row.task_no, row);
            Ok(())
        }),
        query(
            "task_no, payload, result, error, checkpoint, checkpoint_generation, checkpoint_no",
            "task_body",
            |row, data| {
                let value = BodyRow {
                    payload: bytes(row, 1, "task_body.payload")?,
                    result: row.blob(2),
                    error: row.text(3).map(Into::into),
                    checkpoint: checkpoint(row, 4)?,
                };
                data.bodies
                    .insert(number(row, 0, "task_body.task_no")?, value);
                Ok(())
            },
        ),
        query("child, parent, satisfied_by", "edge", |row, data| {
            let row = edge(row)?;
            data.edges.insert((row.child, row.parent), row.on);
            Ok(())
        }),
        query(ATTEMPT, "attempt a", |row, data| {
            let row = attempt(row)?;
            data.attempts.insert((row.task_no, row.attempt), row);
            Ok(())
        }),
        query(SLOT, "graph_slot s", |row, data| {
            let row = slot(row)?;
            data.slots.insert((row.pool_id.clone(), row.slot_no), row);
            Ok(())
        }),
        query(LINK, "pool_link", |row, data| {
            let row = link(row)?;
            data.links.insert(row.pool_id.clone(), row);
            Ok(())
        }),
        query(EVENT, "event", |row, data| {
            let row = event(row)?;
            data.events.insert(row.seq, row);
            Ok(())
        }),
    ]
}
