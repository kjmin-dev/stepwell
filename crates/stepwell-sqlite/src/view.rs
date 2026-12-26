//! Reading a graph for clients and executors.

use std::sync::Arc;

use stepwell_core::constants::PAGE_BYTES;
use stepwell_core::event::batch_len;
use stepwell_core::graph::admit_inputs;
use stepwell_core::model::{GraphState, TaskRow, TaskState};
use stepwell_core::view::{HISTORY, Input, Page, Query, TaskDetail, TaskItem, View};

use crate::graph::counts;
use crate::rows::{
    ATTEMPT, DEP, DEP_COLUMNS, GRAPH, Read, TASK, TASK_COLUMNS, attempt, bytes, dep, event,
    events_until, graph, item_size, read, task, until,
};
use crate::{Connection, Error, Row};

fn item(row: &dyn Row) -> Read<TaskItem> {
    Ok(TaskItem {
        task: task(row)?,
        result: row.blob(TASK_COLUMNS),
        error: row.text(TASK_COLUMNS + 1).map(Arc::from),
    })
}

/// Answers a query. The caller has opened a transaction, so that all statements see the same
/// state.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
#[allow(clippy::too_many_lines, reason = "one arm for each query")]
pub fn view<C: Connection>(db: &C, query: &Query) -> Result<View, Error<C::Error>> {
    let found = read(db, &format!("SELECT {GRAPH} FROM graph"), &[], graph)?.pop();
    let found = found.filter(|graph| graph.state != GraphState::Deleting);
    let by_key = format!("SELECT {TASK} FROM task t WHERE t.task_key = ?1");
    if let Query::Inputs {
        caller,
        after,
        limit,
        now,
    } = query
    {
        let of = read(db, &by_key, &[caller.task.as_str().into()], task)?.pop();
        let no = of.as_ref().map(|task: &TaskRow| task.task_no);
        let sql =
            format!("SELECT {ATTEMPT} FROM attempt a WHERE a.task_no = ?1 AND a.attempt = ?2");
        let running = read(db, &sql, &[no.into(), caller.attempt.into()], attempt)?.pop();
        if let Err(reject) = admit_inputs(found.as_ref(), running.as_ref(), caller, *now) {
            return Ok(View::Refused(reject));
        }
        let sql = until(
            "SELECT e.parent AS no, p.task_key AS place FROM edge e \
             JOIN task p ON p.task_no = e.parent \
             WHERE e.child = ?1 AND p.task_key > ?2 ORDER BY p.task_key LIMIT ?3",
            ("task_body", "task_no", &item_size()),
            PAGE_BYTES,
            &format!(
                "SELECT {DEP}, b.result, b.error FROM chosen c \
                 CROSS JOIN edge e ON e.child = ?1 AND e.parent = c.no \
                 CROSS JOIN task p ON p.task_no = c.no \
                 CROSS JOIN task_body b ON b.task_no = c.no"
            ),
        );
        let after = after.as_deref().unwrap_or("");
        let inputs = read(
            db,
            &sql,
            &[no.into(), after.into(), (limit + 1).into()],
            |row| {
                Ok(Input {
                    dep: dep(row)?,
                    result: row.blob(DEP_COLUMNS),
                    error: row.text(DEP_COLUMNS + 1).map(Arc::from),
                })
            },
        )?;
        return Ok(View::Inputs(Page::cut(inputs, *limit, Input::size)));
    }
    let Some(found) = found else {
        return Ok(View::Missing);
    };
    match query {
        Query::Graph => {
            let mut numbers = [0; 9];
            for (state, count) in counts(db)? {
                numbers[state as usize] = count;
            }
            Ok(View::Graph(found, numbers))
        }
        Query::Tasks {
            state,
            after,
            limit,
        } => {
            let filter = if state.is_some() {
                "AND t.state = ?3"
            } else {
                "AND ?3 IS NULL"
            };
            let sql = until(
                &format!(
                    "SELECT t.task_no AS no, t.task_no AS place FROM task t \
                     WHERE t.task_no > ?1 {filter} ORDER BY t.task_no LIMIT ?2"
                ),
                ("task_body", "task_no", &item_size()),
                PAGE_BYTES,
                &format!(
                    "SELECT {TASK}, b.result, b.error FROM chosen c \
                     CROSS JOIN task t ON t.task_no = c.no \
                     CROSS JOIN task_body b ON b.task_no = c.no"
                ),
            );
            let state = state.map(TaskState::code);
            let items = read(
                db,
                &sql,
                &[(*after).into(), (limit + 1).into(), state.into()],
                item,
            )?;
            Ok(View::Tasks(Page::cut(items, *limit, TaskItem::size)))
        }
        Query::Task(key) => {
            let sql = format!(
                "SELECT {TASK}, b.result, b.error, b.payload FROM task t \
                 JOIN task_body b ON b.task_no = t.task_no WHERE t.task_key = ?1"
            );
            let row = read(db, &sql, &[key.as_str().into()], |row| {
                Ok((
                    item(row)?,
                    bytes(row, TASK_COLUMNS + 2, "task_body.payload")?,
                ))
            })?;
            let Some((item, payload)) = row.into_iter().next() else {
                return Ok(View::Missing);
            };
            let no = item.task.task_no;
            let sql = format!(
                "SELECT {DEP} FROM edge e JOIN task p ON p.task_no = e.parent \
                 WHERE e.child = ?1 ORDER BY p.task_key"
            );
            let deps = read(db, &sql, &[no.into()], dep)?;
            let sql = format!(
                "SELECT {ATTEMPT} FROM attempt a WHERE a.task_no = ?1 \
                 ORDER BY a.attempt DESC LIMIT ?2"
            );
            let history = read(db, &sql, &[no.into(), HISTORY.into()], attempt)?;
            Ok(View::Task(Box::new(TaskDetail {
                item,
                payload,
                deps,
                history,
            })))
        }
        Query::Events { after, limit } => {
            let sql = events_until(
                "SELECT seq AS no, seq AS place FROM event WHERE seq > ?1 ORDER BY seq LIMIT ?2",
            );
            let mut events = read(db, &sql, &[(*after).into(), (*limit).into()], event)?;
            events.truncate(batch_len(&events, PAGE_BYTES));
            Ok(View::Events(found, events))
        }
        Query::Inputs { .. } => Ok(View::Missing),
    }
}
