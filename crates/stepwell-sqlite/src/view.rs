//! Reading a graph for clients and executors.

use stepwell_core::columns::tables::{attempt, edge, event, task, task_body};
use stepwell_core::columns::{Computed, ITEM_SIZE, Text};
use stepwell_core::constants::PAGE_BYTES;
use stepwell_core::event::batch_len;
use stepwell_core::graph::{DepRow, admit_inputs};
use stepwell_core::model::{AttemptRow, EventRow, GraphState};
use stepwell_core::view::{HISTORY, Input, Page, Query, TaskDetail, TaskItem, View};

use crate::graph::{ATTEMPT, GRAPH, STATE_COUNTS, TASK_NO};
use crate::statement::statements;
use crate::until::{events_until, until};
use crate::{Connection, Error};

/// A list of tasks that `$keys` selects.
macro_rules! tasks_until {
    ($keys:literal) => {
        until!(
            $keys,
            ("task_body", "task_no", ITEM_SIZE),
            stepwell_core::decimal!(PAGE_BYTES),
            "SELECT {columns} FROM chosen c CROSS JOIN task t ON t.task_no = c.no \
             CROSS JOIN task_body b ON b.task_no = c.no"
        )
    };
}

statements! { ALL;
    TASK_ITEMS: (task::task_no, Computed<u32>) => TaskItem = tasks_until!(
        "SELECT t.task_no AS no, t.task_no AS place FROM task t \
         WHERE t.task_no > ?1 ORDER BY t.task_no LIMIT +?2"
    );
    TASK_ITEMS_IN: (task::task_no, Computed<u32>, task::state) => TaskItem = tasks_until!(
        "SELECT t.task_no AS no, t.task_no AS place FROM task t \
         WHERE t.task_no > ?1 AND t.state = +?3 ORDER BY t.task_no LIMIT +?2"
    );
    TASK_DETAIL: task::task_key => (TaskItem, task_body::payload) =
        "SELECT {columns} FROM task t JOIN task_body b ON b.task_no = t.task_no \
         WHERE t.task_key = ?1";
    TASK_DEPENDENCIES: edge::child => DepRow =
        "SELECT {columns} FROM edge e JOIN task t ON t.task_no = e.parent \
         WHERE e.child = +?1 ORDER BY t.task_key";
    TASK_HISTORY: (attempt::task_no, Computed<u32>) => AttemptRow =
        "SELECT {columns} FROM attempt a WHERE a.task_no = +?1 ORDER BY a.attempt DESC LIMIT +?2";
    /// The outcomes of the dependencies of a task whose keys come later than `?2`.
    INPUTS: (edge::child, Text, Computed<u32>) => Input = until!(
        "SELECT e.parent AS no, t.task_key AS place FROM edge e JOIN task t ON t.task_no = e.parent \
         WHERE e.child = +?1 AND t.task_key > ?2 ORDER BY t.task_key LIMIT +?3",
        ("task_body", "task_no", ITEM_SIZE),
        stepwell_core::decimal!(PAGE_BYTES),
        "SELECT {columns} FROM chosen c CROSS JOIN edge e ON e.child = +?1 AND e.parent = c.no \
         CROSS JOIN task t ON t.task_no = c.no CROSS JOIN task_body b ON b.task_no = c.no"
    );
    EVENTS_AFTER: (event::seq, Computed<u32>) => EventRow = events_until!(
        "SELECT seq AS no, seq AS place FROM event WHERE seq > ?1 ORDER BY seq LIMIT +?2"
    );
}

/// Answers a query. The caller has opened a transaction, so that all statements see the same
/// state.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn view<C: Connection>(db: &C, query: &Query) -> Result<View, Error<C::Error>> {
    let found = GRAPH
        .first(db, ())?
        .filter(|graph| graph.state != GraphState::Deleting);
    if let Query::Inputs {
        caller,
        after,
        limit,
        now,
    } = query
    {
        let no = TASK_NO.first(db, &caller.task)?;
        let running = match &no {
            Some(no) => ATTEMPT.first(db, (no, &caller.attempt))?,
            None => None,
        };
        if let Err(reject) = admit_inputs(found.as_ref(), running.as_ref(), caller, *now) {
            return Ok(View::Refused(reject));
        }
        let after = after.as_deref().unwrap_or("");
        let inputs = match &no {
            Some(no) => INPUTS.read(db, (no, after, &(limit + 1)))?,
            None => Vec::new(),
        };
        return Ok(View::Inputs(Page::cut(inputs, *limit, Input::size)));
    }
    let Some(found) = found else {
        return Ok(View::Missing);
    };
    Ok(match query {
        Query::Graph => {
            let mut numbers = [0; 9];
            for (state, count) in STATE_COUNTS.read(db, ())? {
                numbers[state as usize] = count;
            }
            View::Graph(found, numbers)
        }
        Query::Tasks {
            state,
            after,
            limit,
        } => {
            let more = limit + 1;
            let items = match state {
                Some(state) => TASK_ITEMS_IN.read(db, (after, &more, state)),
                None => TASK_ITEMS.read(db, (after, &more)),
            };
            View::Tasks(Page::cut(items?, *limit, TaskItem::size))
        }
        Query::Task(key) => {
            let Some((item, payload)) = TASK_DETAIL.first(db, key)? else {
                return Ok(View::Missing);
            };
            let no = item.task.task_no;
            View::Task(Box::new(TaskDetail {
                item,
                payload,
                deps: TASK_DEPENDENCIES.read(db, &no)?,
                history: TASK_HISTORY.read(db, (&no, &HISTORY))?,
            }))
        }
        Query::Events { after, limit } => {
            let mut events = EVENTS_AFTER.read(db, (after, limit))?;
            events.truncate(batch_len(&events, PAGE_BYTES));
            View::Events(found, events)
        }
        Query::Inputs { .. } => View::Missing,
    })
}
