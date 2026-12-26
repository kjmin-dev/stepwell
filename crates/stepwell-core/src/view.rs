//! Reading a graph without changing it.
//!
//! Every storage answers a [`Query`] from one consistent snapshot.

use std::sync::Arc;

use crate::graph::{Caller, DepRow, Reject, admit_inputs};
use crate::memory::GraphData;
use crate::model::{AttemptRow, Bytes, EventRow, GraphRow, GraphState, Millis, TaskRow, TaskState};
use crate::{Name, constants::PAGE_BYTES};

/// Attempts in the history of a task.
pub const HISTORY: u32 = 100;

/// Bytes that a list counts for each item in addition to its result and error.
pub const ITEM_OVERHEAD: usize = 300;

/// What to read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Query {
    /// The graph and the number of tasks in each state.
    Graph,
    /// Tasks in submission order.
    Tasks {
        /// Only tasks in this state.
        state: Option<TaskState>,
        /// Only tasks with a higher number.
        after: u32,
        /// Highest number of tasks.
        limit: u32,
    },
    /// One task with everything that belongs to it.
    Task(Name),
    /// Events that were not acknowledged.
    Events {
        /// Only events with a higher number.
        after: i64,
        /// Highest number of events.
        limit: u32,
    },
    /// The outcomes of the dependencies of a running attempt.
    Inputs {
        /// The executor.
        caller: Caller,
        /// Only dependencies with a later key.
        after: Option<Name>,
        /// Highest number of dependencies.
        limit: u32,
        /// The current time.
        now: Millis,
    },
}

/// A task in a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskItem {
    /// The task.
    pub task: TaskRow,
    /// The stored result.
    pub result: Option<Bytes>,
    /// The JSON object of the last error.
    pub error: Option<Arc<str>>,
}

/// A task with everything that belongs to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskDetail {
    /// The task.
    pub item: TaskItem,
    /// The payload.
    pub payload: Bytes,
    /// Dependencies in the order of their keys.
    pub deps: Vec<DepRow>,
    /// The last [`HISTORY`] attempts, newest first.
    pub history: Vec<AttemptRow>,
}

/// The outcome of a dependency.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Input {
    /// The dependency and its state.
    pub dep: DepRow,
    /// Its stored result.
    pub result: Option<Bytes>,
    /// The JSON object of its last error.
    pub error: Option<Arc<str>>,
}

/// A part of a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    /// The items.
    pub items: Vec<T>,
    /// Whether there may be more.
    pub has_more: bool,
}

/// The answer to a [`Query`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum View {
    /// The graph or the task does not exist.
    Missing,
    /// Answer to [`Query::Graph`].
    Graph(GraphRow, [u32; 9]),
    /// Answer to [`Query::Tasks`].
    Tasks(Page<TaskItem>),
    /// Answer to [`Query::Task`].
    Task(Box<TaskDetail>),
    /// Answer to [`Query::Events`].
    Events(GraphRow, Vec<EventRow>),
    /// Answer to [`Query::Inputs`].
    Inputs(Page<Input>),
    /// The attempt may not read its inputs.
    Refused(Reject),
}

impl<T> Page<T> {
    /// Cuts a list after `limit` items or 1 MiB. If there are more items than that, `items`
    /// contains at least one of them.
    pub fn cut(mut items: Vec<T>, limit: u32, size: impl Fn(&T) -> usize) -> Self {
        let mut bytes = 0;
        let fitting = items.iter().take_while(|item| {
            bytes += size(item) + ITEM_OVERHEAD;
            bytes <= PAGE_BYTES
        });
        let count = fitting.count().max(1).min(limit as usize);
        let has_more = items.len() > count;
        items.truncate(count);
        Self { items, has_more }
    }
}

impl TaskItem {
    /// Bytes of the result and the error.
    pub fn size(&self) -> usize {
        self.result.as_ref().map_or(0, |result| result.len())
            + self.error.as_ref().map_or(0, |error| error.len())
    }
}

impl Input {
    /// Bytes of the result and the error.
    pub fn size(&self) -> usize {
        self.result.as_ref().map_or(0, |result| result.len())
            + self.error.as_ref().map_or(0, |error| error.len())
    }
}

impl GraphData {
    /// Answers a query.
    pub fn view(&self, query: &Query) -> View {
        let graph = self
            .graph
            .as_ref()
            .filter(|graph| graph.state != GraphState::Deleting);
        let item = |task: &TaskRow| {
            let body = &self.bodies[&task.task_no];
            TaskItem {
                task: task.clone(),
                result: body.result.clone(),
                error: body.error.clone(),
            }
        };
        if let Query::Inputs {
            caller,
            after,
            limit,
            now,
        } = query
        {
            let task = self.task(&caller.task);
            let attempt = task.and_then(|t| self.attempts.get(&(t.task_no, caller.attempt)));
            if let Err(reject) = admit_inputs(graph, attempt, caller, *now) {
                return View::Refused(reject);
            }
            let inputs = task
                .map_or_else(Vec::new, |task| self.deps(task.task_no))
                .into_iter()
                .filter(|dep| after.as_ref().is_none_or(|after| dep.key > *after))
                .take(*limit as usize + 1)
                .map(|dep| {
                    let body = self.task(&dep.key).map(|task| &self.bodies[&task.task_no]);
                    Input {
                        result: body.and_then(|body| body.result.clone()),
                        error: body.and_then(|body| body.error.clone()),
                        dep,
                    }
                });
            return View::Inputs(Page::cut(inputs.collect(), *limit, Input::size));
        }
        let Some(graph) = graph else {
            return View::Missing;
        };
        match query {
            Query::Graph => View::Graph(graph.clone(), self.counts()),
            Query::Tasks {
                state,
                after,
                limit,
            } => {
                let tasks = self
                    .tasks
                    .range(after + 1..)
                    .map(|(_, task)| task)
                    .filter(|task| state.is_none_or(|state| task.state == state))
                    .take(*limit as usize + 1);
                View::Tasks(Page::cut(tasks.map(item).collect(), *limit, TaskItem::size))
            }
            Query::Task(key) => {
                let Some(task) = self.task(key) else {
                    return View::Missing;
                };
                let no = task.task_no;
                let attempts = self.attempts.range((no, 0)..=(no, u32::MAX)).rev();
                View::Task(Box::new(TaskDetail {
                    item: item(task),
                    payload: self.bodies[&no].payload.clone(),
                    deps: self.deps(no),
                    history: attempts
                        .take(HISTORY as usize)
                        .map(|(_, row)| row.clone())
                        .collect(),
                }))
            }
            Query::Events { after, limit } => {
                let events: Vec<EventRow> = self
                    .events
                    .range(after.saturating_add(1)..)
                    .take(*limit as usize)
                    .map(|(_, event)| event.clone())
                    .collect();
                let events = events[..crate::event::batch_len(&events, PAGE_BYTES)].to_vec();
                View::Events(graph.clone(), events)
            }
            Query::Inputs { .. } => View::Missing,
        }
    }
}
