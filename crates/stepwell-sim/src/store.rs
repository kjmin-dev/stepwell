//! Where the simulated engine keeps its rows.

use std::fmt::Debug;

use stepwell_core::graph::{self, Caller, Graph};
use stepwell_core::memory::{Committed, GraphData, Memory, PoolData};
use stepwell_core::model::TaskState;
use stepwell_core::pool::{self, Pool};
use stepwell_core::view::{Query, View};
use stepwell_core::{Context, Millis, UnitId};

/// Runs transactions. The simulator reads the rows in memory for its checks.
pub trait Store {
    /// Runs events of a graph. With `rollback`, the transaction fails before the commit and is
    /// started again.
    fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Graph>;
    /// Runs events of a pool.
    fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Pool>;
    /// The current rows.
    fn memory(&mut self) -> &mut Memory;
    /// Called when the run has ended without a failure.
    fn finish(&mut self) {}
}

impl Store for Memory {
    fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Graph> {
        if rollback {
            self.clone().graph(id, events.clone(), context);
        }
        self.graph(id, events, context)
    }

    fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Pool> {
        if rollback {
            self.clone().pool(id, events.clone(), context);
        }
        self.pool(id, events, context)
    }

    fn memory(&mut self) -> &mut Memory {
        self
    }
}

/// A database under test.
pub trait Database {
    /// Runs events of a graph.
    fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Graph>;
    /// Runs events of a pool.
    fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Pool>;
    /// All rows of a graph.
    fn graph_data(&mut self, id: &UnitId) -> GraphData;
    /// Answers a query.
    fn view(&mut self, id: &UnitId, query: &Query) -> View;
    /// All rows of a pool.
    fn pool_data(&mut self, id: &UnitId) -> PoolData;
}

/// Runs every transaction in memory and in a database, and compares the outcomes.
pub struct Shadow<D> {
    memory: Memory,
    database: D,
    transactions: usize,
}

impl<D: Database> Shadow<D> {
    /// Starts with an empty database.
    pub fn new(database: D) -> Self {
        Self {
            memory: Memory::default(),
            database,
            transactions: 0,
        }
    }

    /// Answers a query, and compares the answers.
    ///
    /// # Panics
    ///
    /// If the answers differ.
    pub fn view(&mut self, id: &UnitId, query: &Query) -> View {
        let expected = match self.memory.graphs.get(id) {
            Some(data) => data.view(query),
            None => GraphData::default().view(query),
        };
        let got = self.database.view(id, query);
        compare("the views", id, &got, &expected);
        expected
    }

    /// Compares a page of every list.
    fn compare_views(&mut self, id: &UnitId, now: Millis) {
        let Some(data) = self.memory.graphs.get(id) else {
            return;
        };
        let (limit, after) = (3, 0);
        let mut queries = vec![
            Query::Graph,
            Query::Tasks {
                state: Some(TaskState::Succeeded),
                after,
                limit,
            },
            Query::Tasks {
                state: None,
                after: 1,
                limit,
            },
            Query::Events { after: 0, limit },
        ];
        // Another task each time.
        let index = self.transactions / 10 % data.tasks.len().max(1);
        let task = data.tasks.values().nth(index);
        queries.extend(task.map(|task| Query::Task(task.task_key.clone())));
        let mut running = data.attempts.values().filter_map(|attempt| {
            Some(Query::Inputs {
                caller: Caller {
                    incarnation: data.graph.as_ref()?.incarnation,
                    task: data.tasks.get(&attempt.task_no)?.task_key.clone(),
                    attempt: attempt.attempt,
                    executor: attempt.executor.clone()?,
                },
                after: None,
                limit,
                now,
            })
        });
        queries.extend(running.next_back());
        for query in queries {
            self.view(id, &query);
        }
    }

    /// The database.
    pub fn into_database(self) -> D {
        self.database
    }

    /// Rows are compared for every tenth transaction, and all of them at the end.
    fn is_sampled(&mut self) -> bool {
        self.transactions += 1;
        self.transactions.is_multiple_of(10)
    }
}

/// Fails with a readable difference.
fn compare<T: Debug + PartialEq>(what: &str, id: &UnitId, database: &T, memory: &T) {
    if database != memory {
        let (database, memory) = (format!("{database:#?}"), format!("{memory:#?}"));
        let difference: Vec<String> = database
            .lines()
            .zip(memory.lines())
            .enumerate()
            .filter(|(_, (a, b))| a != b)
            .take(12)
            .map(|(no, (a, b))| format!("{no}: database {} | memory {}", a.trim(), b.trim()))
            .collect();
        panic!("{what} of {id} differ:\n{}", difference.join("\n"));
    }
}

impl<D: Database> Store for Shadow<D> {
    fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Graph> {
        let expected = self.memory.graph(id, events.clone(), context);
        let got = self.database.graph(id, events, context, rollback);
        compare("the commands", id, &got.commands, &expected.commands);
        compare("the replies", id, &got.replies, &expected.replies);
        compare("the notes", id, &got.notes, &expected.notes);
        compare("the timers", id, &got.wake_at, &expected.wake_at);
        if self.is_sampled() {
            let rows = self.memory.graphs.get(id).map(|data| (**data).clone());
            compare(
                "the rows",
                id,
                &self.database.graph_data(id),
                &rows.unwrap_or_default(),
            );
            self.compare_views(id, context.now);
        }
        expected
    }

    fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Pool> {
        let expected = self.memory.pool(id, events.clone(), context);
        let got = self.database.pool(id, events, context, rollback);
        compare("the commands", id, &got.commands, &expected.commands);
        compare("the replies", id, &got.replies, &expected.replies);
        compare("the notes", id, &got.notes, &expected.notes);
        compare("the timers", id, &got.wake_at, &expected.wake_at);
        if self.is_sampled() {
            let rows = self.memory.pools.get(id).cloned().unwrap_or_default();
            compare("the rows", id, &self.database.pool_data(id), &rows);
        }
        expected
    }

    fn memory(&mut self) -> &mut Memory {
        &mut self.memory
    }

    fn finish(&mut self) {
        for (id, data) in &self.memory.graphs {
            compare("the rows", id, &self.database.graph_data(id), data);
        }
        for (id, data) in &self.memory.pools {
            compare("the rows", id, &self.database.pool_data(id), data);
        }
    }
}
