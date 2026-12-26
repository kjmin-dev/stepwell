//! Transactions of graphs and pools.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use stepwell_core::columns::{Row as _, Value, name};
use stepwell_core::graph::Graph;
use stepwell_core::memory::{Committed, GraphData, PoolData};
use stepwell_core::pool::{self, Pool};
use stepwell_core::{Context, Millis, Name, Step, Unit, UnitId, UnitKind};

use crate::batch::{Query, Statement, Write, Writes};
use crate::driver::{Connections, Lease, Options, Row};
use crate::error::Result;
use crate::tables::{Kind, Table};
use crate::{Error, migrate};

/// How often a transaction is tried if others are in the way.
pub(crate) const TRIES: u32 = 8;
/// Numbers of graphs and pools that are remembered.
const NUMBERS: usize = 100_000;
/// Units that one instance wakes at once.
const DUE: u32 = 100;
/// Time after which another instance wakes a unit if this one does not.
const DUE_DELAY: Millis = 60_000;

/// Runs a transaction again if another one was in the way.
macro_rules! repeat {
    ($shared:expr, $run:expr) => {{
        let mut tries = 0;
        loop {
            match $run.await {
                Err(Error::Conflict(_)) if tries < crate::database::TRIES => {
                    tries += 1;
                    $shared
                        .repeated
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let delay = std::time::Duration::from_millis(u64::from(tries * tries) * 2);
                    tokio::time::sleep(delay).await;
                }
                result => break result,
            }
        }
    }};
}
pub(crate) use repeat;

/// How the rows of a state machine are read and written.
pub(crate) trait Machine: Unit {
    /// The table with one row for each graph or pool.
    const PARENT: &'static Table;
    /// Stores the time of the next timer from other tables.
    const WAKE: &'static str;
    /// Includes the timers in the row itself.
    const WAKE_SELF: &'static str;

    /// The queries for rows of the graph or pool with this number.
    fn queries(no: i64, loads: &[Self::Load]) -> Vec<Query<'_, Self::Rows>>;
    /// The columns of a new graph or pool, if the change creates one.
    fn inserted(change: &Self::Change) -> Option<Vec<Value<'_>>>;
    /// Whether the change deletes the graph.
    fn is_erase(change: &Self::Change) -> bool;
    /// Adds a change to the statements.
    fn write<'a>(change: &'a Self::Change, writes: &mut Writes<'a>);
    /// Adds what a command changes in the database.
    fn write_command<'a>(command: &'a Self::Command, now: Millis, writes: &mut Writes<'a>);
}

/// A state machine whose rows can be stored in a shared database.
#[allow(private_bounds, reason = "only graphs and pools implement it")]
pub trait Database: Machine {}

impl Database for Graph {}
impl Database for Pool {}

/// An entry in the list of graphs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphEntry {
    /// ID of the graph.
    pub graph: Name,
    /// The incarnation.
    pub incarnation: Millis,
    /// The owner.
    pub owner: Name,
}

/// A database that several servers share.
pub struct Shared {
    connections: Connections,
    /// Numbers of graphs and pools. A number is never used again, so an old entry finds no row.
    numbers: Mutex<HashMap<UnitId, i64>>,
    /// How far the clock of the database is ahead of the clock of this computer.
    ahead: AtomicI64,
    pub(crate) repeated: AtomicU64,
}

/// The rows of a transaction that is open.
struct Open<'a> {
    connection: Lease<'a>,
    no: Option<i64>,
    now: Millis,
}

fn local_now() -> Millis {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

fn first_int(rows: &[Row]) -> Option<i64> {
    rows.first()?.int(0)
}

fn convert<R: Default>(queries: &[Query<'_, R>], answers: Vec<Vec<Row>>) -> Result<R> {
    let mut rows = R::default();
    for (query, answer) in queries.iter().zip(answers) {
        for row in &answer {
            (query.each)(row, &mut rows).map_err(Error::Corrupt)?;
        }
    }
    Ok(rows)
}

fn to_statements<'a, R>(queries: &[Query<'a, R>]) -> Vec<Statement<'a>> {
    queries
        .iter()
        .map(|query| Statement::Sql(query.sql.clone(), query.params.clone()))
        .collect()
}

impl Shared {
    /// Prepares connections to a database.
    ///
    /// # Errors
    ///
    /// Fails if the options are invalid.
    pub fn new(options: &Options) -> Result<Self> {
        Ok(Self {
            connections: Connections::new(options)?,
            numbers: Mutex::default(),
            ahead: AtomicI64::new(0),
            repeated: AtomicU64::new(0),
        })
    }

    /// Checks the version, the settings and the schema of the database.
    ///
    /// # Errors
    ///
    /// Says what does not fit.
    pub async fn check(&self) -> Result<()> {
        let mut connection = self.connection().await?;
        migrate::check(&mut connection).await?;
        connection.release();
        self.read(&[]).await.map(drop)
    }

    /// Checks that the database answers.
    ///
    /// # Errors
    ///
    /// Fails if it does not.
    pub async fn ping(&self) -> Result<()> {
        let mut connection = self.connection().await?;
        let answers = connection.run(&[Statement::Clock]).await?;
        self.learn_clock(&answers[0]);
        connection.release();
        Ok(())
    }

    /// Transactions that were repeated because others were in the way.
    pub fn repeated(&self) -> u64 {
        self.repeated.load(Ordering::Relaxed)
    }

    /// The time of the database, as far as this instance knows it. It is good enough for
    /// everything except the transactions of graphs and pools, which read the clock themselves.
    pub fn now(&self) -> Millis {
        local_now() + self.ahead.load(Ordering::Relaxed)
    }

    fn learn_clock(&self, rows: &[Row]) -> Millis {
        let Some(now) = first_int(rows) else {
            return self.now();
        };
        self.ahead.store(now - local_now(), Ordering::Relaxed);
        now
    }

    pub(crate) async fn connection(&self) -> Result<Lease<'_>> {
        self.connections.get().await
    }

    /// Ends a transaction after an error.
    pub(crate) async fn failed(&self, connection: Lease<'_>, error: Error) -> Error {
        match error {
            Error::Conflict(_) | Error::Failed(_) => connection.roll_back().await,
            Error::Unavailable(_) => {
                // The other connections are probably broken too.
                self.connections.clear();
            }
            Error::Corrupt(_) | Error::Unsuitable(_) => {}
        }
        error
    }

    /// Runs statements that only read and see the same state.
    pub(crate) async fn read(&self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        let mut connection = self.connection().await?;
        let mut all = vec![Statement::BeginRead];
        all.extend(statements.iter().map(|statement| match statement {
            Statement::Sql(sql, params) => Statement::Sql(sql.clone(), params.clone()),
            _ => Statement::Clock,
        }));
        all.push(Statement::Commit);
        match connection.run(&all).await {
            Ok(mut answers) => {
                connection.release();
                answers.pop();
                answers.remove(0);
                Ok(answers)
            }
            Err(error) => Err(self.failed(connection, error).await),
        }
    }

    pub(crate) fn number(&self, id: &UnitId) -> Option<i64> {
        self.numbers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .copied()
    }

    pub(crate) fn set_number(&self, id: &UnitId, no: Option<i64>) {
        let mut numbers = self.numbers.lock().unwrap_or_else(PoisonError::into_inner);
        match no {
            Some(no) => {
                if numbers.len() >= NUMBERS {
                    numbers.clear();
                }
                numbers.insert(id.clone(), no);
            }
            None => {
                numbers.remove(id);
            }
        }
    }

    /// Statement that finds the number of a graph or pool by its name.
    pub(crate) fn find(id: &UnitId) -> Statement<'_> {
        let sql = match id.kind {
            UnitKind::Graph => "SELECT graph_no FROM graph WHERE namespace = $1 AND graph_id = $2",
            UnitKind::Pool => "SELECT pool_no FROM pool WHERE namespace = $1 AND pool_id = $2",
        };
        Statement::sql(
            sql,
            vec![id.namespace.as_str().into(), id.name.as_str().into()],
        )
    }

    /// Handles events in one transaction.
    ///
    /// # Errors
    ///
    /// Fails if the database fails. It is then unknown whether the events were handled, so the
    /// caller may repeat them.
    pub async fn transact<U: Database>(
        &self,
        id: &UnitId,
        events: &[U::Event],
        random: u64,
        token_key: u32,
    ) -> Result<Committed<U>> {
        let context = |now| Context::new(now, random, token_key);
        repeat!(self, self.try_transact(id, events, &context, false))
    }

    /// Handles events with a given context, for tests.
    ///
    /// # Errors
    ///
    /// Fails like [`Shared::transact`].
    pub async fn transact_with<U: Database>(
        &self,
        id: &UnitId,
        events: &[U::Event],
        context: Context,
        rollback: bool,
    ) -> Result<Committed<U>> {
        repeat!(self, self.try_transact(id, events, &|_| context, rollback))
    }

    async fn try_transact<U: Database>(
        &self,
        id: &UnitId,
        events: &[U::Event],
        context: &(dyn Fn(Millis) -> Context + Sync),
        rollback: bool,
    ) -> Result<Committed<U>> {
        let connection = self.connection().await?;
        let mut open = Open {
            connection,
            no: self.number(id),
            now: 0,
        };
        match self.run(&mut open, id, events, context).await {
            Ok(committed) => {
                if rollback {
                    open.connection.roll_back().await;
                    self.set_number(id, None);
                    return Ok(committed);
                }
                let statements = Vec::from([Statement::Commit]);
                if let Err(error) = open.connection.run(&statements).await {
                    return Err(self.failed(open.connection, error).await);
                }
                open.connection.release();
                self.set_number(id, open.no);
                Ok(committed)
            }
            Err(error) => {
                self.set_number(id, None);
                Err(self.failed(open.connection, error).await)
            }
        }
    }

    /// Locks the graph or pool and reads the first rows, usually with one round trip.
    async fn begin<U: Database>(
        &self,
        open: &mut Open<'_>,
        id: &UnitId,
        loads: &[U::Load],
    ) -> Result<U::Rows> {
        let mut begin = vec![Statement::Begin];
        for _ in 0..3 {
            if open.no.is_none() {
                begin.push(Self::find(id));
                let answers = open.connection.run(&begin).await?;
                begin.clear();
                open.no = answers.last().and_then(|rows| first_int(rows));
            }
            let Some(no) = open.no else {
                begin.push(Statement::Clock);
                let answers = open.connection.run(&begin).await?;
                open.now = self.learn_clock(answers.last().map_or(&[], |rows| rows));
                return Ok(U::Rows::default());
            };
            let Table { name, parent, .. } = U::PARENT;
            let queries = U::queries(no, loads);
            begin.push(Statement::sql(
                format!("SELECT {parent} FROM {name} WHERE {parent} = $1 FOR UPDATE"),
                vec![no.into()],
            ));
            begin.push(Statement::Clock);
            let skip = begin.len();
            begin.extend(to_statements(&queries));
            let mut answers = open.connection.run(&begin).await?;
            begin.clear();
            let rows = answers.split_off(skip);
            open.now = self.learn_clock(&answers[skip - 1]);
            if !answers[skip - 2].is_empty() {
                return convert(&queries, rows);
            }
            // The row was deleted. Another one with the same name may exist.
            open.no = None;
        }
        Err(Error::Conflict(
            "the graph was deleted and created repeatedly".into(),
        ))
    }

    async fn run<U: Database>(
        &self,
        open: &mut Open<'_>,
        id: &UnitId,
        events: &[U::Event],
        context: &(dyn Fn(Millis) -> Context + Sync),
    ) -> Result<Committed<U>> {
        // The first rows usually do not depend on the time, so they are read together with it.
        let mut unit = U::new(id.clone(), events.to_vec(), context(self.now()));
        let mut step = unit.step(U::Rows::default());
        let mut rows = match &step {
            Step::Load { loads, .. } => self.begin::<U>(open, id, loads).await?,
            Step::Commit { .. } => self.begin::<U>(open, id, &[]).await?,
        };
        let mut unit = U::new(id.clone(), events.to_vec(), context(open.now));
        let first = unit.step(U::Rows::default());
        let is_same = match (&step, &first) {
            (Step::Load { loads: guess, .. }, Step::Load { loads, .. }) => guess == loads,
            _ => false,
        };
        if is_same {
            step = unit.step(rows);
        } else {
            step = first;
        }
        loop {
            match step {
                Step::Load { changes, loads } => {
                    let mut statements = self.write::<U>(open, &changes).await?;
                    let skip = statements.len();
                    let queries = open.no.map_or_else(Vec::new, |no| U::queries(no, &loads));
                    statements.extend(to_statements(&queries));
                    let mut answers = open.connection.run(&statements).await?;
                    rows = convert(&queries, answers.split_off(skip))?;
                }
                Step::Commit {
                    changes,
                    commands,
                    replies,
                    notes,
                } => {
                    let mut statements = self.write::<U>(open, &changes).await?;
                    let Some(no) = open.no else {
                        open.connection.run(&statements).await?;
                        return Ok(Committed {
                            commands,
                            replies,
                            notes,
                            wake_at: None,
                        });
                    };
                    let mut writes = Writes::default();
                    for command in &commands {
                        U::write_command(command, open.now, &mut writes);
                    }
                    statements.extend(writes.into_statements(no));
                    let Table { name, parent, .. } = U::PARENT;
                    statements.push(Statement::sql(U::WAKE, vec![no.into()]));
                    statements.push(Statement::sql(U::WAKE_SELF, vec![no.into()]));
                    statements.push(Statement::sql(
                        format!("SELECT wake_at FROM {name} WHERE {parent} = $1"),
                        vec![no.into()],
                    ));
                    let answers = open.connection.run(&statements).await?;
                    let wake_at = answers.last().and_then(|rows| first_int(rows));
                    return Ok(Committed {
                        commands,
                        replies,
                        notes,
                        wake_at,
                    });
                }
            }
            step = unit.step(rows);
        }
    }

    /// The statements for changes. If a graph or pool is created, everything up to that runs at
    /// once, because the other rows need its number.
    async fn write<'a, U: Database>(
        &self,
        open: &mut Open<'_>,
        changes: &'a [U::Change],
    ) -> Result<Vec<Statement<'a>>> {
        let mut statements = Vec::new();
        let mut writes = Writes::default();
        for change in changes {
            if let Some(row) = U::inserted(change) {
                if let Some(no) = open.no {
                    statements.extend(std::mem::take(&mut writes).into_statements(no));
                }
                let columns = U::PARENT.all.into();
                let table = U::PARENT;
                statements.push(Statement::InsertParent(Write {
                    table,
                    kind: Kind::Insert,
                    columns,
                    rows: vec![row],
                }));
                let answers = open.connection.run(&statements).await?;
                statements.clear();
                open.no = answers.last().and_then(|rows| first_int(rows));
            } else {
                U::write(change, &mut writes);
                if U::is_erase(change)
                    && let Some(no) = open.no.take()
                {
                    statements.extend(std::mem::take(&mut writes).into_statements(no));
                }
            }
        }
        if let Some(no) = open.no {
            statements.extend(writes.into_statements(no));
        }
        Ok(statements)
    }

    /// Units whose timer is due, and the time of the timer. Other instances skip them for one minute.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn due(&self) -> Result<Vec<(UnitId, Millis)>> {
        let mut units = Vec::new();
        for (kind, table, id) in [
            (UnitKind::Graph, "graph", "graph_id"),
            (UnitKind::Pool, "pool", "pool_id"),
        ] {
            units.extend(repeat!(self, self.due_in(kind, table, id))?);
        }
        Ok(units)
    }

    async fn due_in(&self, kind: UnitKind, table: &str, id: &str) -> Result<Vec<(UnitId, Millis)>> {
        let now = self.now();
        // Usually nothing is due, and then no transaction is necessary.
        let some = Statement::sql(
            format!("SELECT {table}_no FROM {table} WHERE wake_at <= $1 LIMIT 1"),
            vec![now.into()],
        );
        let mut connection = self.connection().await?;
        let answers = connection.run(&[some]).await;
        match answers {
            Ok(answers) if answers[0].is_empty() => {
                connection.release();
                return Ok(Vec::new());
            }
            Ok(_) => {}
            Err(error) => return Err(self.failed(connection, error).await),
        }
        let select = Statement::sql(
            format!(
                "SELECT {table}_no, namespace, {id}, wake_at FROM {table} WHERE wake_at <= $1 \
 ORDER BY wake_at LIMIT $2 FOR UPDATE SKIP LOCKED"
            ),
            vec![now.into(), DUE.into()],
        );
        let rows = match connection.run(&[Statement::Begin, select]).await {
            Ok(mut answers) => answers.pop().unwrap_or_default(),
            Err(error) => return Err(self.failed(connection, error).await),
        };
        let mut units = Vec::with_capacity(rows.len());
        for row in &rows {
            let part = |column| name(row, column, "name").map_err(Error::Corrupt);
            let unit = UnitId {
                kind,
                namespace: part(1)?,
                name: part(2)?,
            };
            self.set_number(&unit, row.int(0));
            units.push((unit, row.int(3).unwrap_or(now)));
        }
        let numbers = rows.iter().filter_map(|row| row.int(0)).collect();
        let update = Statement::sql(
            format!("UPDATE {table} SET wake_at = $1 WHERE {table}_no = ANY($2)"),
            vec![(now + DUE_DELAY).into(), crate::batch::Param::Ints(numbers)],
        );
        match connection.run(&[update, Statement::Commit]).await {
            Ok(_) => {
                connection.release();
                Ok(units)
            }
            Err(error) => Err(self.failed(connection, error).await),
        }
    }

    /// Reads a pool. The rows are empty if it does not exist.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn pool(&self, id: &UnitId) -> Result<pool::Rows> {
        let Some(no) = self.lookup(id).await? else {
            return Ok(pool::Rows::default());
        };
        let queries = crate::pool::queries(no, Some(&[]));
        convert(&queries, self.read(&to_statements(&queries)).await?)
    }

    pub(crate) async fn lookup(&self, id: &UnitId) -> Result<Option<i64>> {
        if let Some(no) = self.number(id) {
            return Ok(Some(no));
        }
        let answers = self.read(&[Self::find(id)]).await?;
        let no = first_int(&answers[0]);
        if no.is_some() {
            self.set_number(id, no);
        }
        Ok(no)
    }

    /// Graphs of a namespace after the given ID.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn graphs(&self, of: &Name, after: &str, limit: u32) -> Result<Vec<GraphEntry>> {
        let sql = "SELECT graph_id, incarnation, owner FROM graph \
                   WHERE namespace = $1 AND graph_id > $2 AND state <> 3 ORDER BY graph_id LIMIT $3";
        let params = vec![of.as_str().into(), after.into(), limit.into()];
        let rows = self.read(&[Statement::sql(sql, params)]).await?.remove(0);
        let entry = |row: &Row| {
            Ok(GraphEntry {
                graph: name(row, 0, "graph.graph_id")?,
                incarnation: row.int(1).ok_or("graph.incarnation")?,
                owner: name(row, 2, "graph.owner")?,
            })
        };
        rows.iter()
            .map(entry)
            .collect::<std::result::Result<_, _>>()
            .map_err(Error::Corrupt)
    }

    /// Pools of a namespace after the given name.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn pools(&self, of: &Name, after: &str, limit: u32) -> Result<Vec<Name>> {
        let sql = "SELECT pool_id FROM pool \
                   WHERE namespace = $1 AND pool_id > $2 ORDER BY pool_id LIMIT $3";
        let params = vec![of.as_str().into(), after.into(), limit.into()];
        let rows = self.read(&[Statement::sql(sql, params)]).await?.remove(0);
        let names: std::result::Result<_, _> = rows
            .iter()
            .map(|row| name(row, 0, "pool.pool_id"))
            .collect();
        names.map_err(Error::Corrupt)
    }

    /// All graphs or all pools of all namespaces.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn all(&self, kind: UnitKind) -> Result<Vec<UnitId>> {
        let sql = match kind {
            UnitKind::Graph => "SELECT namespace, graph_id FROM graph ORDER BY graph_no",
            UnitKind::Pool => "SELECT namespace, pool_id FROM pool ORDER BY pool_no",
        };
        let rows = self.read(&[Statement::sql(sql, vec![])]).await?.remove(0);
        let unit = |row: &Row| {
            Ok(UnitId {
                kind,
                namespace: name(row, 0, "namespace")?,
                name: name(row, 1, "name")?,
            })
        };
        rows.iter()
            .map(unit)
            .collect::<std::result::Result<_, _>>()
            .map_err(Error::Corrupt)
    }

    /// All rows of a graph, for tests.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn dump_graph(&self, id: &UnitId) -> Result<GraphData> {
        self.set_number(id, None);
        let Some(no) = self.lookup(id).await? else {
            return Ok(GraphData::default());
        };
        let queries = crate::view::dump(no);
        convert(&queries, self.read(&to_statements(&queries)).await?)
    }

    /// All rows of a pool, for tests.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn dump_pool(&self, id: &UnitId) -> Result<PoolData> {
        let Some(no) = self.lookup(id).await? else {
            return Ok(PoolData::default());
        };
        let queries = crate::pool::queries(no, None);
        convert(&queries, self.read(&to_statements(&queries)).await?)
    }
}
