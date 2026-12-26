//! Transactions of graphs and pools.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use stepwell_core::columns::Computed;
use stepwell_core::columns::tables::{graph, pool as pool_table};
use stepwell_core::graph::Graph;
use stepwell_core::memory::{Committed, GraphData, PoolData};
use stepwell_core::pool::{self, Pool};
use stepwell_core::{Context, Millis, Name, Step, Unit, UnitId, UnitKind};

use crate::batch::{BEGIN, CLOCK, COMMIT, Each, Query, Statement, Write, Writes};
use crate::driver::{Connections, Lease, Options, Row};
use crate::error::Result;
use crate::statement::{Int, Ints, Select, Text, statements};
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

/// The namespace and the ID of a graph or pool.
type Names = (Computed<Name>, Computed<Name>);
/// Its number, its names, and the time of its next timer.
type Timer = (Computed<i64>, Names, Computed<Millis>);

/// The statements for the table with one row for each graph, or that for each pool.
pub(crate) struct Parent {
    /// The number of the graph or pool with a namespace and an ID.
    find: &'static Select<(Text, Text), Computed<i64>>,
    /// Waits until no other transaction uses the row.
    lock: &'static Select<Int, Computed<i64>>,
    /// The time of the next timer.
    wake_at: &'static Select<Int, Computed<Option<Millis>>>,
    /// Whether any timer is due.
    any_due: &'static Select<Int, Computed<i64>>,
    /// Timers that are due and that no other instance is looking at.
    due: &'static Select<(Int, Int), Timer>,
    /// Moves timers to a later time.
    delay: &'static Select<(Int, Ints), ()>,
    /// The names of all of them, from the oldest to the newest.
    all: &'static Select<(), Names>,
}

macro_rules! parent {
    ($(#[$doc:meta])* $module:ident, $table:literal) => {
        $(#[$doc])*
        pub(crate) mod $module {
            use super::*;

            statements! { ALL;
                FIND: (Text, Text) => Computed<i64> = concat!(
                    "SELECT ", $table, "_no FROM ", $table,
                    " WHERE namespace = $1 AND ", $table, "_id = $2"
                );
                LOCK: Int => Computed<i64> = concat!(
                    "SELECT ", $table, "_no FROM ", $table, " WHERE ", $table, "_no = $1 FOR UPDATE"
                );
                WAKE_AT: Int => Computed<Option<Millis>> =
                    concat!("SELECT wake_at FROM ", $table, " WHERE ", $table, "_no = $1");
                ANY_DUE: Int => Computed<i64> = concat!(
                    "SELECT ", $table, "_no FROM ", $table, " WHERE wake_at <= $1 LIMIT 1"
                );
                DUE: (Int, Int) => Timer = concat!(
                    "SELECT ", $table, "_no, namespace, ", $table, "_id, wake_at FROM ", $table,
                    " WHERE wake_at <= $1 ORDER BY wake_at LIMIT $2 FOR UPDATE SKIP LOCKED"
                );
                DELAY: (Int, Ints) => () = concat!(
                    "UPDATE ", $table, " SET wake_at = $1 WHERE ", $table, "_no = ANY($2)"
                );
                NAMES: () => Names = concat!(
                    "SELECT namespace, ", $table, "_id FROM ", $table, " ORDER BY ", $table, "_no"
                );
            }

            pub(crate) static PARENT: Parent = Parent {
                find: &FIND,
                lock: &LOCK,
                wake_at: &WAKE_AT,
                any_due: &ANY_DUE,
                due: &DUE,
                delay: &DELAY,
                all: &NAMES,
            };
        }
    };
}

parent! {
    /// The table `graph`.
    graphs, "graph"
}
parent! {
    /// The table `pool`.
    pools, "pool"
}

fn parent(kind: UnitKind) -> &'static Parent {
    match kind {
        UnitKind::Graph => &graphs::PARENT,
        UnitKind::Pool => &pools::PARENT,
    }
}

statements! { ALL;
    /// Graphs of a namespace after an ID, without those that are being deleted.
    LIST_GRAPHS: (Text, Text, Int) => (graph::graph_id, graph::incarnation, graph::owner) =
        "SELECT {columns} FROM graph \
         WHERE namespace = $1 AND graph_id > $2 AND state <> 3 ORDER BY graph_id LIMIT $3";
    /// Pools of a namespace after a name.
    LIST_POOLS: (Text, Text, Int) => pool_table::pool_id =
        "SELECT {columns} FROM pool \
         WHERE namespace = $1 AND pool_id > $2 ORDER BY pool_id LIMIT $3";
}

/// The time of the next timer.
pub(crate) enum Wake {
    /// The time, and the statement that stores it.
    Known(Option<Millis>, Statement<'static>),
    /// The statement computes the time from the rows.
    Computed(Statement<'static>),
}

/// How the rows of a state machine are read and written.
pub(crate) trait Machine: Unit {
    /// The table with one row for each graph or pool.
    const PARENT: &'static Parent;
    /// The queries for rows of the graph or pool with this number.
    fn queries(no: i64, loads: &[Self::Load]) -> Vec<Query<'_, Self::Rows>>;
    /// Stores the time of the next timer after the last step.
    fn wake(&self, no: i64) -> Wake;
    /// The new row, if the change creates a graph or pool.
    fn inserted(change: &Self::Change) -> Option<Write<'_>>;
    /// Whether the change deletes the graph.
    fn is_erase(change: &Self::Change) -> bool;
    /// Adds a change to the statements.
    fn write<'a>(change: &'a Self::Change, writes: &mut Writes<'a>);
    /// Adds what a command changes in the database.
    #[allow(
        clippy::trivially_copy_pass_by_ref,
        reason = "a row borrows its values"
    )]
    fn write_command<'a>(command: &'a Self::Command, now: &'a Millis, writes: &mut Writes<'a>);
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

/// Separates the statements from what happens to their rows.
fn split<R>(queries: Vec<Query<'_, R>>) -> (Vec<Statement<'_>>, Vec<Each<R>>) {
    let parts = queries.into_iter();
    parts.map(|query| (query.statement, query.each)).unzip()
}

fn collect<R: Default>(each: &[Each<R>], answers: &[Vec<Row>]) -> Result<R> {
    let mut rows = R::default();
    for (add, answer) in each.iter().zip(answers) {
        for row in answer {
            add(row, &mut rows).map_err(Error::Corrupt)?;
        }
    }
    Ok(rows)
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
        self.read(Vec::new()).await.map(drop)
    }

    /// Checks that the database answers.
    ///
    /// # Errors
    ///
    /// Fails if it does not.
    pub async fn ping(&self) -> Result<()> {
        let mut connection = self.connection().await?;
        let answers = connection.run(&[CLOCK.with(())]).await?;
        self.learn_clock(&answers[0])?;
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

    fn learn_clock(&self, rows: &[Row]) -> Result<Millis> {
        let Some(now) = CLOCK.first(rows)? else {
            return Ok(self.now());
        };
        self.ahead.store(now - local_now(), Ordering::Relaxed);
        Ok(now)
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
    pub(crate) async fn read(&self, statements: Vec<Statement<'_>>) -> Result<Vec<Vec<Row>>> {
        let mut connection = self.connection().await?;
        let mut all = vec![Statement::BeginRead];
        all.extend(statements);
        all.push(COMMIT.with(()));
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

    /// Runs queries that see the same state, and collects their rows.
    async fn collect<R: Default>(&self, queries: Vec<Query<'_, R>>) -> Result<R> {
        let (statements, each) = split(queries);
        collect(&each, &self.read(statements).await?)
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
    fn find(id: &UnitId) -> Statement<'_> {
        parent(id.kind).find.with((&id.namespace, &id.name))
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
        match self.run(&mut open, id, events, context, !rollback).await {
            Ok(committed) => {
                if rollback {
                    open.connection.roll_back().await;
                    self.set_number(id, None);
                    return Ok(committed);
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
        let mut begin = vec![BEGIN.with(())];
        for _ in 0..3 {
            if open.no.is_none() {
                begin.push(Self::find(id));
                // Without a row there is nothing to lock, and this is the time of the transaction.
                begin.push(CLOCK.with(()));
                let answers = open.connection.run(&begin).await?;
                let clock = begin.len() - 1;
                begin.clear();
                open.now = self.learn_clock(&answers[clock])?;
                open.no = U::PARENT.find.first(&answers[clock - 1])?;
            }
            let Some(no) = open.no else {
                return Ok(U::Rows::default());
            };
            begin.push(U::PARENT.lock.with(no));
            begin.push(CLOCK.with(()));
            let skip = begin.len();
            let (queries, each) = split(U::queries(no, loads));
            begin.extend(queries);
            let answers = open.connection.run(&begin).await?;
            begin.clear();
            open.now = self.learn_clock(&answers[skip - 1])?;
            if !answers[skip - 2].is_empty() {
                return collect(&each, &answers[skip..]);
            }
            // The row was deleted. Another one with the same name may exist.
            open.no = None;
        }
        Err(Error::Conflict(
            "the graph was deleted and created repeatedly".into(),
        ))
    }

    /// Runs a transaction. The commit is sent together with the last changes, so an error can mean
    /// that it is unknown whether they were stored.
    async fn run<U: Database>(
        &self,
        open: &mut Open<'_>,
        id: &UnitId,
        events: &[U::Event],
        context: &(dyn Fn(Millis) -> Context + Sync),
        commit: bool,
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
                    let (queries, each) = split(queries);
                    statements.extend(queries);
                    let answers = open.connection.run(&statements).await?;
                    rows = collect(&each, &answers[skip..])?;
                }
                Step::Commit {
                    changes,
                    loads,
                    mut commands,
                    replies,
                    notes,
                } => {
                    let mut statements = self.write::<U>(open, &changes).await?;
                    let mut wake_at = None;
                    let mut timer = None;
                    let mut each = Vec::new();
                    let now = open.now;
                    if let Some(no) = open.no {
                        let mut writes = Writes::default();
                        for command in &commands {
                            U::write_command(command, &now, &mut writes);
                        }
                        statements.extend(writes.into_statements(no));
                        match unit.wake(no) {
                            Wake::Known(at, store) => {
                                wake_at = at;
                                statements.push(store);
                            }
                            Wake::Computed(store) => {
                                timer = Some(statements.len() + 1);
                                statements.extend([store, U::PARENT.wake_at.with(no)]);
                            }
                        }
                        let (queries, loaded) = split(U::queries(no, &loads));
                        each = loaded;
                        statements.extend(queries);
                    }
                    let end = statements.len();
                    if commit {
                        statements.push(COMMIT.with(()));
                    }
                    let answers = open.connection.run(&statements).await?;
                    drop(statements);
                    if let Some(at) = timer {
                        wake_at = U::PARENT.wake_at.first(&answers[at])?.flatten();
                    }
                    let rows = collect(&each, &answers[end - each.len()..end])?;
                    // These commands change nothing in the database.
                    commands.extend(unit.last_commands(rows));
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
                statements.push(Statement::InsertParent(row));
                let answers = open.connection.run(&statements).await?;
                statements.clear();
                // Both databases return it like the statement that finds it.
                let inserted = answers.last().map(|rows| U::PARENT.find.first(rows));
                open.no = inserted.transpose()?.flatten();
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
        for kind in [UnitKind::Graph, UnitKind::Pool] {
            units.extend(repeat!(self, self.due_in(kind))?);
        }
        Ok(units)
    }

    async fn due_in(&self, kind: UnitKind) -> Result<Vec<(UnitId, Millis)>> {
        let now = self.now();
        let parent = parent(kind);
        // Usually nothing is due, and then no transaction is necessary.
        let mut connection = self.connection().await?;
        let answers = connection.run(&[parent.any_due.with(now)]).await;
        match answers {
            Ok(answers) if answers[0].is_empty() => {
                connection.release();
                return Ok(Vec::new());
            }
            Ok(_) => {}
            Err(error) => return Err(self.failed(connection, error).await),
        }
        let select = parent.due.with((now, i64::from(DUE)));
        let rows = match connection.run(&[BEGIN.with(()), select]).await {
            Ok(mut answers) => answers.pop().unwrap_or_default(),
            Err(error) => return Err(self.failed(connection, error).await),
        };
        let mut units = Vec::with_capacity(rows.len());
        let mut numbers = Vec::with_capacity(rows.len());
        for (no, (namespace, name), wake_at) in parent.due.rows(&rows)? {
            let unit = UnitId {
                kind,
                namespace,
                name,
            };
            self.set_number(&unit, Some(no));
            units.push((unit, wake_at));
            numbers.push(no);
        }
        let update = parent.delay.with((now + DUE_DELAY, numbers));
        match connection.run(&[update, COMMIT.with(())]).await {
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
        self.collect(crate::pool::queries(no, Some(&[]))).await
    }

    pub(crate) async fn lookup(&self, id: &UnitId) -> Result<Option<i64>> {
        if let Some(no) = self.number(id) {
            return Ok(Some(no));
        }
        let answers = self.read(vec![Self::find(id)]).await?;
        let no = parent(id.kind).find.first(&answers[0])?;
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
        let list = LIST_GRAPHS.with((of, after, i64::from(limit)));
        let answers = self.read(vec![list]).await?;
        let rows = LIST_GRAPHS.rows(&answers[0])?.into_iter();
        Ok(rows
            .map(|(graph, incarnation, owner)| GraphEntry {
                graph,
                incarnation,
                owner,
            })
            .collect())
    }

    /// Pools of a namespace after the given name.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn pools(&self, of: &Name, after: &str, limit: u32) -> Result<Vec<Name>> {
        let list = LIST_POOLS.with((of, after, i64::from(limit)));
        let answers = self.read(vec![list]).await?;
        LIST_POOLS.rows(&answers[0])
    }

    /// All graphs or all pools of all namespaces, from the oldest to the newest.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn all(&self, kind: UnitKind) -> Result<Vec<UnitId>> {
        let all = parent(kind).all;
        let answers = self.read(vec![all.with(())]).await?;
        let rows = all.rows(&answers[0])?.into_iter();
        Ok(rows
            .map(|(namespace, name)| UnitId {
                kind,
                namespace,
                name,
            })
            .collect())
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
        self.collect(crate::view::dump(no)).await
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
        self.collect(crate::pool::queries(no, None)).await
    }
}
