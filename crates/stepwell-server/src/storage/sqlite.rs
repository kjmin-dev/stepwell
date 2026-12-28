//! One SQLite file for each graph and pool, and a catalog of all of them.

use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::thread::JoinHandle;

use rusqlite::{Connection, TransactionBehavior};
use sha2::{Digest, Sha256};
use stepwell_core::graph::{Dispatch, Graph};
use stepwell_core::memory::{Committed, GraphData};
use stepwell_core::pool::{self, Pool};
use stepwell_core::view::{Query, View};
use stepwell_core::{Millis, Name, UnitId, UnitKind};
use stepwell_protocol::GraphEntry;
use stepwell_sqlite::catalog::{self, Entry};
use stepwell_sqlite::schema::{self, Kind};
use stepwell_sqlite::{
    Stored, deleting, granted, identity, incarnation, interrupted_push, read_pool, transact,
    transact_absent, view,
};
use tokio::sync::{Semaphore, oneshot};

use super::{Machine, Result, StorageError, context, now};

/// Time after which an unused database is closed.
const IDLE: Millis = 60_000;
/// Time after which an unused database frees memory, or is closed if its timer comes much later.
const REST: Millis = 5_000;
/// Transactions that run at the same time. Most of their time is spent on waiting for the disk.
const PARALLEL: usize = 64;

impl From<rusqlite::Error> for StorageError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Failed(error.to_string())
    }
}

impl From<stepwell_sqlite::Error<rusqlite::Error>> for StorageError {
    fn from(error: stepwell_sqlite::Error<rusqlite::Error>) -> Self {
        match error {
            stepwell_sqlite::Error::Outdated { .. } => Self::Outdated(error.to_string()),
            error => Self::Failed(error.to_string()),
        }
    }
}

struct Open {
    database: Mutex<Option<Connection>>,
    used_at: AtomicI64,
    /// The next timer after the last transaction, or 0 if there was none since the start.
    wake_at: AtomicI64,
    /// Whether it has freed its memory after the last use.
    is_resting: AtomicBool,
    /// Held by the caller whose turn it is. The others wait here, not on a blocking thread.
    turn: Arc<tokio::sync::Mutex<()>>,
}

type Apply = Box<dyn FnOnce(&Connection) -> Result<()> + Send>;

/// A change of the catalog, and who waits for it.
struct Change {
    apply: Apply,
    done: Option<oneshot::Sender<bool>>,
}

/// What a unit has to do after a restart.
#[derive(Default)]
pub struct Woken {
    /// The incarnation of a graph, unless it is being deleted.
    pub incarnation: Option<Millis>,
    /// Attempts that nobody has started.
    pub offers: Vec<Dispatch>,
    /// The time of the timer.
    pub wake_at: Option<Millis>,
    /// The incarnation, if events were being pushed.
    pub push: Option<Millis>,
}

impl Woken {
    /// Whether the database will probably be needed soon.
    fn is_busy(&self) -> bool {
        let is_due_soon = self.wake_at.is_some_and(|at| at < now() + IDLE);
        is_due_soon || self.push.is_some() || !self.offers.is_empty()
    }
}

/// The data directory.
pub struct Files {
    directory: PathBuf,
    /// Databases that stay open at the same time.
    most_open: usize,
    open: Mutex<HashMap<UnitId, Arc<Open>>>,
    permits: Semaphore,
    catalog: Mutex<Connection>,
    changes: Mutex<Option<mpsc::Sender<Change>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
    /// Held while the server runs, so that no second one uses the directory.
    _lock: File,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn open(path: &Path, kind: Kind) -> Result<Connection> {
    let mut database = Connection::open(path)?;
    database.set_prepared_statement_cache_capacity(96);
    if kind != Kind::Catalog {
        // Only one connection exists, so the index of the log does not need shared memory.
        database.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
    }
    database.pragma_update(None, "journal_mode", "WAL")?;
    database.pragma_update(None, "synchronous", "FULL")?;
    database.pragma_update(None, "cache_size", -1_024)?;
    database.pragma_update(None, "temp_store", "MEMORY")?;
    database.busy_timeout(std::time::Duration::from_secs(5))?;
    let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
    schema::open(&*transaction, kind)?;
    transaction.commit()?;
    Ok(database)
}

/// Creates the 256 folders of a part, and makes sure that they survive a power failure.
fn create_folders(part: &Path) -> std::io::Result<()> {
    if part.join("ff").exists() {
        return Ok(());
    }
    for number in 0..=u8::MAX {
        fs::create_dir_all(part.join(format!("{number:02x}")))?;
    }
    File::open(part)?.sync_all()?;
    part.parent()
        .map_or(Ok(()), |parent| File::open(parent)?.sync_all())
}

/// Applies changes of the catalog. Changes that arrive during a commit share the next one.
fn write_catalog(database: &mut Connection, changes: &mpsc::Receiver<Change>) {
    while let Ok(first) = changes.recv() {
        let batch: Vec<Change> = std::iter::once(first)
            .chain(changes.try_iter().take(1_000))
            .collect();
        let mut waiting = Vec::new();
        let result = (|| {
            let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for change in batch {
                waiting.extend(change.done);
                (change.apply)(&transaction)?;
            }
            transaction.commit().map_err(StorageError::from)
        })();
        if let Err(error) = &result {
            tracing::error!(%error, "the catalog could not be written");
        }
        for done in waiting {
            let _ = done.send(result.is_ok());
        }
    }
}

impl Files {
    /// Opens a data directory and takes its lock.
    ///
    /// # Errors
    ///
    /// Fails if another server uses the directory, or if it cannot be read and written.
    pub fn open(directory: &Path, most_open: usize) -> Result<Arc<Self>> {
        let failed = |what: &str, error: std::io::Error| {
            StorageError::Failed(format!("cannot {what} {}: {error}", directory.display()))
        };
        for part in ["graphs", "pools"] {
            create_folders(&directory.join(part)).map_err(|error| failed("create", error))?;
        }
        let lock = File::create(directory.join("stepwell.lock"))
            .map_err(|error| failed("write to", error))?;
        if fs4::FileExt::try_lock(&lock).is_err() {
            return Err(StorageError::InUse(format!(
                "another server uses the directory {}",
                directory.display()
            )));
        }
        let path = directory.join("catalog.db");
        let mut writer = open(&path, Kind::Catalog)?;
        let catalog = open(&path, Kind::Catalog)?;
        let (sender, receiver) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("catalog".into())
            .spawn(move || write_catalog(&mut writer, &receiver))
            .map_err(|error| failed("start a thread for", error))?;
        Ok(Arc::new(Self {
            directory: directory.to_owned(),
            most_open,
            open: Mutex::default(),
            permits: Semaphore::new(PARALLEL),
            catalog: Mutex::new(catalog),
            changes: Mutex::new(Some(sender)),
            writer: Mutex::new(Some(thread)),
            _lock: lock,
        }))
    }

    fn path(&self, id: &UnitId) -> PathBuf {
        use std::fmt::Write;
        let digest = Sha256::digest(id.to_string().as_bytes());
        let mut name = String::with_capacity(64);
        for byte in digest {
            let _ = write!(name, "{byte:02x}");
        }
        let part = match id.kind {
            UnitKind::Graph => "graphs",
            UnitKind::Pool => "pools",
        };
        self.directory
            .join(part)
            .join(&name[..2])
            .join(format!("{name}.db"))
    }

    /// The entry of a unit in the map of databases.
    fn enter(&self, id: &UnitId) -> Arc<Open> {
        let mut open = lock(&self.open);
        let slot = open.entry(id.clone()).or_insert_with(|| {
            Arc::new(Open {
                database: Mutex::new(None),
                used_at: AtomicI64::new(0),
                wake_at: AtomicI64::new(0),
                is_resting: AtomicBool::new(false),
                turn: Arc::default(),
            })
        });
        slot.used_at.store(now(), Ordering::Relaxed);
        slot.is_resting.store(false, Ordering::Relaxed);
        slot.clone()
    }

    /// The same, and closes the oldest database if there are too many.
    fn slot(&self, id: &UnitId) -> Arc<Open> {
        let slot = self.enter(id);
        let open = lock(&self.open);
        let oldest = if open.len() > self.most_open {
            open.iter()
                .filter(|(_, slot)| Arc::strong_count(slot) == 1)
                .min_by_key(|(_, slot)| slot.used_at.load(Ordering::Relaxed))
                .map(|(id, slot)| (id.clone(), slot.clone()))
        } else {
            None
        };
        drop(open);
        if let Some((id, slot)) = oldest {
            self.close_unused(&id, &slot);
        }
        slot
    }

    /// Closes a database that nobody uses. This writes its log back, so other databases must not
    /// wait for it. If somebody needs this one in the meantime, it is opened again afterwards.
    fn close_unused(&self, id: &UnitId, slot: &Arc<Open>) {
        *lock(&slot.database) = None;
        let mut open = lock(&self.open);
        // One is held by the map, and one by the caller.
        if Arc::strong_count(slot) == 2 {
            open.remove(id);
        }
    }

    /// Closes the database of a unit unless somebody uses it.
    fn close_now(&self, id: &UnitId) {
        let slot = lock(&self.open).get(id).cloned();
        // One is held by the map, and one by this function.
        if let Some(slot) = slot.filter(|slot| Arc::strong_count(slot) == 2) {
            self.close_unused(id, &slot);
        }
    }

    /// Runs a function with the database of a unit. Without `create`, a unit without a file gives
    /// nothing.
    fn with<T>(
        &self,
        id: &UnitId,
        create: bool,
        run: impl FnOnce(&mut Connection) -> Result<T>,
    ) -> Result<Option<T>> {
        self.with_slot(&self.slot(id), id, create, run)
    }

    fn with_slot<T>(
        &self,
        slot: &Open,
        id: &UnitId,
        create: bool,
        run: impl FnOnce(&mut Connection) -> Result<T>,
    ) -> Result<Option<T>> {
        let mut database = lock(&slot.database);
        let mut is_new = false;
        if database.is_none() {
            let path = self.path(id);
            is_new = !path.exists();
            if is_new && !create {
                return Ok(None);
            }
            let kind = match id.kind {
                UnitKind::Graph => Kind::Graph,
                UnitKind::Pool => Kind::Pool,
            };
            *database = Some(open(&path, kind)?);
        }
        let Some(open) = database.as_mut() else {
            return Ok(None);
        };
        let result = run(open);
        if result.is_err() {
            // The connection may be in an unknown state.
            *database = None;
        } else if is_new {
            // A refused submission leaves nothing behind.
            self.remove_if_empty(id, &mut database)?;
            if let Some(database) = &*database {
                // The statements that create the tables and their first rows are rarely needed
                // again, but they take a third of the memory of all statements.
                database.flush_prepared_statement_cache();
            }
        }
        result.map(Some)
    }

    /// Returns whether the unit has no rows, and therefore no file any more.
    fn remove_if_empty(&self, id: &UnitId, database: &mut Option<Connection>) -> Result<bool> {
        let Some(open) = database.as_ref() else {
            return Ok(true);
        };
        if identity(open, id.kind)?.is_some() {
            return Ok(false);
        }
        *database = None;
        let path = self.path(id);
        for suffix in ["", "-wal", "-shm"] {
            let mut file = path.clone().into_os_string();
            file.push(suffix);
            let _ = fs::remove_file(file);
        }
        Ok(true)
    }

    /// Runs a function that uses the database of a unit. Many requests for one graph wait for each
    /// other without keeping others from their transactions.
    async fn blocking_in_turn<T: Send + 'static>(
        self: &Arc<Self>,
        id: &UnitId,
        run: impl FnOnce(&Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let turn = self.enter(id).turn.clone().lock_owned().await;
        self.blocking(move |files| {
            // The caller may be gone before this ends.
            let _turn = turn;
            run(files)
        })
        .await
    }

    async fn blocking<T: Send + 'static>(
        self: &Arc<Self>,
        run: impl FnOnce(&Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| StorageError::Busy)?;
        let files = self.clone();
        tokio::task::spawn_blocking(move || run(&files))
            .await
            .map_err(|error| StorageError::Failed(error.to_string()))?
    }

    /// Handles events in one transaction.
    pub async fn transact<U: Machine>(
        self: &Arc<Self>,
        id: UnitId,
        events: Vec<U::Event>,
        token_key: u32,
    ) -> Result<Committed<U>> {
        let unit = id.clone();
        self.blocking_in_turn(&unit, move |files| {
            let create = U::creates(&events);
            let context = context(now(), token_key);
            // Events for a unit without rows are answered without creating a file.
            let absent = (!create).then(|| events.clone());
            let slot = files.slot(&id);
            let result = files.with_slot(&slot, &id, create, |database| {
                let transaction =
                    database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let committed = transact(&*transaction, id.clone(), events, context)?;
                transaction.commit()?;
                let wake_at = committed.wake_at.unwrap_or(Millis::MAX);
                slot.wake_at.store(wake_at, Ordering::Relaxed);
                Ok(committed)
            })?;
            match (result, absent) {
                (Some(committed), _) => Ok(committed),
                (None, Some(events)) => Ok(transact_absent(id, events, context)),
                (None, None) => Err(StorageError::Failed("the database was not created".into())),
            }
        })
        .await
    }

    /// Reads a graph.
    pub async fn view(self: &Arc<Self>, id: UnitId, query: Query) -> Result<View> {
        let unit = id.clone();
        self.blocking_in_turn(&unit, move |files| {
            let found = files.with(&id, false, |database| {
                let transaction = database.transaction()?;
                Ok(view(&*transaction, &query)?)
            })?;
            Ok(found.unwrap_or_else(|| GraphData::default().view(&query)))
        })
        .await
    }

    /// Reads a pool.
    pub async fn pool(self: &Arc<Self>, id: UnitId) -> Result<pool::Rows> {
        let unit = id.clone();
        self.blocking_in_turn(&unit, move |files| {
            Ok(files
                .with(&id, false, |database| Ok(read_pool(database)?))?
                .unwrap_or_default())
        })
        .await
    }

    /// What a unit has to do after a restart, or nothing if it has no rows.
    pub async fn wake(self: &Arc<Self>, id: UnitId) -> Result<Option<Woken>> {
        let unit = id.clone();
        self.blocking_in_turn(&unit, move |files| {
            let slot = lock(&files.open).get(&id).cloned();
            let was_open = slot.is_some_and(|slot| lock(&slot.database).is_some());
            let woken = files.with(&id, false, |database| {
                if identity(database, id.kind)?.is_none() {
                    return Ok(None);
                }
                Ok(Some(match id.kind {
                    UnitKind::Graph => Woken {
                        incarnation: match deleting(database)? {
                            Some(incarnation) => {
                                // The server may have stopped before it did so.
                                files.hide_graph(&id, incarnation)?;
                                None
                            }
                            None => incarnation(database)?,
                        },
                        offers: granted(database, now())?,
                        wake_at: Graph::wake_at(database)?,
                        push: interrupted_push(database)?,
                    },
                    UnitKind::Pool => Woken {
                        wake_at: Pool::wake_at(database)?,
                        ..Woken::default()
                    },
                }))
            })?;
            let woken = woken.flatten();
            if !was_open && !woken.as_ref().is_some_and(Woken::is_busy) {
                files.close_now(&id);
            }
            Ok(woken)
        })
        .await
    }

    /// Deletes the file of a graph whose rows were erased, and its entry in the catalog. Does
    /// nothing if a new graph with the same ID exists already.
    pub async fn erase(self: &Arc<Self>, id: UnitId, up_to: Millis) -> Result<()> {
        let unit = id.clone();
        let is_empty = self
            .blocking_in_turn(&id, move |files| {
                let slot = files.slot(&unit);
                let mut database = lock(&slot.database);
                let path = files.path(&unit);
                if database.is_none() && path.exists() {
                    *database = Some(open(&path, Kind::Graph)?);
                }
                files.remove_if_empty(&unit, &mut database)
            })
            .await?;
        if !is_empty {
            return Ok(());
        }
        self.change(true, move |catalog| {
            Ok(catalog::remove_graph(
                catalog,
                &id.namespace,
                &id.name,
                up_to,
                now(),
            )?)
        })
        .await
    }

    /// Closes databases that will not be needed soon, and frees memory of others that rest.
    pub fn tidy(&self, now: Millis) {
        let resting = |slot: &Arc<Open>| {
            let time = now - slot.used_at.load(Ordering::Relaxed);
            Arc::strong_count(slot) == 1 && time >= REST
        };
        let resting: Vec<_> = lock(&self.open)
            .iter()
            .filter(|(_, slot)| resting(slot))
            .map(|(id, slot)| (id.clone(), slot.clone()))
            .collect();
        for (id, slot) in resting {
            let is_idle = now - slot.used_at.load(Ordering::Relaxed) >= IDLE;
            if is_idle || slot.wake_at.load(Ordering::Relaxed) >= now + IDLE {
                self.close_unused(&id, &slot);
            } else if !slot.is_resting.swap(true, Ordering::Relaxed)
                && let Some(database) = &*lock(&slot.database)
            {
                // More than half of the memory belongs to compiled statements and pages.
                database.flush_prepared_statement_cache();
                let _ = database.execute_batch("PRAGMA shrink_memory");
            }
        }
    }

    /// Changes the catalog soon, after all earlier changes.
    fn change_later(
        &self,
        done: Option<oneshot::Sender<bool>>,
        apply: impl FnOnce(&Connection) -> Result<()> + Send + 'static,
    ) -> Result<()> {
        let change = Change {
            apply: Box::new(apply),
            done,
        };
        let closed = || StorageError::Failed("the catalog is closed".into());
        lock(&self.changes)
            .as_ref()
            .ok_or_else(closed)?
            .send(change)
            .map_err(|_| closed())
    }

    async fn change(
        &self,
        wait: bool,
        apply: impl FnOnce(&Connection) -> Result<()> + Send + 'static,
    ) -> Result<()> {
        if !wait {
            return self.change_later(None, apply);
        }
        let (done, finished) = oneshot::channel();
        self.change_later(Some(done), apply)?;
        match finished.await {
            Ok(true) => Ok(()),
            _ => Err(StorageError::Failed(
                "the catalog could not be written".into(),
            )),
        }
    }

    /// Leaves a graph out of the list, because its deletion has begun. Lists that are read after
    /// this call do not contain it.
    pub fn hide_graph(&self, id: &UnitId, incarnation: Millis) -> Result<()> {
        let id = id.clone();
        self.change_later(None, move |db| {
            Ok(catalog::hide_graph(
                db,
                &id.namespace,
                &id.name,
                incarnation,
            )?)
        })
    }

    /// Announces a graph in the catalog before its submission is stored.
    pub async fn announce_graph(&self, id: &UnitId, owner: Name, at: Millis) -> Result<()> {
        let id = id.clone();
        self.change(true, move |db| {
            Ok(catalog::announce_graph(db, &id, &owner, at)?)
        })
        .await
    }

    /// Enters a graph into the catalog whose submission was stored.
    pub async fn enter_graph(
        &self,
        id: &UnitId,
        incarnation: Millis,
        owner: Name,
        announced_at: Millis,
    ) -> Result<()> {
        let namespace = id.namespace.clone();
        let entry = Entry {
            graph: id.name.clone(),
            incarnation,
            owner,
        };
        self.change(false, move |db| {
            Ok(catalog::put_graph(db, &namespace, &entry, announced_at)?)
        })
        .await
    }

    /// Enters a pool into the catalog.
    pub async fn enter_pool(&self, id: &UnitId) -> Result<()> {
        let id = id.clone();
        self.change(true, move |db| {
            Ok(catalog::put_pool(db, &id.namespace, &id.name, now())?)
        })
        .await
    }

    /// Makes sure that a unit is checked soon.
    pub async fn check_soon(&self, id: UnitId) -> Result<()> {
        self.change(false, move |db| Ok(catalog::check_soon(db, &id, now())?))
            .await
    }

    /// Stores when a unit that exists has to be checked next.
    pub async fn set_check(
        &self,
        id: UnitId,
        incarnation: Option<Millis>,
        check_at: Millis,
    ) -> Result<()> {
        self.change(false, move |db| {
            Ok(catalog::set_check(db, &id, incarnation, check_at)?)
        })
        .await
    }

    /// Waits until all earlier changes of the catalog are stored.
    pub async fn written(&self) -> Result<()> {
        self.change(true, |_| Ok(())).await
    }

    async fn catalog<T: Send + 'static>(
        self: &Arc<Self>,
        read: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.blocking(move |files| read(&lock(&files.catalog)))
            .await
    }

    /// Units that have to be checked now.
    pub async fn due(self: &Arc<Self>, limit: u32) -> Result<Vec<UnitId>> {
        self.catalog(move |db| {
            let units = catalog::due(db, now(), limit)?;
            Ok(units.into_iter().map(|(unit, _)| unit).collect())
        })
        .await
    }

    /// All units, in the order of their next check.
    pub async fn all(self: &Arc<Self>) -> Result<Vec<UnitId>> {
        self.catalog(|db| Ok(catalog::all(db)?)).await
    }

    /// All pools.
    pub async fn all_pools(self: &Arc<Self>) -> Result<Vec<UnitId>> {
        let mut units = self.all().await?;
        units.retain(|unit| unit.kind == UnitKind::Pool);
        units.sort_unstable();
        Ok(units)
    }

    /// Graphs of a namespace after the given ID.
    pub async fn graphs(
        self: &Arc<Self>,
        namespace: Name,
        after: String,
        limit: u32,
    ) -> Result<Vec<GraphEntry>> {
        // Graphs whose submission was confirmed may still be on their way to the catalog.
        self.change(true, |_| Ok(())).await?;
        self.catalog(move |db| {
            let entries = catalog::graphs(db, &namespace, &after, limit)?.into_iter();
            Ok(entries
                .map(|entry| GraphEntry {
                    graph: entry.graph.to_string(),
                    incarnation: entry.incarnation,
                    owner: entry.owner.to_string(),
                })
                .collect())
        })
        .await
    }

    /// Pools of a namespace after the given name.
    pub async fn pools(
        self: &Arc<Self>,
        namespace: Name,
        after: String,
        limit: u32,
    ) -> Result<Vec<Name>> {
        self.catalog(move |db| Ok(catalog::pools(db, &namespace, &after, limit)?))
            .await
    }

    /// Prepares all units after a backup was restored. Returns the number of graphs and pools.
    pub async fn recover(self: &Arc<Self>) -> Result<(usize, usize)> {
        let pools = self.all_pools().await?;
        // Pools serve the graphs of an owner in the order of their incarnations.
        let graphs = self.catalog(|db| Ok(catalog::by_age(db)?)).await?;
        for id in &pools {
            // Token keys only matter for new attempts, which a recovery does not create.
            self.transact::<Pool>(id.clone(), vec![pool::Event::Recover], 0)
                .await?;
        }
        for id in &graphs {
            let event = stepwell_core::graph::Event::Recover;
            self.transact::<Graph>(id.clone(), vec![event], 0).await?;
        }
        self.close();
        Ok((graphs.len(), pools.len()))
    }

    /// Checks that the catalog answers.
    pub async fn check(self: &Arc<Self>) -> Result<()> {
        self.catalog(|db| Ok(catalog::due(db, 0, 1).map(drop)?))
            .await
    }

    /// Writes everything that is still waiting and closes all files.
    pub fn close(&self) {
        drop(lock(&self.changes).take());
        if let Some(writer) = lock(&self.writer).take() {
            let _ = writer.join();
        }
        lock(&self.open).clear();
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::StatementStatus;
    use stepwell_core::graph::{Event, Submission, TaskSpec};

    use super::*;

    fn name(text: &str) -> Name {
        Name::new(text).unwrap()
    }

    /// Submits a graph with this number of tasks.
    async fn submit(files: &Arc<Files>, id: &UnitId, tasks: usize) {
        let task = |number| TaskSpec {
            key: name(&format!("t{number}")),
            kind: name("k"),
            pool: name("p"),
            class: 0,
            max_tries: 1,
            max_attempts: 1,
            delay_ms: None,
            after: Vec::new(),
            payload: (*b"1").into(),
            known: None,
        };
        let submission = Submission {
            owner: name("o"),
            sink: None,
            retain_ms: 86_400_000,
            tasks: (0..tasks).map(task).collect(),
        };
        let events = vec![Event::Submit(submission)];
        files
            .transact::<Graph>(id.clone(), events, 1)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_restored_graph_without_work_is_closed_at_once() {
        let directory =
            std::env::temp_dir().join(format!("stepwell-restored-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        let [active, settled] = ["active", "settled"].map(|id| UnitId::graph(name("n"), name(id)));
        let files = Files::open(&directory, 8).unwrap();
        submit(&files, &active, 1).await;
        submit(&files, &settled, 0).await;
        files.close();
        drop(files);
        let files = Files::open(&directory, 8).unwrap();
        for id in [&active, &settled] {
            assert!(files.wake(id.clone()).await.unwrap().is_some());
        }
        let is_open = |id: &UnitId| lock(&files.open).contains_key(id);
        assert!(is_open(&active) && !is_open(&settled));
        // One that was open already stays open.
        submit(&files, &settled, 0).await;
        files.wake(settled.clone()).await.unwrap();
        assert!(is_open(&settled));
        files.close();
        let _ = fs::remove_dir_all(&directory);
    }

    /// How often a database has read the version of its schema with the statement in its cache.
    fn cached_runs(files: &Files, id: &UnitId) -> i32 {
        let slot = lock(&files.open)[id].clone();
        let database = lock(&slot.database);
        let sql = "SELECT schema_version, compatible_from FROM meta";
        let statement = database.as_ref().unwrap().prepare_cached(sql).unwrap();
        statement.get_status(StatementStatus::Run)
    }

    #[tokio::test]
    async fn a_new_database_forgets_the_statements_that_created_it() {
        let directory =
            std::env::temp_dir().join(format!("stepwell-statements-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        let id = UnitId::graph(name("n"), name("g"));
        let files = Files::open(&directory, 8).unwrap();
        submit(&files, &id, 1).await;
        assert_eq!(cached_runs(&files, &id), 0);
        files.close();
        drop(files);
        // A database that exists already keeps its statements after a transaction.
        let files = Files::open(&directory, 8).unwrap();
        submit(&files, &id, 1).await;
        assert_eq!(cached_runs(&files, &id), 1);
        files.close();
        let _ = fs::remove_dir_all(&directory);
    }

    #[tokio::test]
    #[allow(
        clippy::await_holding_lock,
        reason = "this stands for a long transaction"
    )]
    async fn requests_for_a_busy_graph_do_not_block_others() {
        let directory = std::env::temp_dir().join(format!("stepwell-turn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        let files = Files::open(&directory, 8).unwrap();
        let [busy, other] = ["busy", "other"].map(|id| UnitId::graph(name("n"), name(id)));
        submit(&files, &busy, 1).await;
        submit(&files, &other, 1).await;
        // A long transaction of the first graph, which ends when the second one was read.
        let slot = files.enter(&busy);
        let long = lock(&slot.database);
        let mut waiting = tokio::task::JoinSet::new();
        for _ in 0..4 * PARALLEL {
            let (files, busy) = (files.clone(), busy.clone());
            waiting.spawn(async move { files.wake(busy).await.unwrap().is_some() });
        }
        // All of them begin.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let time = std::time::Duration::from_secs(10);
        let read = tokio::time::timeout(time, files.wake(other)).await;
        assert!(read.expect("the other graph waits").unwrap().is_some());
        drop(long);
        assert!(waiting.join_all().await.into_iter().all(|found| found));
        files.close();
        let _ = fs::remove_dir_all(&directory);
    }

    #[tokio::test]
    async fn a_database_is_closed_as_soon_as_its_timer_is_far_away() {
        let directory = std::env::temp_dir().join(format!("stepwell-tidy-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        let files = Files::open(&directory, 8).unwrap();
        let [active, settled] = ["active", "settled"].map(|id| UnitId::graph(name("n"), name(id)));
        // The first one repeats its report soon. The second one has no tasks, so it has settled.
        submit(&files, &active, 1).await;
        submit(&files, &settled, 0).await;
        let is_open = |id: &UnitId| lock(&files.open).contains_key(id);
        files.tidy(now());
        assert!(is_open(&active) && is_open(&settled));
        files.tidy(now() + REST);
        assert!(is_open(&active) && !is_open(&settled));
        // Both can still be used.
        for id in [&active, &settled] {
            assert!(files.wake(id.clone()).await.unwrap().is_some());
        }
        submit(&files, &active, 1).await;
        files.tidy(now() + IDLE);
        assert!(!is_open(&active));
        files.close();
        let _ = fs::remove_dir_all(&directory);
    }
}
