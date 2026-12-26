//! The storages of the server behind one interface.

pub mod sqlite;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use stepwell_core::graph::{self, Graph};
use stepwell_core::memory::Committed;
use stepwell_core::pool::{self, Pool};
use stepwell_core::view::{Query, View};
use stepwell_core::{Context, Millis, Name, UnitId, UnitKind};
use stepwell_protocol::GraphEntry;
use stepwell_shared::Shared;

/// A state machine that every storage can hold.
pub trait Machine: stepwell_sqlite::Stored + stepwell_shared::Database {}

impl Machine for Graph {}
impl Machine for Pool {}

/// Storage could not be read or written.
#[derive(Debug)]
pub enum StorageError {
    /// Storage does not answer in time. The caller may try again.
    Busy,
    /// The data was written by a newer engine.
    Outdated(String),
    /// Another server uses the directory.
    InUse(String),
    /// Everything else.
    Failed(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => f.write_str("storage did not answer in time"),
            Self::Outdated(message) | Self::InUse(message) | Self::Failed(message) => {
                f.write_str(message)
            }
        }
    }
}

impl std::error::Error for StorageError {}

impl From<stepwell_shared::Error> for StorageError {
    fn from(error: stepwell_shared::Error) -> Self {
        match error {
            stepwell_shared::Error::Unavailable(_) | stepwell_shared::Error::Conflict(_) => {
                tracing::warn!(%error, "the database did not answer");
                Self::Busy
            }
            error => Self::Failed(error.to_string()),
        }
    }
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// Where graphs and pools are stored.
#[derive(Clone)]
pub enum Storage {
    /// SQLite files.
    Sqlite(Arc<sqlite::Files>),
    /// A database that several servers share.
    Shared(Arc<Shared>),
}

/// The current time in milliseconds. It never goes backwards within this process.
pub fn now() -> Millis {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let now = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
    LAST.fetch_max(now, Ordering::Relaxed).max(now)
}

/// Everything that the core cannot know by itself.
pub fn context(now: Millis, token_key: u32) -> Context {
    Context::new(now, random(), token_key)
}

fn random() -> u64 {
    // Random numbers only spread retries, so a failure to get one is harmless.
    getrandom::u64().unwrap_or_default()
}

impl Storage {
    /// The current time of the storage.
    pub fn now(&self) -> Millis {
        match self {
            Self::Sqlite(_) => now(),
            Self::Shared(shared) => shared.now(),
        }
    }

    /// Makes sure that a graph is found again even if the server stops right after its submission.
    /// A shared database needs no list, because the graphs themselves are one. Returns the time of
    /// the announcement.
    pub async fn announce_graph(&self, id: &UnitId, owner: &Name) -> Result<Millis> {
        let at = now();
        if let Self::Sqlite(files) = self {
            files.announce_graph(id, owner.clone(), at).await?;
        }
        Ok(at)
    }

    /// Stores the incarnation of a graph that was submitted.
    pub async fn enter_graph(
        &self,
        id: &UnitId,
        incarnation: Millis,
        owner: Name,
        announced_at: Millis,
    ) -> Result<()> {
        match self {
            Self::Sqlite(files) => {
                files
                    .enter_graph(id, incarnation, owner, announced_at)
                    .await
            }
            Self::Shared(_) => Ok(()),
        }
    }

    /// Lets the sweep check a graph soon.
    pub async fn check_soon(&self, id: &UnitId) -> Result<()> {
        match self {
            Self::Sqlite(files) => files.check_soon(id.clone()).await,
            Self::Shared(_) => Ok(()),
        }
    }

    /// Enters a pool into the list of pools before it is created.
    pub async fn enter_pool(&self, id: &UnitId) -> Result<()> {
        match self {
            Self::Sqlite(files) => files.enter_pool(id).await,
            Self::Shared(_) => Ok(()),
        }
    }

    /// Removes what is left of a deleted graph.
    pub async fn erase(&self, id: UnitId, incarnation: Millis) -> Result<()> {
        match self {
            Self::Sqlite(files) => files.erase(id, incarnation).await,
            Self::Shared(_) => Ok(()),
        }
    }

    /// Writes everything that is still waiting.
    pub fn close(&self) {
        if let Self::Sqlite(files) = self {
            files.close();
        }
    }

    /// Handles events in one transaction.
    pub async fn transact<U: Machine>(
        &self,
        id: &UnitId,
        events: Vec<U::Event>,
        token_key: u32,
    ) -> Result<Committed<U>> {
        match self {
            Self::Sqlite(files) => files.transact(id.clone(), events, token_key).await,
            Self::Shared(shared) => Ok(shared.transact(id, &events, random(), token_key).await?),
        }
    }

    /// Reads a graph.
    pub async fn view(&self, id: &UnitId, query: Query) -> Result<View> {
        match self {
            Self::Sqlite(files) => files.view(id.clone(), query).await,
            Self::Shared(shared) => Ok(shared.view(id, &query).await?),
        }
    }

    /// Reads a pool. The rows are empty if it does not exist.
    pub async fn pool(&self, id: &UnitId) -> Result<pool::Rows> {
        match self {
            Self::Sqlite(files) => files.pool(id.clone()).await,
            Self::Shared(shared) => Ok(shared.pool(id).await?),
        }
    }

    /// Graphs of a namespace after the given ID.
    pub async fn graphs(
        &self,
        namespace: Name,
        after: String,
        limit: u32,
    ) -> Result<Vec<GraphEntry>> {
        match self {
            Self::Sqlite(files) => files.graphs(namespace, after, limit).await,
            Self::Shared(shared) => {
                let entries = shared.graphs(&namespace, &after, limit).await?.into_iter();
                Ok(entries
                    .map(|entry| GraphEntry {
                        graph: entry.graph.to_string(),
                        incarnation: entry.incarnation,
                        owner: entry.owner.to_string(),
                    })
                    .collect())
            }
        }
    }

    /// Pools of a namespace after the given name.
    pub async fn pools(&self, namespace: Name, after: String, limit: u32) -> Result<Vec<Name>> {
        match self {
            Self::Sqlite(files) => files.pools(namespace, after, limit).await,
            Self::Shared(shared) => Ok(shared.pools(&namespace, &after, limit).await?),
        }
    }

    /// All pools of all namespaces.
    pub async fn all_pools(&self) -> Result<Vec<UnitId>> {
        match self {
            Self::Sqlite(files) => files.all_pools().await,
            Self::Shared(shared) => Ok(shared.all(UnitKind::Pool).await?),
        }
    }

    /// Prepares all units after a backup was restored. Returns the number of graphs and pools.
    pub async fn recover(&self) -> Result<(usize, usize)> {
        match self {
            Self::Sqlite(files) => files.recover().await,
            Self::Shared(shared) => {
                let pools = shared.all(UnitKind::Pool).await?;
                for id in &pools {
                    shared
                        .transact::<Pool>(id, &[pool::Event::Recover], random(), 0)
                        .await?;
                }
                let graphs = shared.all(UnitKind::Graph).await?;
                for id in &graphs {
                    shared
                        .transact::<Graph>(id, &[graph::Event::Recover], random(), 0)
                        .await?;
                }
                Ok((graphs.len(), pools.len()))
            }
        }
    }

    /// Checks that storage answers.
    pub async fn check(&self) -> Result<()> {
        match self {
            Self::Sqlite(files) => files.check().await,
            Self::Shared(shared) => Ok(shared.ping().await?),
        }
    }
}
