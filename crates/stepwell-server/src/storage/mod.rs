//! The storages of the server behind one interface.

pub mod sqlite;

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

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

/// The time of the system in milliseconds. It can go backwards.
pub fn system_time() -> Millis {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// Follows the clock of the system, but never goes backwards. If the system clock is set back,
/// this one continues at half the speed until the other one has caught up. Leases and timers
/// then last longer, which is safe, but they still end.
struct Clock {
    /// The last time at which this clock agreed with that of the system.
    agreed: Millis,
    agreed_at: Instant,
}

impl Clock {
    fn read(&mut self, system: Millis, at: Instant) -> Millis {
        let elapsed = at.saturating_duration_since(self.agreed_at) / 2;
        let slow = self.agreed + i64::try_from(elapsed.as_millis()).unwrap_or(0);
        if system >= slow {
            (self.agreed, self.agreed_at) = (system, at);
        }
        system.max(slow)
    }
}

/// The current time in milliseconds. It never goes backwards within this process.
pub fn now() -> Millis {
    static CLOCK: Mutex<Option<Clock>> = Mutex::new(None);
    let mut clock = CLOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let (system, at) = (system_time(), Instant::now());
    let clock = clock.get_or_insert(Clock {
        agreed: system,
        agreed_at: at,
    });
    clock.read(system, at)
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

    /// Leaves a graph out of the list of graphs, because its deletion has begun. In a shared
    /// database, the graph itself says so.
    pub fn hide_graph(&self, id: &UnitId, incarnation: Millis) -> Result<()> {
        match self {
            Self::Sqlite(files) => files.hide_graph(id, incarnation),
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn time_continues_while_the_system_clock_is_behind() {
        let start = Instant::now();
        let after = |seconds: u64| start + Duration::from_secs(seconds);
        let mut clock = Clock {
            agreed: 1_000_000,
            agreed_at: start,
        };
        assert_eq!(clock.read(1_010_000, after(10)), 1_010_000);
        // The system clock is set back by 100 seconds.
        assert_eq!(clock.read(920_000, after(20)), 1_015_000);
        // Reading it often does not stop it.
        for millis in 0..2_000 {
            clock.read(920_000, after(20) + Duration::from_millis(millis));
        }
        assert_eq!(clock.read(930_000, after(30)), 1_020_000);
        // It needs twice as long to catch up.
        assert_eq!(clock.read(1_109_000, after(209)), 1_109_500);
        assert_eq!(clock.read(1_111_000, after(211)), 1_111_000);
        assert_eq!(clock.read(1_112_000, after(212)), 1_112_000);
    }
}
