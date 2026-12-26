//! Connections to either database.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use stepwell_core::Bytes;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::batch::Statement;
use crate::error::Result;
use crate::{Error, mysql, postgres};

/// Longest time to wait for a free connection.
const WAIT: Duration = Duration::from_secs(5);
/// Longest time to open a connection.
const CONNECT: Duration = Duration::from_secs(10);

/// How to connect to a database.
#[derive(Clone, Debug)]
pub struct Options {
    /// An address that starts with `postgres://`, `postgresql://` or `mysql://`.
    pub url: String,
    /// Highest number of connections.
    pub connections: u32,
    /// Whether connections are encrypted and certificates are verified.
    pub tls: bool,
    /// Certificates in PEM format that are trusted in addition to those of the system.
    pub ca_file: Option<PathBuf>,
}

/// A row of a result.
#[derive(Debug)]
pub enum Row {
    /// From PostgreSQL.
    Postgres(tokio_postgres::Row),
    /// From MySQL.
    Mysql(mysql_async::Row),
}

impl stepwell_core::columns::Row for Row {
    fn int(&self, column: usize) -> Option<i64> {
        match self {
            Self::Postgres(row) => postgres::int(row, column),
            Self::Mysql(row) => mysql::int(row, column),
        }
    }

    fn text(&self, column: usize) -> Option<String> {
        match self {
            Self::Postgres(row) => row.try_get(column).ok(),
            Self::Mysql(row) => String::from_utf8(mysql::bytes(row, column)?.to_vec()).ok(),
        }
    }

    fn blob(&self, column: usize) -> Option<Bytes> {
        match self {
            Self::Postgres(row) => row.try_get::<_, &[u8]>(column).ok().map(Bytes::from),
            Self::Mysql(row) => mysql::bytes(row, column).map(Bytes::from),
        }
    }
}

#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "there are only a few connections"
)]
pub(crate) enum Connection {
    Postgres(postgres::Connection),
    Mysql(mysql::Connection),
}

impl Connection {
    /// Sends statements together and returns the rows of each. If one fails, the following ones
    /// have no effect, and the caller has to roll back or drop the connection.
    pub async fn run(&mut self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        match self {
            Self::Postgres(connection) => connection.run(statements).await,
            Self::Mysql(connection) => connection.run(statements).await,
        }
    }

    /// Runs a statement in the dialect of the database.
    pub async fn raw(&mut self, sql: &str) -> Result<Vec<Row>> {
        match self {
            Self::Postgres(connection) => connection.raw(sql).await,
            Self::Mysql(connection) => connection.raw(sql).await,
        }
    }

    fn is_open(&self) -> bool {
        match self {
            Self::Postgres(connection) => connection.is_open(),
            Self::Mysql(_) => true,
        }
    }

    pub fn is_postgres(&self) -> bool {
        matches!(self, Self::Postgres(_))
    }
}

#[allow(clippy::large_enum_variant, reason = "there is only one")]
enum Connector {
    Postgres(postgres::Connector),
    Mysql(mysql::Connector),
}

/// A limited number of connections.
pub(crate) struct Connections {
    connector: Connector,
    permits: Semaphore,
    /// The most recently used connections are at the end.
    idle: Mutex<VecDeque<Connection>>,
    /// Connections that were opened, for tests.
    opened: AtomicU64,
}

/// A connection that is in use. It is closed unless it is given back.
pub(crate) struct Lease<'a> {
    connection: Connection,
    connections: &'a Connections,
    _permit: SemaphorePermit<'a>,
}

impl Lease<'_> {
    /// Gives a connection back that has no open transaction.
    pub fn release(self) {
        let mut idle = self
            .connections
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        idle.push_back(self.connection);
    }

    /// Rolls the transaction back and gives the connection back if that has worked.
    pub async fn roll_back(mut self) {
        if self.connection.raw("ROLLBACK").await.is_ok() {
            self.release();
        }
    }
}

impl std::ops::Deref for Lease<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.connection
    }
}

impl std::ops::DerefMut for Lease<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.connection
    }
}

impl Connections {
    pub fn new(options: &Options) -> Result<Self> {
        let connector = if options.url.starts_with("mysql://") {
            Connector::Mysql(mysql::Connector::new(options)?)
        } else {
            Connector::Postgres(postgres::Connector::new(options)?)
        };
        Ok(Self {
            connector,
            permits: Semaphore::new(options.connections.max(1) as usize),
            idle: Mutex::default(),
            opened: AtomicU64::new(0),
        })
    }

    /// Takes an idle connection or opens one.
    pub async fn get(&self) -> Result<Lease<'_>> {
        let permit = tokio::time::timeout(WAIT, self.permits.acquire()).await;
        let permit = permit
            .map_err(|_| Error::Unavailable("all connections are in use".into()))?
            .map_err(|error| Error::Unavailable(error.to_string()))?;
        loop {
            let idle = self
                .idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_back();
            let connection = match idle {
                Some(connection) if !connection.is_open() => continue,
                Some(connection) => connection,
                None => self.open().await?,
            };
            return Ok(Lease {
                connection,
                connections: self,
                _permit: permit,
            });
        }
    }

    async fn open(&self) -> Result<Connection> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        let open = async {
            match &self.connector {
                Connector::Postgres(connector) => {
                    connector.connect().await.map(Connection::Postgres)
                }
                Connector::Mysql(connector) => connector.connect().await.map(Connection::Mysql),
            }
        };
        tokio::time::timeout(CONNECT, open)
            .await
            .map_err(|_| Error::Unavailable("it did not accept a connection in time".into()))?
    }

    /// Closes idle connections, for example after one of them was found broken.
    pub fn clear(&self) {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}
