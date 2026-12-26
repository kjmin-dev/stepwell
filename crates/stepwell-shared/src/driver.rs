//! Connections to either database.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use stepwell_core::Bytes;
use stepwell_core::columns::Mismatch;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

use crate::batch::Statement;
use crate::error::Result;
use crate::{Error, mysql, postgres};

/// Longest time to wait for a free connection.
const WAIT: Duration = Duration::from_secs(5);
/// Longest time to open a connection.
const CONNECT: Duration = Duration::from_secs(10);
/// Longest time to wait for the answer to a statement. The database gives up earlier (`SET
/// statement_timeout` and `innodb_lock_wait_timeout`), so nobody is there any more.
pub(crate) const ANSWER: Duration = Duration::from_secs(40);
/// Longest time to roll back. If it takes longer, the connection is closed instead.
const ROLLBACK: Duration = Duration::from_secs(5);
/// Time without traffic after which the system checks whether the other side still exists.
pub(crate) const KEEPALIVE: Duration = Duration::from_secs(30);
/// Time after which an unused connection is closed. Databases, proxies, and firewalls close them as
/// well, most of them after four minutes or later, and MySQL tells that only with the next statement.
const IDLE: Duration = Duration::from_mins(3);

/// Waits for an answer of the database, but not forever: its host can disappear without closing
/// the connection. The limit applies to each statement, so a long list of them can take longer.
pub(crate) async fn answer<T, E>(
    running: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T>
where
    Error: From<E>,
{
    match tokio::time::timeout(ANSWER, running).await {
        Ok(result) => Ok(result?),
        Err(_) => Err(Error::Unavailable("it did not answer in time".into())),
    }
}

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
    fn int(&self, column: usize) -> std::result::Result<Option<i64>, Mismatch> {
        match self {
            Self::Postgres(row) => postgres::int(row, column),
            Self::Mysql(row) => mysql::int(row, column),
        }
    }

    fn text(&self, column: usize) -> std::result::Result<Option<String>, Mismatch> {
        match self {
            Self::Postgres(row) => row.try_get(column).map_err(|_| Mismatch),
            Self::Mysql(row) => {
                let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).map_err(|_| Mismatch);
                mysql::bytes(row, column)?.map(text).transpose()
            }
        }
    }

    fn blob(&self, column: usize) -> std::result::Result<Option<Bytes>, Mismatch> {
        match self {
            Self::Postgres(row) => {
                let bytes: Option<&[u8]> = row.try_get(column).map_err(|_| Mismatch)?;
                Ok(bytes.map(Bytes::from))
            }
            Self::Mysql(row) => Ok(mysql::bytes(row, column)?.map(Bytes::from)),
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
    /// have no effect, even a commit, and the caller has to roll back or drop the connection.
    pub async fn run(&mut self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        match self {
            Self::Postgres(connection) => connection.run(statements).await,
            Self::Mysql(connection) => connection.run(statements).await,
        }
    }

    /// Runs a statement in the dialect of the database.
    pub async fn raw(&mut self, sql: &str) -> Result<Vec<Row>> {
        answer(self.raw_slow(sql)).await
    }

    /// The same without a time limit, for changes of the schema.
    pub async fn raw_slow(&mut self, sql: &str) -> Result<Vec<Row>> {
        match self {
            Self::Postgres(connection) => connection.raw(sql).await,
            Self::Mysql(connection) => connection.raw(sql).await,
        }
    }

    fn is_open(&self) -> bool {
        match self {
            Self::Postgres(connection) => connection.is_open(),
            // The next statement tells. Connections are not idle for long.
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
    /// Connections and when they were given back. The most recently used ones are at the end.
    idle: Mutex<VecDeque<(Instant, Connection)>>,
    /// Increases when connections are found broken. Older ones are not used again.
    epoch: AtomicU64,
    /// Connections that were opened, for tests.
    opened: AtomicU64,
}

/// A connection that is in use. It is closed unless it is given back.
pub(crate) struct Lease<'a> {
    connection: Connection,
    connections: &'a Connections,
    epoch: u64,
    _permit: SemaphorePermit<'a>,
}

impl Lease<'_> {
    /// Like [`Connection::run`]. If the database is not available, the idle connections are
    /// probably broken too, so they are closed.
    pub async fn run(&mut self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        let result = self.connection.run(statements).await;
        if matches!(result, Err(Error::Unavailable(_))) {
            self.connections.clear();
        }
        result
    }

    /// Gives a connection back that has no open transaction.
    pub fn release(self) {
        let mut idle = self
            .connections
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.epoch == self.connections.epoch.load(Ordering::Relaxed) {
            idle.push_back((Instant::now(), self.connection));
        }
        // Every instance looks for due timers all the time, so this happens often enough.
        close_unused(&mut idle);
    }

    /// Rolls the transaction back and gives the connection back if that has worked.
    pub async fn roll_back(mut self) {
        let rollback = tokio::time::timeout(ROLLBACK, self.connection.raw("ROLLBACK"));
        if matches!(rollback.await, Ok(Ok(_))) {
            self.release();
        }
    }
}

/// Closes connections that nobody has used for some time.
fn close_unused(idle: &mut VecDeque<(Instant, Connection)>) {
    while idle
        .front()
        .is_some_and(|(since, _)| since.elapsed() >= IDLE)
    {
        idle.pop_front();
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
            epoch: AtomicU64::new(0),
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
            let epoch = self.epoch.load(Ordering::Relaxed);
            let idle = {
                let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
                close_unused(&mut idle);
                idle.pop_back()
            };
            let connection = match idle {
                Some((_, connection)) if !connection.is_open() => continue,
                Some((_, connection)) => connection,
                None => self.open().await?,
            };
            return Ok(Lease {
                connection,
                connections: self,
                epoch,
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

    /// Closes idle connections after one of them was found broken. Those that are in use are not
    /// given back.
    pub fn clear(&self) {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        self.epoch.fetch_add(1, Ordering::Relaxed);
        idle.clear();
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

    use super::*;
    use crate::batch::CLOCK;

    /// Knows just enough of the protocol of PostgreSQL to open a connection, and then stays
    /// silent. Reports when a statement arrives.
    async fn fall_silent(mut stream: TcpStream, arrived: mpsc::UnboundedSender<()>) {
        let mut buffer = [0; 4_096];
        for answer in [&b"R\0\0\0\x08\0\0\0\0"[..], b"C\0\0\0\x08SET\0"] {
            assert_ne!(stream.read(&mut buffer).await.unwrap(), 0);
            stream.write_all(answer).await.unwrap();
            stream.write_all(b"Z\0\0\0\x05I").await.unwrap();
        }
        assert_ne!(stream.read(&mut buffer).await.unwrap(), 0);
        arrived.send(()).unwrap();
        std::future::pending::<()>().await;
        drop(stream);
    }

    /// Three connections to a database that accepts them and then stays silent, and what tells
    /// when a statement arrives there.
    async fn silent_database() -> (Connections, mpsc::UnboundedReceiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (arrived, statements) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(fall_silent(stream, arrived.clone()));
            }
        });
        let connections = Connections::new(&Options {
            url: format!("postgres://u@127.0.0.1:{port}/d"),
            connections: 3,
            tls: false,
            ca_file: None,
        });
        (connections.unwrap(), statements)
    }

    #[tokio::test]
    async fn unused_connections_are_closed_after_some_time() {
        let (connections, _statements) = silent_database().await;
        let count = || connections.idle.lock().unwrap().len();
        let first = connections.get().await.unwrap();
        let second = connections.get().await.unwrap();
        first.release();
        second.release();
        tokio::time::pause();
        // One of them is used all the time.
        for _ in 0..5 {
            assert_eq!(count(), 2);
            tokio::time::advance(IDLE / 5).await;
            connections.get().await.unwrap().release();
        }
        assert_eq!(count(), 1);
        assert_eq!(connections.opened.load(Ordering::Relaxed), 2);
        // Nobody needs a connection for some time, and then the old one is not used again.
        tokio::time::advance(IDLE).await;
        tokio::time::resume();
        connections.get().await.unwrap().release();
        assert_eq!(count(), 1);
        assert_eq!(connections.opened.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn a_silent_database_does_not_hold_connections_forever() {
        let (connections, mut statements) = silent_database().await;
        let mut used = connections.get().await.unwrap();
        let other = connections.get().await.unwrap();
        connections.get().await.unwrap().release();
        let hangs = async { used.run(&[CLOCK.with(())]).await.unwrap_err() };
        let silence = async {
            statements.recv().await.unwrap();
            // From here on, nothing happens until the time is over.
            tokio::time::pause();
        };
        let (error, ()) = tokio::join!(hangs, silence);
        assert!(matches!(error, Error::Unavailable(_)), "{error}");
        let started = Instant::now();
        used.roll_back().await;
        assert!(started.elapsed() <= ROLLBACK * 2);
        // Neither an idle connection nor one that was in use at that time is used again.
        other.release();
        assert!(connections.idle.lock().unwrap().is_empty());
    }
}
