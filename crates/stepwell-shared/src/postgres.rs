//! Sending statements to PostgreSQL.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use futures_util::future::BoxFuture;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use stepwell_core::columns::Value;
use tokio_postgres::types::{ToSql, Type as PgType};
use tokio_postgres::{Client, Config, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::batch::{Param, Statement, Write};
use crate::driver::{ANSWER, KEEPALIVE, Options, Row, answer};
use crate::error::Result;
use crate::tables::{Kind, Type, type_of};
use crate::{Error, tables};

/// Statements that are sent before the first answer is read.
const PIPELINE: usize = 512;

type Parameter<'a> = Box<dyn ToSql + Sync + Send + 'a>;

pub(crate) fn int(row: &tokio_postgres::Row, column: usize) -> Option<i64> {
    match *row.columns().get(column)?.type_() {
        PgType::INT2 => row.try_get::<_, i16>(column).ok().map(i64::from),
        PgType::INT4 => row.try_get::<_, i32>(column).ok().map(i64::from),
        _ => row.try_get(column).ok(),
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(error: tokio_postgres::Error) -> Self {
        let mut message = error.to_string();
        if let Some(database) = error.as_db_error() {
            let code = database.code().code();
            message = format!("{} ({code})", database.message());
            return match code {
                // Serialization failure, deadlock, unique violation and lock timeout.
                "40001" | "40P01" | "23505" | "55P03" => Self::Conflict(message),
                // The server is shutting down, starting, or has too many connections, or it is a
                // replica now.
                "57P01" | "57P02" | "57P03" | "53300" | "25006" => Self::Unavailable(message),
                _ => Self::Failed(message),
            };
        }
        if let Some(cause) = std::error::Error::source(&error) {
            let _ = write!(message, ": {cause}");
        }
        Self::Unavailable(message)
    }
}

pub(crate) struct Connector {
    config: Config,
    tls: Option<MakeRustlsConnect>,
}

impl Connector {
    pub fn new(options: &Options) -> Result<Self> {
        let invalid = |error: String| Error::Unsuitable(format!("the address is invalid: {error}"));
        let mut config: Config = options
            .url
            .parse()
            .map_err(|error: tokio_postgres::Error| invalid(error.to_string()))?;
        config.application_name("stepwell");
        if config.get_tcp_user_timeout().is_none() {
            config.tcp_user_timeout(ANSWER);
        }
        // The address can contain other values. Two hours are the default.
        if config.get_keepalives_idle() == Duration::from_hours(2) {
            config.keepalives_idle(KEEPALIVE);
        }
        if config.get_keepalives_interval().is_none() {
            config.keepalives_interval(KEEPALIVE / 3);
        }
        if config.get_keepalives_retries().is_none() {
            config.keepalives_retries(3);
        }
        if !options.tls {
            config.ssl_mode(tokio_postgres::config::SslMode::Disable);
            return Ok(Self { config, tls: None });
        }
        config.ssl_mode(tokio_postgres::config::SslMode::Require);
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        if let Some(path) = &options.ca_file {
            let invalid = |error: String| {
                Error::Unsuitable(format!(
                    "cannot read certificates in {}: {error}",
                    path.display()
                ))
            };
            let certificates =
                CertificateDer::pem_file_iter(path).map_err(|error| invalid(error.to_string()))?;
            for certificate in certificates {
                let certificate = certificate.map_err(|error| invalid(error.to_string()))?;
                roots
                    .add(certificate)
                    .map_err(|error| invalid(error.to_string()))?;
            }
        }
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let tls = rustls::ClientConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()
            .map_err(|error| Error::Unsuitable(error.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Self {
            config,
            tls: Some(MakeRustlsConnect::new(tls)),
        })
    }

    pub async fn connect(&self) -> Result<Connection> {
        let client = if let Some(tls) = &self.tls {
            let (client, connection) = self.config.connect(tls.clone()).await?;
            // The task ends with the connection. The next statement returns the error.
            tokio::spawn(connection);
            client
        } else {
            let (client, connection) = self.config.connect(NoTls).await?;
            tokio::spawn(connection);
            client
        };
        // Every query finds its rows through an index. The planner does not know that while the
        // statistics of a table are old, for example right after a large graph was submitted.
        client
            .batch_execute(
                "SET synchronous_commit = on; SET default_transaction_isolation = 'read committed'; \
                 SET idle_in_transaction_session_timeout = '60s'; SET lock_timeout = '10s'; \
                 SET statement_timeout = '30s'; \
                 SET plan_cache_mode = force_generic_plan; SET jit = off; \
                 SET enable_seqscan = off; SET enable_hashjoin = off; SET enable_mergejoin = off",
            )
            .await?;
        Ok(Connection {
            client,
            prepared: HashMap::new(),
        })
    }
}

pub(crate) struct Connection {
    client: Client,
    prepared: HashMap<String, tokio_postgres::Statement>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Connection")
    }
}

/// A statement with typed parameters.
struct Prepared<'a> {
    sql: String,
    types: Vec<PgType>,
    params: Vec<Parameter<'a>>,
}

impl<'a> Prepared<'a> {
    fn plain(sql: &str) -> Self {
        Self {
            sql: sql.to_owned(),
            types: Vec::new(),
            params: Vec::new(),
        }
    }

    fn push(&mut self, kind: PgType, value: Parameter<'a>) {
        self.types.push(kind);
        self.params.push(value);
    }

    fn push_param(&mut self, param: &Param<'a>) {
        match param {
            Param::One(Value::Null) => self.push(PgType::INT8, Box::new(None::<i64>)),
            Param::One(Value::Int(value)) => self.push(PgType::INT8, Box::new(*value)),
            Param::One(Value::Text(text)) => self.push(PgType::TEXT, Box::new(*text)),
            Param::One(Value::Blob(blob)) => self.push(PgType::BYTEA, Box::new(*blob)),
            Param::Ints(list) => self.push(PgType::INT8_ARRAY, Box::new(list.clone())),
            Param::Texts(list) => self.push(PgType::TEXT_ARRAY, Box::new(list.clone())),
        }
    }

    /// Adds the values of one column as an array.
    fn push_column(&mut self, name: &str, write: &Write<'a>, column: usize) {
        let values = write.rows.iter().map(|row| row[column]);
        match type_of(name) {
            Type::Int => {
                let list: Vec<Option<i64>> = values
                    .map(|value| {
                        if let Value::Int(value) = value {
                            Some(value)
                        } else {
                            None
                        }
                    })
                    .collect();
                self.push(PgType::INT8_ARRAY, Box::new(list));
            }
            Type::Text => {
                let list: Vec<Option<&'a str>> = values
                    .map(|value| {
                        if let Value::Text(value) = value {
                            Some(value)
                        } else {
                            None
                        }
                    })
                    .collect();
                self.push(PgType::TEXT_ARRAY, Box::new(list));
            }
            Type::Blob => {
                let list: Vec<Option<&'a [u8]>> = values
                    .map(|value| {
                        if let Value::Blob(value) = value {
                            Some(value)
                        } else {
                            None
                        }
                    })
                    .collect();
                self.push(PgType::BYTEA_ARRAY, Box::new(list));
            }
        }
    }

    fn write(parent: Option<i64>, write: &Write<'a>) -> Self {
        let mut prepared = Self::plain("");
        let mut arrays = String::new();
        if let Some(parent) = parent {
            prepared.push(PgType::INT8, Box::new(parent));
        }
        let first = prepared.params.len() + 1;
        for (column, name) in write.columns.iter().enumerate() {
            let comma = if column > 0 { ", " } else { "" };
            let _ = write!(arrays, "{comma}${}", column + first);
            prepared.push_column(name, write, column);
        }
        let table = write.table.name;
        let columns = write.columns.join(", ");
        let tables::Table {
            parent: number,
            key,
            ..
        } = write.table;
        prepared.sql = match write.kind {
            Kind::Insert | Kind::InsertNew | Kind::Upsert => {
                let mut sql = if parent.is_some() {
                    format!(
                        "INSERT INTO {table} ({number}, {columns}) \
                         SELECT $1, v.* FROM unnest({arrays}) v"
                    )
                } else {
                    format!("INSERT INTO {table} ({columns}) SELECT * FROM unnest({arrays}) v")
                };
                if write.kind != Kind::Insert {
                    let key = [&[*number], *key].concat().join(", ");
                    let _ = write!(sql, " ON CONFLICT ({key}) DO ");
                }
                if write.kind == Kind::InsertNew {
                    sql.push_str("NOTHING");
                } else if write.kind == Kind::Upsert {
                    sql.push_str("UPDATE SET ");
                    push_assignments(&mut sql, write, "excluded");
                }
                sql
            }
            Kind::Update | Kind::Delete => {
                // The subquery finds each row through the primary key. A join could start with
                // all rows of the graph instead.
                let (source, found) = if key.is_empty() {
                    (
                        format!("unnest({arrays}) v({columns})"),
                        format!("t.{number} = $1"),
                    )
                } else {
                    let mut find = format!("SELECT r.ctid FROM {table} r WHERE r.{number} = $1");
                    push_conditions(&mut find, write);
                    let source = format!(
                        "(SELECT v.*, ({find}) AS found FROM unnest({arrays}) v({columns})) v"
                    );
                    (source, "t.ctid = v.found".to_owned())
                };
                if write.kind == Kind::Update {
                    let mut sql = format!("UPDATE {table} t SET ");
                    push_assignments(&mut sql, write, "v");
                    let _ = write!(sql, " FROM {source} WHERE {found}");
                    sql
                } else if write.columns.len() == 1 {
                    // Several rows can belong to each value. Besides, a claim of another instance
                    // can move a row of `dispatch` at any time, so its place is not enough.
                    format!("DELETE FROM {table} WHERE {number} = $1 AND {columns} = ANY({arrays})")
                } else {
                    format!("DELETE FROM {table} t USING {source} WHERE {found}")
                }
            }
        };
        prepared
    }

    fn new(statement: &Statement<'a>) -> Self {
        match statement {
            Statement::Sql(sql, params) => {
                let sql = sql
                    .postgres()
                    .replace("IN {", "= ANY(ARRAY(")
                    .replace('}', "))");
                let mut prepared = Self::plain(&sql);
                for param in params {
                    prepared.push_param(param);
                }
                prepared
            }
            Statement::Write(parent, write) => Self::write(Some(*parent), write),
            Statement::InsertParent(write) => {
                let mut prepared = Self::write(None, write);
                let _ = write!(prepared.sql, " RETURNING {}", write.table.parent);
                prepared
            }
            Statement::Begin => Self::plain("BEGIN"),
            Statement::BeginRead => {
                Self::plain("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            }
            Statement::Commit => Self::plain("COMMIT"),
            Statement::Clock => {
                Self::plain("SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint")
            }
        }
    }
}

fn push_assignments(sql: &mut String, write: &Write<'_>, source: &str) {
    let changing = write
        .columns
        .iter()
        .filter(|name| !write.table.key.contains(name));
    for (index, name) in changing.enumerate() {
        let comma = if index > 0 { ", " } else { "" };
        let _ = write!(sql, "{comma}{name} = {source}.{name}");
    }
}

fn push_conditions(sql: &mut String, write: &Write<'_>) {
    for name in write
        .columns
        .iter()
        .filter(|name| write.table.key.contains(name))
    {
        let _ = write!(sql, " AND r.{name} = v.{name}");
    }
}

impl Connection {
    pub fn is_open(&self) -> bool {
        !self.client.is_closed()
    }

    pub async fn raw(&mut self, sql: &str) -> Result<Vec<Row>> {
        Ok(self
            .client
            .query(sql, &[])
            .await?
            .into_iter()
            .map(Row::Postgres)
            .collect())
    }

    /// Prepares the statements that this connection has not used yet, with one round trip.
    async fn prepare(&mut self, list: &[Prepared<'_>]) -> Result<()> {
        let mut missing: Vec<&Prepared<'_>> = Vec::new();
        for prepared in list {
            if !self.prepared.contains_key(&prepared.sql)
                && missing.iter().all(|other| other.sql != prepared.sql)
            {
                missing.push(prepared);
            }
        }
        let client = &self.client;
        let running = missing
            .iter()
            .map(|prepared| -> BoxFuture<'_, _> {
                Box::pin(client.prepare_typed(&prepared.sql, &prepared.types))
            })
            .collect();
        let statements = in_order(running).await?;
        for (prepared, statement) in missing.into_iter().zip(statements) {
            self.prepared.insert(prepared.sql.clone(), statement);
        }
        Ok(())
    }

    /// A statement after a failed one has no effect: the server refuses it, and it answers a
    /// commit of the failed transaction with a rollback. The caller gets the first error.
    pub async fn run(&mut self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        let mut out = Vec::with_capacity(statements.len());
        for part in statements.chunks(PIPELINE) {
            let list: Vec<Prepared<'_>> = part.iter().map(Prepared::new).collect();
            self.prepare(&list).await?;
            let mut running: Vec<BoxFuture<'_, _>> = Vec::with_capacity(list.len());
            for prepared in &list {
                let statement = &self.prepared[&prepared.sql];
                let params: Vec<&(dyn ToSql + Sync)> = prepared
                    .params
                    .iter()
                    .map(|param| &**param as &(dyn ToSql + Sync))
                    .collect();
                let client = &self.client;
                running.push(Box::pin(
                    async move { client.query(statement, &params).await },
                ));
            }
            for rows in in_order(running).await? {
                out.push(rows.into_iter().map(Row::Postgres).collect());
            }
        }
        Ok(out)
    }
}

/// Sends all queries at once in their order and collects their answers, which arrive in the same
/// order. Returns the first error. If a query cannot be sent, the following ones are not sent
/// either, because the last one can be a commit.
async fn in_order<T: Send, E: Send>(
    mut running: Vec<BoxFuture<'_, std::result::Result<T, E>>>,
) -> Result<Vec<T>>
where
    Error: From<E>,
{
    poll_fn(|context| {
        // The first poll of a query sends it. An answer can be here already only if this thread was
        // suspended in between, or after an error of the connection or of a parameter.
        for query in &mut running {
            if let Poll::Ready(result) = Pin::new(&mut *query).poll(context) {
                let is_error = result.is_err();
                *query = Box::pin(std::future::ready(result));
                if is_error {
                    break;
                }
            }
        }
        Poll::Ready(())
    })
    .await;
    let mut done = Vec::with_capacity(running.len());
    for query in running {
        done.push(answer(query).await?);
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn nothing_is_sent_after_a_statement_that_cannot_be_sent() {
        let sent = &AtomicUsize::new(0);
        let failed = |text: &str| Err::<u8, _>(Error::Failed(text.into()));
        let answer = |result: Result<u8>| -> BoxFuture<'_, _> {
            Box::pin(async move {
                sent.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
                result
            })
        };
        let run = async |running| in_order(running).await.map_err(|error| error.to_string());
        let error = |text: &str| Err(Error::Failed(text.into()).to_string());
        let refused: BoxFuture<'_, _> = Box::pin(std::future::ready(failed("too large")));
        let running = vec![answer(Ok(1)), refused, answer(Ok(3))];
        assert_eq!(run(running).await, error("too large"));
        assert_eq!(sent.load(Ordering::Relaxed), 1);
        // The first error in the order of the statements counts.
        let running = vec![answer(Ok(1)), answer(failed("1")), answer(failed("2"))];
        assert_eq!(run(running).await, error("1"));
        // An answer that is already here does not keep the others from being sent together. They
        // are answered only when both have arrived.
        let both = &tokio::sync::Barrier::new(2);
        let together = |number: u8| -> BoxFuture<'_, _> {
            Box::pin(async move {
                both.wait().await;
                Ok(number)
            })
        };
        let early: BoxFuture<'_, _> = Box::pin(std::future::ready(Ok(1)));
        let running = run(vec![early, together(2), together(3)]);
        let answers = tokio::time::timeout(Duration::from_secs(10), running).await;
        assert_eq!(answers.unwrap(), Ok(vec![1, 2, 3]));
    }
}
