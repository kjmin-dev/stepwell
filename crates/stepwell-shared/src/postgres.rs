//! Sending statements to PostgreSQL.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use futures_util::future::BoxFuture;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use stepwell_core::columns::{Column, Mismatch, Type, Value};
use tokio_postgres::types::{ToSql, Type as PgType};
use tokio_postgres::{Client, Config, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::Error;
use crate::batch::{BEGIN_READ, Param, Statement, Write};
use crate::driver::{ANSWER, KEEPALIVE, Options, Row, answer};
use crate::error::Result;
use crate::statement::{ParamType, Spec};
use crate::tables::{Kind, Shape, Table};

/// Statements that are sent before the first answer is read.
const PIPELINE: usize = 512;

type Parameter<'a> = Box<dyn ToSql + Sync + Send + 'a>;

pub(crate) fn int(
    row: &tokio_postgres::Row,
    column: usize,
) -> std::result::Result<Option<i64>, Mismatch> {
    let kind = row.columns().get(column).ok_or(Mismatch)?.type_();
    let value = match *kind {
        PgType::INT2 => row
            .try_get::<_, Option<i16>>(column)
            .map(|value| value.map(i64::from)),
        PgType::INT4 => row
            .try_get::<_, Option<i32>>(column)
            .map(|value| value.map(i64::from)),
        _ => row.try_get(column),
    };
    value.map_err(|_| Mismatch)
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
    /// The statements that this connection has used, by the address of their description.
    prepared: HashMap<usize, tokio_postgres::Statement>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Connection")
    }
}

/// The description of a statement. Its text is needed only once for each connection.
#[derive(Clone, Copy)]
enum Source {
    Sql(&'static Spec),
    Write(&'static Shape),
}

impl Source {
    fn address(self) -> usize {
        match self {
            Self::Sql(spec) => std::ptr::from_ref(spec).addr(),
            Self::Write(shape) => std::ptr::from_ref(shape).addr(),
        }
    }

    fn text(self) -> Cow<'static, str> {
        match self {
            Self::Sql(spec) => spec.postgres.into(),
            Self::Write(shape) => shape.postgres().into(),
        }
    }

    fn types(self) -> Vec<PgType> {
        match self {
            Self::Sql(spec) => {
                let types = spec.params.iter().map(|param| match param {
                    ParamType::Int => PgType::INT8,
                    ParamType::Text => PgType::TEXT,
                    ParamType::Ints => PgType::INT8_ARRAY,
                    ParamType::Texts => PgType::TEXT_ARRAY,
                });
                types.collect()
            }
            Self::Write(shape) => {
                let parent = (shape.kind != Kind::InsertParent).then_some(PgType::INT8);
                let lists = shape.columns.iter().map(|column| match column.kind {
                    Type::Int => PgType::INT8_ARRAY,
                    Type::Text => PgType::TEXT_ARRAY,
                    Type::Blob => PgType::BYTEA_ARRAY,
                });
                parent.into_iter().chain(lists).collect()
            }
        }
    }
}

/// A statement with its parameters.
struct Call<'a> {
    source: Source,
    params: Vec<Parameter<'a>>,
}

/// The values of one column as an array.
fn list<'a, T>(
    write: &Write<'a>,
    column: usize,
    convert: impl Fn(Value<'a>) -> Option<T>,
) -> Vec<Option<T>> {
    let values = write.rows.iter().map(|row| match row[column] {
        Value::Null => None,
        // The types of a shape are those of its values.
        value => Some(convert(value).expect("a value has the type of its column")),
    });
    values.collect()
}

impl<'a> Call<'a> {
    fn write(parent: Option<i64>, write: &Write<'a>) -> Self {
        let parent = parent.map(|parent| -> Parameter<'a> { Box::new(parent) });
        let columns = write.shape.columns.iter().enumerate();
        let lists = columns.map(|(at, column)| -> Parameter<'a> {
            match column.kind {
                Type::Int => Box::new(list(write, at, |value| match value {
                    Value::Int(value) => Some(value),
                    _ => None,
                })),
                Type::Text => Box::new(list(write, at, |value| match value {
                    Value::Text(value) => Some(value),
                    _ => None,
                })),
                Type::Blob => Box::new(list(write, at, |value| match value {
                    Value::Blob(value) => Some(value),
                    _ => None,
                })),
            }
        });
        Self {
            source: Source::Write(write.shape),
            params: parent.into_iter().chain(lists).collect(),
        }
    }

    fn sql(spec: &'static Spec, params: &[Param<'a>]) -> Self {
        let params = params.iter().map(|param| -> Parameter<'a> {
            match param {
                Param::One(Value::Null) => Box::new(None::<i64>),
                Param::One(Value::Int(value)) => Box::new(*value),
                Param::One(Value::Text(text)) => Box::new(*text),
                Param::One(Value::Blob(blob)) => Box::new(*blob),
                Param::Ints(list) => Box::new(list.clone()),
                Param::Texts(list) => Box::new(list.clone()),
            }
        });
        Self {
            source: Source::Sql(spec),
            params: params.collect(),
        }
    }

    fn new(statement: &Statement<'a>) -> Self {
        match statement {
            Statement::Sql(spec, params) => Self::sql(spec, params),
            Statement::Write(parent, write) => Self::write(Some(*parent), write),
            Statement::InsertParent(write) => Self::write(None, write),
            Statement::BeginRead => Self::sql(&BEGIN_READ.spec, &[]),
        }
    }
}

impl Shape {
    /// The text for PostgreSQL. `$1` is the number of the graph or pool, unless it is inserted. The
    /// other parameters are arrays with the values of each column.
    pub fn postgres(&self) -> String {
        let Table { name, parent, .. } = self.table;
        let first = if self.kind == Kind::InsertParent {
            1
        } else {
            2
        };
        let names = join(self.columns, ", ", |column| column.name.into());
        let arrays: Vec<String> = (first..)
            .take(self.columns.len())
            .map(|number| format!("${number}"))
            .collect();
        let arrays = arrays.join(", ");
        let keys: Vec<Column> = self.columns.iter().copied().filter(|c| c.key).collect();
        let others: Vec<Column> = self.columns.iter().copied().filter(|c| !c.key).collect();
        let set = |source| join(&others, ", ", |c| format!("{0} = {source}.{0}", c.name));
        // The subquery finds each row through the primary key. A join could start with all rows of
        // the graph instead.
        let found = || {
            let is_same = join(&keys, "", |c| format!(" AND r.{0} = v.{0}", c.name));
            format!(
                "(SELECT v.*, (SELECT r.ctid FROM {name} r WHERE r.{parent} = $1{is_same}) \
                 AS found FROM unnest({arrays}) v({names})) v WHERE t.ctid = v.found"
            )
        };
        let insert = || {
            format!("INSERT INTO {name} ({parent}, {names}) SELECT $1, v.* FROM unnest({arrays}) v")
        };
        let conflict = || {
            let keys = join(&keys, "", |c| format!(", {}", c.name));
            format!("{} ON CONFLICT ({parent}{keys}) DO", insert())
        };
        match self.kind {
            Kind::Insert => insert(),
            Kind::InsertNew => format!("{} NOTHING", conflict()),
            Kind::Upsert => format!("{} UPDATE SET {}", conflict(), set("excluded")),
            Kind::InsertParent => format!(
                "INSERT INTO {name} ({names}) SELECT * FROM unnest({arrays}) v RETURNING {parent}"
            ),
            Kind::Update if keys.is_empty() => format!(
                "UPDATE {name} t SET {} FROM unnest({arrays}) v({names}) WHERE t.{parent} = $1",
                set("v")
            ),
            Kind::Update => format!("UPDATE {name} t SET {} FROM {}", set("v"), found()),
            // Several rows can belong to each value. Besides, a claim of another instance can move
            // a row of `dispatch` at any time, so its place is not enough.
            Kind::Delete if keys.len() == 1 => {
                format!("DELETE FROM {name} WHERE {parent} = $1 AND {names} = ANY({arrays})")
            }
            Kind::Delete => format!("DELETE FROM {name} t USING {}", found()),
        }
    }
}

fn join(columns: &[Column], separator: &str, text: impl Fn(&Column) -> String) -> String {
    let texts: Vec<String> = columns.iter().map(text).collect();
    texts.join(separator)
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
    async fn prepare(&mut self, calls: &[Call<'_>]) -> Result<()> {
        let mut missing: Vec<Source> = Vec::new();
        for Call { source, .. } in calls {
            let address = source.address();
            if !self.prepared.contains_key(&address)
                && missing.iter().all(|other| other.address() != address)
            {
                missing.push(*source);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let texts: Vec<_> = missing
            .iter()
            .map(|source| (source.text(), source.types()))
            .collect();
        let client = &self.client;
        let running = texts
            .iter()
            .map(|(text, types)| -> BoxFuture<'_, _> {
                Box::pin(client.prepare_typed(text, types))
            })
            .collect();
        let statements = in_order(running).await?;
        let addresses = missing.into_iter().map(Source::address);
        self.prepared.extend(addresses.zip(statements));
        Ok(())
    }

    /// A statement after a failed one has no effect: the server refuses it, and it answers a
    /// commit of the failed transaction with a rollback. The caller gets the first error.
    pub async fn run(&mut self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        let mut out = Vec::with_capacity(statements.len());
        for part in statements.chunks(PIPELINE) {
            let calls: Vec<Call<'_>> = part.iter().map(Call::new).collect();
            self.prepare(&calls).await?;
            let mut running: Vec<BoxFuture<'_, _>> = Vec::with_capacity(calls.len());
            for call in &calls {
                let statement = &self.prepared[&call.source.address()];
                let params: Vec<&(dyn ToSql + Sync)> = call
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
