//! Sending statements to MySQL.
//!
//! MySQL answers a prepared statement before it accepts the next one, but it runs several text
//! statements that arrive together. Values are therefore part of the text: numbers as they are,
//! names in quotes if they consist of harmless characters, and everything else in hexadecimal.

use std::fmt::Write as _;

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, OptsBuilder, SslOpts, Value as MyValue};
use stepwell_core::columns::Value;

use crate::Error;
use crate::batch::{Param, Statement, Write};
use crate::driver::{KEEPALIVE, Options, Row, answer};
use crate::error::Result;
use crate::tables::Kind;

/// Size at which a text is sent. The server accepts at least 16 MiB.
const TEXT: usize = 4 << 20;
/// Size at which rows are continued in another statement.
const ROWS: usize = 1 << 20;
/// From this number of rows on, an update joins a list of rows.
const JOINED: usize = 8;

pub(crate) fn bytes(row: &mysql_async::Row, column: usize) -> Option<&[u8]> {
    match row.as_ref(column)? {
        MyValue::Bytes(bytes) => Some(bytes),
        _ => None,
    }
}

pub(crate) fn int(row: &mysql_async::Row, column: usize) -> Option<i64> {
    match row.as_ref(column)? {
        MyValue::Int(value) => Some(*value),
        MyValue::UInt(value) => i64::try_from(*value).ok(),
        MyValue::Bytes(bytes) => std::str::from_utf8(bytes).ok()?.parse().ok(),
        _ => None,
    }
}

impl From<mysql_async::Error> for Error {
    fn from(error: mysql_async::Error) -> Self {
        match error {
            mysql_async::Error::Server(error) => {
                let message = format!("{} ({})", error.message, error.code);
                match error.code {
                    // Duplicate key, lock timeout, deadlock, and a conflict in a replication group.
                    1062 | 1205 | 1213 | 3101 => Self::Conflict(message),
                    // Too many connections, shutdown, and a connection that the server has closed.
                    // The last three mean that the server accepts no writes. It is probably not
                    // the primary any more, so a new connection may help.
                    1040 | 1053 | 1203 | 4031 | 1290 | 1836 | 3100 => Self::Unavailable(message),
                    _ => Self::Failed(message),
                }
            }
            error => Self::Unavailable(error.to_string()),
        }
    }
}

pub(crate) struct Connector(Opts);

impl Connector {
    pub fn new(options: &Options) -> Result<Self> {
        let opts = Opts::from_url(&options.url)
            .map_err(|error| Error::Unsuitable(format!("the address is invalid: {error}")))?;
        let keepalive = opts.tcp_keepalive().unwrap_or(KEEPALIVE);
        let mut builder = OptsBuilder::from_opts(opts)
            .tcp_keepalive(Some(keepalive))
            .tcp_nodelay(true)
            .prefer_socket(false)
            .stmt_cache_size(0)
            .setup(vec![
                "SET NAMES utf8mb4, time_zone = '+00:00', \
                 sql_mode = 'STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES', \
                 innodb_lock_wait_timeout = 10, group_concat_max_len = 1024, \
                 wait_timeout = 600",
                "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
            ]);
        if options.tls {
            let mut tls = SslOpts::default();
            if let Some(path) = &options.ca_file {
                tls = tls.with_root_certs(vec![path.clone().into()]);
            }
            builder = builder.ssl_opts(tls);
        } else {
            builder = builder.ssl_opts(None);
        }
        Ok(Self(builder.into()))
    }

    pub async fn connect(&self) -> Result<Connection> {
        Ok(Connection(Conn::new(self.0.clone()).await?))
    }
}

#[derive(Debug)]
pub(crate) struct Connection(Conn);

fn push_hex(sql: &mut String, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    sql.reserve(bytes.len() * 2 + 3);
    sql.push_str("x'");
    for byte in bytes {
        sql.push(char::from(DIGITS[usize::from(byte >> 4)]));
        sql.push(char::from(DIGITS[usize::from(byte & 15)]));
    }
    sql.push('\'');
}

fn push_text(sql: &mut String, text: &str) {
    let is_harmless = |byte: u8| {
        byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/' | b'~' | b'@' | b'+')
    };
    if text.bytes().all(is_harmless) {
        sql.push('\'');
        sql.push_str(text);
        sql.push('\'');
    } else {
        sql.push_str("CONVERT(");
        push_hex(sql, text.as_bytes());
        sql.push_str(" USING utf8mb4)");
    }
}

fn push_value(sql: &mut String, value: &Value<'_>) {
    match value {
        Value::Null => sql.push_str("NULL"),
        Value::Int(value) => {
            let _ = write!(sql, "{value}");
        }
        Value::Text(text) => push_text(sql, text),
        Value::Blob(blob) => push_hex(sql, blob),
    }
}

fn push_list<T>(sql: &mut String, list: &[T], push: impl Fn(&mut String, &T)) {
    if list.is_empty() {
        // An empty list is not allowed, and nothing is equal to NULL.
        sql.push_str("(NULL)");
        return;
    }
    for (index, value) in list.iter().enumerate() {
        sql.push(if index == 0 { '(' } else { ',' });
        push(sql, value);
    }
    sql.push(')');
}

/// Translates the common dialect.
fn push_sql(out: &mut String, sql: &str, params: &[Param<'_>]) {
    let sql = sql.replace('{', "(").replace('}', ")");
    let mut parts = sql.split('$');
    out.push_str(parts.next().unwrap_or_default());
    for part in parts {
        let digits = part.bytes().take_while(u8::is_ascii_digit).count();
        let number: usize = part[..digits].parse().unwrap_or(0);
        let mut rest = &part[digits..];
        match &params[number - 1] {
            Param::One(value) => push_value(out, value),
            list => {
                out.truncate(out.trim_end_matches("= ANY(").len());
                out.push_str("IN ");
                match list {
                    Param::Ints(list) => push_list(out, list, |out, value| {
                        let _ = write!(out, "{value}");
                    }),
                    Param::Texts(list) => push_list(out, list, |out, text| push_text(out, text)),
                    Param::One(_) => {}
                }
                rest = rest.strip_prefix(')').unwrap_or(rest);
            }
        }
        out.push_str(rest);
    }
}

fn push_row(sql: &mut String, parent: Option<i64>, row: &[Value<'_>]) {
    sql.push('(');
    if let Some(parent) = parent {
        let _ = write!(sql, "{parent}");
    }
    for (index, value) in row.iter().enumerate() {
        if index > 0 || parent.is_some() {
            sql.push(',');
        }
        push_value(sql, value);
    }
    sql.push(')');
}

/// Collects statements, and sends them when there is enough text.
struct Batch<'c> {
    connection: &'c mut Conn,
    sql: String,
    /// For each statement in the text, whether its result belongs to the caller.
    results: Vec<bool>,
    out: Vec<Vec<Row>>,
}

impl Batch<'_> {
    async fn end(&mut self, is_result: bool) -> Result<()> {
        self.results.push(is_result);
        if self.sql.len() >= TEXT {
            self.send().await?;
        } else {
            self.sql.push(';');
        }
        Ok(())
    }

    async fn send(&mut self) -> Result<()> {
        if self.results.is_empty() {
            return Ok(());
        }
        let sql = std::mem::take(&mut self.sql);
        let sql = sql.trim_end_matches(';');
        let mut results = answer(self.connection.query_iter(sql)).await?;
        for is_result in self.results.drain(..) {
            let rows: Vec<mysql_async::Row> = answer(results.collect()).await?;
            if is_result {
                self.out.push(rows.into_iter().map(Row::Mysql).collect());
            }
        }
        answer(results.drop_result()).await?;
        Ok(())
    }

    async fn insert(&mut self, parent: Option<i64>, write: &Write<'_>) -> Result<()> {
        let table = write.table;
        let columns = write.columns.join(", ");
        let number = parent.map_or_else(String::new, |_| format!("{}, ", table.parent));
        let (mut is_first, mut start) = (true, 0);
        for (index, row) in write.rows.iter().enumerate() {
            if is_first {
                start = self.sql.len();
                let _ = write!(
                    self.sql,
                    "INSERT INTO {} ({number}{columns}) VALUES ",
                    table.name
                );
            } else {
                self.sql.push(',');
            }
            push_row(&mut self.sql, parent, row);
            let is_last = index + 1 == write.rows.len();
            is_first = is_last || self.sql.len() - start >= ROWS;
            if is_first {
                if write.kind == Kind::InsertNew {
                    // INSERT IGNORE would hide other errors as well.
                    let (table, number) = (table.name, table.parent);
                    let _ = write!(
                        self.sql,
                        " ON DUPLICATE KEY UPDATE {number} = {table}.{number}"
                    );
                } else if write.kind == Kind::Upsert {
                    self.sql.push_str(" AS v ON DUPLICATE KEY UPDATE ");
                    let changing = write
                        .columns
                        .iter()
                        .filter(|name| !table.key.contains(name));
                    for (index, name) in changing.enumerate() {
                        let comma = if index > 0 { ", " } else { "" };
                        let _ = write!(self.sql, "{comma}{name} = v.{name}");
                    }
                }
                self.end(is_last).await?;
            }
        }
        Ok(())
    }

    async fn update(&mut self, parent: i64, write: &Write<'_>) -> Result<()> {
        let table = write.table;
        let is_key = |name: &&str| table.key.contains(name);
        if write.rows.len() < JOINED {
            for (index, row) in write.rows.iter().enumerate() {
                let _ = write!(self.sql, "UPDATE {} SET ", table.name);
                let mut comma = "";
                for (name, value) in write
                    .columns
                    .iter()
                    .zip(row)
                    .filter(|(name, _)| !is_key(name))
                {
                    let _ = write!(self.sql, "{comma}{name} = ");
                    push_value(&mut self.sql, value);
                    comma = ", ";
                }
                let _ = write!(self.sql, " WHERE {} = {parent}", table.parent);
                for (name, value) in write
                    .columns
                    .iter()
                    .zip(row)
                    .filter(|(name, _)| is_key(name))
                {
                    let _ = write!(self.sql, " AND {name} = ");
                    push_value(&mut self.sql, value);
                }
                self.end(index + 1 == write.rows.len()).await?;
            }
            return Ok(());
        }
        let mut rows = write.rows.iter().peekable();
        while rows.peek().is_some() {
            let start = self.sql.len();
            let _ = write!(self.sql, "UPDATE {} t JOIN (VALUES ", table.name);
            let mut comma = "";
            for row in rows.by_ref().take(1_000) {
                let _ = write!(self.sql, "{comma}ROW");
                push_row(&mut self.sql, None, row);
                comma = ",";
                if self.sql.len() - start >= ROWS {
                    break;
                }
            }
            let columns = write.columns.join(", ");
            let _ = write!(
                self.sql,
                ") AS v({columns}) ON t.{} = {parent}",
                table.parent
            );
            for (column, name) in write.columns.iter().enumerate() {
                if !is_key(name) {
                    continue;
                }
                // Without this, MySQL would compare names in the character set of the connection,
                // where upper and lower case are equal.
                if matches!(write.rows[0][column], Value::Text(_)) {
                    let _ = write!(
                        self.sql,
                        " AND t.{name} = CONVERT(v.{name} USING ascii) COLLATE ascii_bin"
                    );
                } else {
                    let _ = write!(self.sql, " AND t.{name} = v.{name}");
                }
            }
            self.sql.push_str(" SET ");
            for (index, name) in write
                .columns
                .iter()
                .filter(|name| !is_key(name))
                .enumerate()
            {
                let comma = if index > 0 { ", " } else { "" };
                let _ = write!(self.sql, "{comma}t.{name} = v.{name}");
            }
            self.end(rows.peek().is_none()).await?;
        }
        Ok(())
    }

    async fn delete(&mut self, parent: i64, write: &Write<'_>) -> Result<()> {
        let parts = write.rows.chunks(1_000);
        let count = parts.len();
        for (index, rows) in parts.enumerate() {
            let table = write.table;
            let _ = write!(
                self.sql,
                "DELETE FROM {} WHERE {} = {parent}",
                table.name, table.parent
            );
            let _ = write!(self.sql, " AND ({}) IN (", write.columns.join(", "));
            for (index, row) in rows.iter().enumerate() {
                if index > 0 {
                    self.sql.push(',');
                }
                push_row(&mut self.sql, None, row);
            }
            self.sql.push(')');
            self.end(index + 1 == count).await?;
        }
        Ok(())
    }

    async fn add(&mut self, statement: &Statement<'_>) -> Result<()> {
        match statement {
            Statement::Sql(sql, params) => push_sql(&mut self.sql, sql.mysql(), params),
            Statement::Write(parent, write) => {
                return match write.kind {
                    Kind::Insert | Kind::InsertNew | Kind::Upsert => {
                        self.insert(Some(*parent), write).await
                    }
                    Kind::Update => self.update(*parent, write).await,
                    Kind::Delete => self.delete(*parent, write).await,
                };
            }
            Statement::InsertParent(write) => {
                self.insert(None, write).await?;
                self.out_last_is_not_a_result();
                self.sql.push_str("SELECT LAST_INSERT_ID()");
            }
            Statement::Begin => self.sql.push_str("START TRANSACTION"),
            Statement::BeginRead => {
                self.sql
                    .push_str("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
                self.end(false).await?;
                self.sql
                    .push_str("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY");
            }
            Statement::Commit => self.sql.push_str("COMMIT"),
            Statement::Clock => self
                .sql
                .push_str("SELECT CAST(ROUND(UNIX_TIMESTAMP(SYSDATE(3)) * 1000) AS SIGNED)"),
        }
        self.end(true).await
    }

    /// The caller expects only the number, not the empty result of the insert before it.
    fn out_last_is_not_a_result(&mut self) {
        if let Some(last) = self.results.last_mut() {
            *last = false;
        } else {
            // The insert was sent already.
            self.out.pop();
        }
    }
}

impl Connection {
    pub async fn raw(&mut self, sql: &str) -> Result<Vec<Row>> {
        let rows: Vec<mysql_async::Row> = self.0.query(sql).await?;
        Ok(rows.into_iter().map(Row::Mysql).collect())
    }

    pub async fn run(&mut self, statements: &[Statement<'_>]) -> Result<Vec<Vec<Row>>> {
        let mut batch = Batch {
            connection: &mut self.0,
            sql: String::new(),
            results: Vec::new(),
            out: Vec::with_capacity(statements.len()),
        };
        for statement in statements {
            batch.add(statement).await?;
        }
        batch.send().await?;
        Ok(batch.out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_cannot_leave_their_place() {
        let mut sql = String::new();
        let params = [
            Param::One(Value::Text("a'; DROP TABLE task; --")),
            Param::One(Value::Text("a/b:c-1.x_y")),
            Param::Ints(vec![1, 2]),
            Param::Texts(vec![]),
            Param::One(Value::Blob(b"\x00'")),
        ];
        push_sql(
            &mut sql,
            "a = $1 b = $2 c = ANY($3) d = ANY($4) AND e = $5 AND f IN {SELECT 1};",
            &params,
        );
        assert_eq!(
            sql,
            "a = CONVERT(x'61273b2044524f50205441424c45207461736b3b202d2d' USING utf8mb4) \
             b = 'a/b:c-1.x_y' c IN (1,2) d IN (NULL) AND e = x'0027' AND f IN (SELECT 1);"
        );
    }

    #[test]
    fn a_server_that_accepts_no_writes_is_not_available() {
        for (code, is_unavailable) in [(1290, true), (1836, true), (3100, true), (1064, false)] {
            let error = mysql_async::ServerError {
                code,
                message: String::new(),
                state: "HY000".into(),
            };
            let error = Error::from(mysql_async::Error::Server(error));
            assert_eq!(
                matches!(error, Error::Unavailable(_)),
                is_unavailable,
                "{code}"
            );
        }
    }
}
