//! Statements that are sent together.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use stepwell_core::columns::{Read, Value};

use crate::driver::Row;
use crate::tables::{Kind, Table};

/// A parameter of a query.
#[derive(Clone, Debug)]
pub(crate) enum Param<'a> {
    One(Value<'a>),
    Ints(Vec<i64>),
    Texts(Vec<&'a str>),
}

impl<'a, T: Into<Value<'a>>> From<T> for Param<'a> {
    fn from(value: T) -> Self {
        Self::One(value.into())
    }
}

/// Rows of one table that are written in the same way.
#[derive(Debug)]
pub(crate) struct Write<'a> {
    pub table: &'static Table,
    pub kind: Kind,
    /// The columns of `rows`, without the number of the graph or pool.
    pub columns: Cow<'static, [&'static str]>,
    pub rows: Vec<Vec<Value<'a>>>,
}

/// One or more statements of a database.
#[derive(Debug)]
pub(crate) enum Statement<'a> {
    /// A statement in the common dialect:
    ///
    /// - Parameters are written as `$1`, and lists occur only as `= ANY($1)`.
    /// - `x IN {SELECT …}` runs the subquery first and finds the rows through an index on `x`.
    /// - Joins are left joins, which start with the first table. The planner of PostgreSQL would
    ///   sometimes start with all tasks of a graph if the statistics are old.
    Sql(Cow<'static, str>, Vec<Param<'a>>),
    /// Rows to write. They belong to the graph or pool with this number.
    Write(i64, Write<'a>),
    /// Starts a transaction that can write.
    Begin,
    /// Starts a transaction that only reads, and whose statements see the same state.
    BeginRead,
    Commit,
    /// Reads the clock of the database.
    Clock,
    /// Inserts one row and reads the number that the database has given it.
    InsertParent(Write<'a>),
}

impl<'a> Statement<'a> {
    pub fn sql(text: impl Into<Cow<'static, str>>, params: Vec<Param<'a>>) -> Self {
        Self::Sql(text.into(), params)
    }
}

/// A query, and what to do with its rows.
pub(crate) struct Query<'a, R> {
    pub sql: Cow<'static, str>,
    pub params: Vec<Param<'a>>,
    pub each: fn(&Row, &mut R) -> Read<()>,
}

impl<'a, R> Query<'a, R> {
    pub fn new(
        sql: impl Into<Cow<'static, str>>,
        params: Vec<Param<'a>>,
        each: fn(&Row, &mut R) -> Read<()>,
    ) -> Self {
        Self {
            sql: sql.into(),
            params,
            each,
        }
    }
}

/// Collects writes. Rows of the same table that are written in the same way share a statement
/// unless that would change the order of two writes to one row.
#[derive(Default)]
pub(crate) struct Writes<'a>(Vec<Pending<'a>>);

enum Pending<'a> {
    Rows {
        write: Write<'a>,
        /// Where the row with each key is.
        keys: HashMap<Vec<u8>, usize>,
        /// The first part of each key. Writes to rows that share it keep their order.
        parts: HashSet<Vec<u8>>,
    },
    /// Concerns many rows of a table, so later writes to the table must not move before it.
    Other(&'static Table, String, Vec<Param<'a>>),
}

/// The values of a key as bytes that are different for different keys.
fn key_of(values: &[Value<'_>]) -> Vec<u8> {
    let mut key = Vec::with_capacity(values.len() * 12);
    for value in values {
        match value {
            Value::Null => key.push(0),
            Value::Int(value) => {
                key.push(1);
                key.extend_from_slice(&value.to_le_bytes());
            }
            Value::Text(text) => {
                key.push(2);
                key.extend_from_slice(text.as_bytes());
            }
            Value::Blob(blob) => {
                key.push(3);
                key.extend_from_slice(blob);
            }
        }
        key.push(0xff);
    }
    key
}

impl<'a> Writes<'a> {
    pub fn insert(&mut self, table: &'static Table, row: Vec<Value<'a>>) {
        self.add(table, Kind::Insert, Cow::Borrowed(table.all), row);
    }

    pub fn upsert(&mut self, table: &'static Table, row: Vec<Value<'a>>) {
        self.add(table, Kind::Upsert, Cow::Borrowed(table.all), row);
    }

    /// Changes columns. `row` starts with the key.
    pub fn update(
        &mut self,
        table: &'static Table,
        columns: &'static [&'static str],
        row: Vec<Value<'a>>,
    ) {
        self.add(table, Kind::Update, Cow::Borrowed(columns), row);
    }

    /// Deletes rows whose key starts with these values.
    pub fn delete(&mut self, table: &'static Table, key: Vec<Value<'a>>) {
        let columns = Cow::Borrowed(&table.all[..key.len()]);
        self.add(table, Kind::Delete, columns, key);
    }

    /// Adds another statement for a table. `$1` is the number of the graph or pool.
    pub fn other(&mut self, table: &'static Table, sql: String, params: Vec<Param<'a>>) {
        self.0.push(Pending::Other(table, sql, params));
    }

    fn add(
        &mut self,
        table: &'static Table,
        kind: Kind,
        columns: Cow<'static, [&'static str]>,
        row: Vec<Value<'a>>,
    ) {
        let key = key_of(&row[..table.key.len().min(row.len())]);
        let part = key_of(&row[..table.order.min(row.len())]);
        for pending in self.0.iter_mut().rev() {
            match pending {
                Pending::Other(other, ..) if std::ptr::eq(*other, table) => break,
                Pending::Rows { write, keys, parts } if std::ptr::eq(write.table, table) => {
                    if write.kind == kind && write.columns == columns {
                        if let Some(at) = keys.get(&key) {
                            write.rows[*at] = row;
                        } else {
                            keys.insert(key, write.rows.len());
                            parts.insert(part);
                            write.rows.push(row);
                        }
                        return;
                    }
                    if parts.contains(&part) {
                        break;
                    }
                }
                _ => {}
            }
        }
        self.0.push(Pending::Rows {
            write: Write {
                table,
                kind,
                columns,
                rows: vec![row],
            },
            keys: HashMap::from([(key, 0)]),
            parts: HashSet::from([part]),
        });
    }

    pub fn into_statements(self, parent: i64) -> Vec<Statement<'a>> {
        self.0
            .into_iter()
            .map(|pending| match pending {
                Pending::Rows { write, .. } => Statement::Write(parent, write),
                Pending::Other(_, sql, mut params) => {
                    params.insert(0, parent.into());
                    Statement::Sql(sql.into(), params)
                }
            })
            .collect()
    }
}
