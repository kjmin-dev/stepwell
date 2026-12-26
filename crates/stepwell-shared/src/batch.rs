//! Statements that are sent together.

use std::collections::{HashMap, HashSet};

use stepwell_core::columns::{Computed, Encode, Read, Value};

use crate::driver::Row;
use crate::statement::{Spec, statements};
use crate::tables::{Shape, Stored, Table};

/// A parameter of a statement.
#[derive(Clone, Debug)]
pub(crate) enum Param<'a> {
    One(Value<'a>),
    Ints(Vec<i64>),
    Texts(Vec<&'a str>),
}

/// Rows of one table that are written in the same way.
#[derive(Debug)]
pub(crate) struct Write<'a> {
    pub shape: &'static Shape,
    pub rows: Vec<Vec<Value<'a>>>,
}

statements! { ALL;
    /// Starts a transaction that can write.
    BEGIN: () => () = "BEGIN", mysql "START TRANSACTION";
    /// Starts a transaction that only reads. MySQL needs one more statement before it.
    BEGIN_READ: () => () =
        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
        mysql "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY";
    COMMIT: () => () = "COMMIT";
    /// Reads the clock of the database.
    CLOCK: () => Computed<i64> =
        "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint",
        mysql "SELECT CAST(ROUND(UNIX_TIMESTAMP(SYSDATE(3)) * 1000) AS SIGNED)";
}

/// Builds a query for rows with large values that reads only the values that fit into a limit.
/// `$name` gets the texts for both databases.
///
/// - `$keys` selects `no`, which identifies a row of the graph `$1`, and `place`, the order of the
///   rows. It selects at most 501 rows, because MySQL ends a recursion after 1,000 steps.
/// - `$size` is the number of bytes of a row in `$table b`, whose key is the column `$key`.
/// - `$joins` belongs to a query from `chosen c`: the first rows, up to and including the one that
///   exceeds `$limit`.
///
/// PostgreSQL knows the length of a value without reading it. MySQL reads the value, so it adds one
/// row after another and stops at the limit.
macro_rules! until {
    ($name:ident = $keys:expr, ($table:literal, $key:literal, $size:expr), $limit:expr, $joins:expr) => {
        const $name: $crate::batch::Until = {
            const SIZE: &str = stepwell_core::join!(
                "(SELECT ", $size, " FROM ", $table, " b WHERE b.graph_no = $1 AND b.", $key,
                " = k.no)"
            );
            $crate::batch::Until {
                postgres: stepwell_core::join!(
                    "WITH chosen AS (SELECT no, place, sum(size) OVER (ORDER BY place \
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS used \
                     FROM (SELECT k.no, k.place, ", SIZE, " AS size FROM (", $keys, ") k) s) \
                     SELECT {columns} FROM chosen c ", $joins,
                    " WHERE coalesce(c.used, 0) <= ", $limit, " ORDER BY c.place"
                ),
                mysql: stepwell_core::join!(
                    "WITH RECURSIVE numbered AS (SELECT no, row_number() OVER (ORDER BY place) \
                     AS n FROM (", $keys, ") k), \
                     added AS (SELECT CAST(1 AS SIGNED) AS n, CAST(0 AS SIGNED) AS used UNION ALL \
                     SELECT a.n + 1, a.used + coalesce(", SIZE, ", 0) FROM added a \
                     JOIN numbered k ON k.n = a.n WHERE a.used <= ", $limit, "), \
                     chosen AS (SELECT k.no, k.n FROM added a JOIN numbered k ON k.n = a.n \
                     WHERE a.used <= ", $limit, ") \
                     SELECT {columns} FROM chosen c ", $joins, " ORDER BY c.n"
                ),
            }
        };
    };
}

/// The query for the events of the graph `$1` that `$keys` selects by their `seq`, up to the first
/// one that does not fit into a batch.
macro_rules! events_until {
    ($name:ident = $keys:expr) => {
        $crate::batch::until!(
            $name = $keys,
            ("event", "seq", stepwell_core::columns::EVENT_SIZE),
            stepwell_core::decimal!(stepwell_core::constants::PAGE_BYTES),
            "LEFT JOIN event ON graph_no = $1 AND seq = c.no"
        );
    };
}
pub(crate) use {events_until, until};

/// The two texts of a query that ends at a number of bytes.
pub(crate) struct Until {
    pub postgres: &'static str,
    pub mysql: &'static str,
}

/// One or more statements of a database.
#[derive(Debug)]
pub(crate) enum Statement<'a> {
    Sql(&'static Spec, Vec<Param<'a>>),
    /// Rows to write. They belong to the graph or pool with this number.
    Write(i64, Write<'a>),
    /// Inserts one row and reads the number that the database has given it.
    InsertParent(Write<'a>),
    /// Starts a transaction that only reads, and whose statements see the same state.
    BeginRead,
}

/// Converts a row and adds it to others.
pub(crate) type Each<R> = Box<dyn Fn(&Row, &mut R) -> Read<()> + Send + Sync>;

/// A statement, and what to do with its rows.
pub(crate) struct Query<'a, R> {
    pub statement: Statement<'a>,
    pub each: Each<R>,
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
    Other(&'static Table, Other<'a>),
}

/// Makes a statement for the graph or pool with this number.
type Other<'a> = Box<dyn FnOnce(i64) -> Statement<'a> + Send + 'a>;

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
    /// Writes a row.
    pub fn add<C: Encode>(&mut self, stored: &'static Stored<C>, from: C::Ref<'a>) {
        self.push(stored.write(from));
    }

    /// Adds another statement for a table.
    pub fn other(
        &mut self,
        table: &'static Table,
        statement: impl FnOnce(i64) -> Statement<'a> + Send + 'a,
    ) {
        self.0.push(Pending::Other(table, Box::new(statement)));
    }

    /// Adds a write with one row.
    fn push(&mut self, mut write: Write<'a>) {
        let (shape, row) = (write.shape, &write.rows[0]);
        let columns = shape.columns.iter().zip(row);
        let key: Vec<Value<'_>> = columns
            .filter(|(column, _)| column.key)
            .map(|(_, value)| *value)
            .collect();
        let part = key_of(&key[..shape.table.order.min(key.len())]);
        let key = key_of(&key);
        for pending in self.0.iter_mut().rev() {
            match pending {
                Pending::Other(other, _) if std::ptr::eq(*other, shape.table) => break,
                Pending::Rows {
                    write: earlier,
                    keys,
                    parts,
                } if std::ptr::eq(earlier.shape.table, shape.table) => {
                    if std::ptr::eq(earlier.shape, shape) {
                        if let Some(at) = keys.get(&key) {
                            earlier.rows[*at] = write.rows.remove(0);
                        } else {
                            keys.insert(key, earlier.rows.len());
                            parts.insert(part);
                            earlier.rows.append(&mut write.rows);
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
            write,
            keys: HashMap::from([(key, 0)]),
            parts: HashSet::from([part]),
        });
    }

    pub fn into_statements(self, parent: i64) -> Vec<Statement<'a>> {
        self.0
            .into_iter()
            .map(|pending| match pending {
                Pending::Rows { write, .. } => Statement::Write(parent, write),
                Pending::Other(_, statement) => statement(parent),
            })
            .collect()
    }
}
