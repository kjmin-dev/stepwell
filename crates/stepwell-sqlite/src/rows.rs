//! Running queries and converting their rows.

pub(crate) use stepwell_core::columns::*;
use stepwell_core::constants::PAGE_BYTES;

use crate::{Connection, Error};

/// Runs a query and converts its rows.
pub(crate) fn read<C: Connection, T>(
    db: &C,
    sql: &str,
    params: &[Value<'_>],
    convert: impl Fn(&dyn Row) -> Read<T>,
) -> Result<Vec<T>, Error<C::Error>> {
    let mut out = Vec::new();
    let mut invalid = None;
    db.query(sql, params, &mut |row| match convert(row) {
        Ok(value) => out.push(value),
        Err(column) => invalid = Some(column),
    })?;
    match invalid {
        None => Ok(out),
        Some(column) => Err(Error::Corrupt(column)),
    }
}

/// Builds a query for rows with large values that reads only the values that fit into a limit.
/// SQLite knows the length of a value without reading it.
///
/// - `keys` selects `no`, which identifies a row, and `place`, the order of the rows.
/// - `size` is the number of bytes of a row in `table b`, whose key is the column `key`.
/// - `rows` selects from `chosen c`: the first rows, up to and including the one that exceeds
///   `limit`.
pub(crate) fn until(
    keys: &str,
    (table, key, size): (&str, &str, &str),
    limit: impl std::fmt::Display,
    rows: &str,
) -> String {
    format!(
        "WITH chosen AS (SELECT no, place, sum(size) OVER (ORDER BY place \
         ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS used FROM (SELECT k.no, k.place, \
         (SELECT {size} FROM {table} b WHERE b.{key} = k.no) AS size FROM ({keys}) k)) \
         {rows} WHERE coalesce(c.used, 0) <= {limit} ORDER BY c.place"
    )
}

/// The query for the events that `keys` selects by their `seq`, up to the first one that does not
/// fit into a batch.
pub(crate) fn events_until(keys: &str) -> String {
    until(
        keys,
        ("event", "seq", &event_size()),
        PAGE_BYTES,
        &format!("SELECT {EVENT} FROM chosen c CROSS JOIN event ON seq = c.no"),
    )
}

/// Runs a query for a single integer.
pub(crate) fn read_int<C: Connection>(
    db: &C,
    sql: &str,
    params: &[Value<'_>],
) -> Result<Option<i64>, Error<C::Error>> {
    Ok(read(db, sql, params, |row| Ok(row.int(0)))?
        .into_iter()
        .next()
        .flatten())
}
