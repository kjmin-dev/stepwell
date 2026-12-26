//! Running queries and converting their rows.

pub(crate) use stepwell_core::columns::*;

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
