//! What the queries need from a database driver.

use std::fmt;

pub use stepwell_core::columns::{Row, Value};

/// A database with an open transaction.
pub trait Connection {
    /// Error of the driver.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Runs a statement without a result.
    ///
    /// # Errors
    ///
    /// Fails if the statement fails.
    fn execute(&self, sql: &str, params: &[Value<'_>]) -> Result<(), Self::Error>;

    /// Runs a query and calls the function for each row.
    ///
    /// # Errors
    ///
    /// Fails if the statement fails.
    fn query(
        &self,
        sql: &str,
        params: &[Value<'_>],
        each: &mut dyn FnMut(&dyn Row),
    ) -> Result<(), Self::Error>;
}

/// Reading or writing has failed.
#[derive(Debug)]
pub enum Error<E> {
    /// The driver reported an error.
    Driver(E),
    /// A stored value has an unexpected type or code.
    Corrupt(&'static str),
    /// The database was written by a newer engine that this one is not compatible with.
    Outdated {
        /// Oldest schema version that an engine has to know.
        compatible_from: i64,
    },
}

impl<E> From<E> for Error<E> {
    fn from(error: E) -> Self {
        Self::Driver(error)
    }
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Driver(error) => error.fmt(f),
            Self::Corrupt(column) => write!(f, "the stored value of {column} is invalid"),
            Self::Outdated { compatible_from } => {
                write!(
                    f,
                    "the database needs an engine that knows schema version {compatible_from}"
                )
            }
        }
    }
}

impl<E: std::error::Error> std::error::Error for Error<E> {}

#[cfg(feature = "rusqlite")]
mod driver {
    use rusqlite::types::{Assign, ToSql, ValueRef};
    use stepwell_core::Bytes;

    use super::{Connection, Row, Value};

    struct Param<'a>(&'a Value<'a>);

    impl ToSql for Param<'_> {
        fn to_sql(&self, target: Assign<'_>) -> rusqlite::Result<()> {
            match self.0 {
                Value::Null => ValueRef::Null.to_sql(target),
                Value::Int(value) => ValueRef::Integer(*value).to_sql(target),
                Value::Text(value) => ValueRef::Text(value.as_bytes()).to_sql(target),
                Value::Blob(value) => ValueRef::Blob(value).to_sql(target),
            }
        }
    }

    struct Found<'a>(&'a rusqlite::Row<'a>);

    impl Row for Found<'_> {
        fn int(&self, column: usize) -> Option<i64> {
            self.0.get_ref(column).ok()?.as_i64().ok()
        }

        fn text(&self, column: usize) -> Option<String> {
            self.0
                .get_ref(column)
                .ok()?
                .as_str()
                .ok()
                .map(ToOwned::to_owned)
        }

        fn blob(&self, column: usize) -> Option<Bytes> {
            self.0.get_ref(column).ok()?.as_blob().ok().map(Bytes::from)
        }
    }

    impl Connection for rusqlite::Connection {
        type Error = rusqlite::Error;

        fn execute(&self, sql: &str, params: &[Value<'_>]) -> rusqlite::Result<()> {
            self.prepare_cached(sql)?
                .execute(rusqlite::params_from_iter(params.iter().map(Param)))?;
            Ok(())
        }

        fn query(
            &self,
            sql: &str,
            params: &[Value<'_>],
            each: &mut dyn FnMut(&dyn Row),
        ) -> rusqlite::Result<()> {
            let mut statement = self.prepare_cached(sql)?;
            let mut rows = statement.query(rusqlite::params_from_iter(params.iter().map(Param)))?;
            while let Some(row) = rows.next()? {
                each(&Found(row));
            }
            Ok(())
        }
    }
}
