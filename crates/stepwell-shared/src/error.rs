//! Errors of a shared database.

use std::fmt;

/// Reading or writing has failed.
#[derive(Debug)]
pub enum Error {
    /// No connection was free or could be opened in time, or it broke.
    Unavailable(String),
    /// Another transaction was in the way. The caller repeats its own.
    Conflict(String),
    /// A stored value has an unexpected type or code.
    Corrupt(&'static str),
    /// The schema or the settings of the database do not fit.
    Unsuitable(String),
    /// A statement has failed for another reason.
    Failed(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(message) => write!(f, "the database is not available: {message}"),
            Self::Conflict(message) => write!(f, "another transaction was in the way: {message}"),
            Self::Corrupt(column) => write!(f, "the column {column} contains an invalid value"),
            Self::Unsuitable(message) => f.write_str(message),
            Self::Failed(message) => write!(f, "a statement has failed: {message}"),
        }
    }
}

impl std::error::Error for Error {}

pub(crate) type Result<T> = std::result::Result<T, Error>;
