//! SQLite in a Durable Object.

use stepwell_core::Bytes;
use stepwell_core::columns::{Mismatch, Row, Value};
use stepwell_sqlite::Connection;
use stepwell_sqlite::statement::Sql;
use worker::{SqlStorage, SqlStorageValue};

/// The database of an object.
pub struct Database(pub SqlStorage);

struct Found(Vec<SqlStorageValue>);

impl Row for Found {
    fn int(&self, column: usize) -> Result<Option<i64>, Mismatch> {
        match self.0.get(column) {
            Some(SqlStorageValue::Null) => Ok(None),
            Some(SqlStorageValue::Integer(value)) => Ok(Some(*value)),
            #[allow(
                clippy::cast_possible_truncation,
                reason = "all stored numbers are integers"
            )]
            Some(SqlStorageValue::Float(value)) => Ok(Some(*value as i64)),
            _ => Err(Mismatch),
        }
    }

    fn text(&self, column: usize) -> Result<Option<String>, Mismatch> {
        match self.0.get(column) {
            Some(SqlStorageValue::Null) => Ok(None),
            Some(SqlStorageValue::String(text)) => Ok(Some(text.clone())),
            _ => Err(Mismatch),
        }
    }

    fn blob(&self, column: usize) -> Result<Option<Bytes>, Mismatch> {
        match self.0.get(column) {
            Some(SqlStorageValue::Null) => Ok(None),
            Some(SqlStorageValue::Blob(bytes)) => Ok(Some(Bytes::from(bytes.as_slice()))),
            _ => Err(Mismatch),
        }
    }
}

fn values(params: &[Value<'_>]) -> Vec<SqlStorageValue> {
    params
        .iter()
        .map(|value| match value {
            Value::Null => SqlStorageValue::Null,
            Value::Int(value) => SqlStorageValue::Integer(*value),
            Value::Text(text) => SqlStorageValue::String((*text).to_owned()),
            Value::Blob(blob) => SqlStorageValue::Blob(blob.to_vec()),
        })
        .collect()
}

impl Connection for Database {
    type Error = worker::Error;

    fn execute(&self, sql: Sql, params: &[Value<'_>]) -> worker::Result<()> {
        self.0.exec(sql.as_str(), values(params)).map(drop)
    }

    fn query(
        &self,
        sql: Sql,
        params: &[Value<'_>],
        each: &mut dyn FnMut(&dyn Row),
    ) -> worker::Result<()> {
        for row in self.0.exec(sql.as_str(), values(params))?.raw() {
            each(&Found(row?));
        }
        Ok(())
    }
}
