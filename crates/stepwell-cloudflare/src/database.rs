//! SQLite in a Durable Object.

use stepwell_core::Bytes;
use stepwell_core::columns::{Row, Value};
use stepwell_sqlite::Connection;
use worker::{SqlStorage, SqlStorageValue};

/// The database of an object.
pub struct Database(pub SqlStorage);

struct Found(Vec<SqlStorageValue>);

impl Row for Found {
    fn int(&self, column: usize) -> Option<i64> {
        match self.0.get(column)? {
            SqlStorageValue::Integer(value) => Some(*value),
            #[allow(
                clippy::cast_possible_truncation,
                reason = "all stored numbers are integers"
            )]
            SqlStorageValue::Float(value) => Some(*value as i64),
            _ => None,
        }
    }

    fn text(&self, column: usize) -> Option<String> {
        match self.0.get(column)? {
            SqlStorageValue::String(text) => Some(text.clone()),
            _ => None,
        }
    }

    fn blob(&self, column: usize) -> Option<Bytes> {
        match self.0.get(column)? {
            SqlStorageValue::Blob(bytes) => Some(Bytes::from(bytes.as_slice())),
            _ => None,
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

    fn execute(&self, sql: &str, params: &[Value<'_>]) -> worker::Result<()> {
        self.0.exec(sql, values(params)).map(drop)
    }

    fn query(
        &self,
        sql: &str,
        params: &[Value<'_>],
        each: &mut dyn FnMut(&dyn Row),
    ) -> worker::Result<()> {
        for row in self.0.exec(sql, values(params))?.raw() {
            each(&Found(row?));
        }
        Ok(())
    }
}
