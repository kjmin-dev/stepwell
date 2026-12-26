use super::tables::{attempt, task, task_body};
use super::text::{Dialect, highest_parameter};
use super::*;
use crate::model::{Checkpoint, LinkRow};
use crate::{columns, decimal, expand, join};

/// A row with these values.
struct Stored(Vec<Value<'static>>);

impl Row for Stored {
    fn int(&self, column: usize) -> Result<Option<i64>, Mismatch> {
        match self.0.get(column) {
            Some(Value::Int(value)) => Ok(Some(*value)),
            Some(Value::Null) => Ok(None),
            _ => Err(Mismatch),
        }
    }

    fn text(&self, column: usize) -> Result<Option<String>, Mismatch> {
        match self.0.get(column) {
            Some(Value::Text(value)) => Ok(Some((*value).to_owned())),
            Some(Value::Null) => Ok(None),
            _ => Err(Mismatch),
        }
    }

    fn blob(&self, column: usize) -> Result<Option<Bytes>, Mismatch> {
        match self.0.get(column) {
            Some(Value::Blob(value)) => Ok(Some(Bytes::from(*value))),
            Some(Value::Null) => Ok(None),
            _ => Err(Mismatch),
        }
    }
}

fn link() -> LinkRow {
    LinkRow {
        pool_id: Name::trusted("p"),
        seq: 1,
        acked_seq: 2,
        last_slot: 3,
        wake_at: None,
    }
}

#[test]
fn a_row_is_stored_and_read_in_the_same_order() {
    let row = link();
    let mut values = [Value::Null; 5];
    LinkRow::encode(&row, &mut values);
    let names = columns!(LinkRow).map(|column| column.name);
    assert_eq!(
        names,
        ["pool_id", "seq", "acked_seq", "last_slot", "wake_at"]
    );
    let expected = [
        Value::Text("p"),
        Value::Int(1),
        Value::Int(2),
        Value::Int(3),
        Value::Null,
    ];
    assert_eq!(values, expected);
    let mut stored = vec![Value::Int(9)];
    stored.extend(expected);
    assert_eq!(LinkRow::decode(&Stored(stored), 1), Ok(row));
}

#[test]
fn a_value_of_another_type_is_not_null() {
    let stored = |value| Stored(vec![value]);
    let read = |value| task::wake_at::decode(&stored(value), 0);
    assert_eq!(read(Value::Null), Ok(None));
    assert_eq!(read(Value::Int(5)), Ok(Some(5)));
    assert_eq!(read(Value::Text("5")), Err("task.wake_at"));
    let missing = task::wake_at::decode(&Stored(Vec::new()), 0);
    assert_eq!(missing, Err("task.wake_at"));
    // A code that no state has, NULL in a column that cannot be NULL, and a hash that is too short.
    let state = task::state::decode(&stored(Value::Int(99)), 0);
    assert_eq!(state, Err("task.state"));
    let state = task::state::decode(&stored(Value::Null), 0);
    assert_eq!(state, Err("task.state"));
    let hash = task::result_hash::decode(&stored(Value::Blob(b"short")), 0);
    assert_eq!(hash, Err("task.result_hash"));
}

#[test]
fn an_outer_join_can_find_nothing() {
    let nothing = Stored(vec![Value::Null; 6]);
    assert_eq!(Option::<LinkRow>::decode(&nothing, 1), Ok(None));
    assert_eq!(LinkRow::decode(&nothing, 1), Err("pool_link.pool_id"));
    let checkpoint = |values: [Value<'static>; 3]| {
        let stored = Stored(values.to_vec());
        Option::<Checkpoint>::decode(&stored, 0)
    };
    assert_eq!(checkpoint([Value::Null; 3]), Ok(None));
    let saved = Checkpoint {
        value: (*b"1").into(),
        generation: 2,
        number: 3,
    };
    let values = [Value::Blob(b"1"), Value::Int(2), Value::Int(3)];
    assert_eq!(checkpoint(values), Ok(Some(saved)));
    let broken = [Value::Blob(b"1"), Value::Null, Value::Int(3)];
    assert_eq!(checkpoint(broken), Err("task_body.checkpoint_generation"));
}

#[test]
fn a_finished_task_has_no_checkpoint() {
    let mut values = [Value::Int(9); 5];
    let result = (*b"1").into();
    Finished::<task_body::result>::encode((&7, &result, None), &mut values);
    let null = Value::Null;
    assert_eq!(values, [Value::Int(7), Value::Blob(b"1"), null, null, null]);
}

#[test]
fn templates_contain_the_columns() {
    type Progress = (attempt::task_no, attempt::attempt, attempt::state);
    type Counted = (task::state, LinkRow, Computed<u32>);
    const UPDATE: &str = "UPDATE attempt SET {set} WHERE task_no = ?1 AND attempt = ?2";
    assert_eq!(
        expand!(UPDATE, Dialect::Sqlite, Progress, ()),
        "UPDATE attempt SET state = ?3 WHERE task_no = ?1 AND attempt = ?2"
    );
    assert_eq!(
        expand!("({names}) VALUES ({values})", Dialect::Mysql, Progress, ()),
        "(task_no, attempt, state) VALUES ($1, $2, $3)"
    );
    // An expression follows after the columns.
    assert_eq!(
        expand!("SELECT {columns}, count(*)", Dialect::Sqlite, (), Counted),
        "SELECT t.state, pool_id, seq, acked_seq, last_slot, wake_at, count(*)"
    );
}

#[test]
fn each_database_gets_its_own_subquery() {
    const TEXT: &str = "a IN {SELECT b WHERE c IN {SELECT 1}} AND d = ANY($1)";
    let postgres = "a = ANY(ARRAY(SELECT b WHERE c = ANY(ARRAY(SELECT 1)))) AND d = ANY($1)";
    assert_eq!(expand!(TEXT, Dialect::Postgres, (), ()), postgres);
    let mysql = "a IN (SELECT b WHERE c IN (SELECT 1)) AND d = ANY($1)";
    assert_eq!(expand!(TEXT, Dialect::Mysql, (), ()), mysql);
}

#[test]
fn constant_texts_are_joined() {
    assert_eq!(
        join!("a", decimal!(1_048_576), "", decimal!(0)),
        "a10485760"
    );
    assert_eq!(highest_parameter("?2 ?10 ?1 $11 ?", b'?'), 10);
    assert_eq!(highest_parameter("$2 ?10 $1", b'$'), 2);
    assert_eq!(highest_parameter("SELECT 1", b'$'), 0);
}
