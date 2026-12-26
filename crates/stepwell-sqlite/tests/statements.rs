//! Compares every statement and every column with the schema. SQLite tells where each column of a
//! result comes from, so a mistake is found without running the statement.
#![cfg(feature = "rusqlite")]

use rusqlite::{Connection, StatementStatus, types::Value};
use stepwell_core::columns::{Column, Type, tables};
use stepwell_sqlite::schema::{self, Kind};
use stepwell_sqlite::statement::{self, Spec};

const KINDS: [Kind; 3] = [Kind::Graph, Kind::Pool, Kind::Catalog];

/// What a statement with parameters may read from its beginning to its end: tables with one row, or
/// with one row for each slot, and rows that the statement has chosen itself.
const SMALL: [&str; 8] = [
    "graph",
    "pool",
    "s",
    "json_each",
    "found",
    "k",
    "c",
    "(subquery",
];

fn open(kind: Kind) -> Connection {
    let db = Connection::open_in_memory().unwrap();
    schema::open(&db, kind).unwrap();
    db
}

/// What is wrong with a statement.
fn problems(db: &Connection, spec: &Spec) -> Vec<String> {
    let statement = match db.prepare(spec.sql.as_str()) {
        Ok(statement) => statement,
        Err(error) => return vec![error.to_string()],
    };
    let mut problems = Vec::new();
    if statement.parameter_count() != spec.params.len() {
        problems.push(format!("{} parameters", statement.parameter_count()));
    }
    let found: Vec<_> = statement.columns_with_metadata().collect();
    if found.len() != spec.result.len() {
        problems.push(format!("{} columns", found.len()));
    }
    for (expected, found) in spec.result.iter().zip(found) {
        let table = found.table_name().unwrap_or_default();
        let name = found.origin_name().unwrap_or_default();
        // An expression has no origin, and the database does not know its type.
        if (table, name) != (expected.table, expected.name) && !expected.table.is_empty() {
            let (of, column) = (expected.table, expected.name);
            problems.push(format!("{table}.{name} instead of {of}.{column}"));
        }
    }
    problems
}

/// All columns of a table: the name, the type, whether it can be `NULL`, and whether it belongs to
/// the key.
fn columns(db: &Connection, table: &str) -> Vec<(String, Type, bool, bool)> {
    let sql = "SELECT name, type, \"notnull\", pk > 0 FROM pragma_table_info(?1)";
    let mut statement = db.prepare(sql).unwrap();
    let rows = statement.query_map([table], |row| {
        let kind = match row.get::<_, String>(1)?.as_str() {
            "INTEGER" => Type::Int,
            "TEXT" => Type::Text,
            "BLOB" => Type::Blob,
            other => panic!("{other}"),
        };
        let (is_required, is_key): (bool, bool) = (row.get(2)?, row.get(3)?);
        Ok((row.get(0)?, kind, !is_required && !is_key, is_key))
    });
    rows.unwrap().map(Result::unwrap).collect()
}

#[test]
fn the_core_knows_every_column() {
    let mut count = 0;
    for kind in KINDS {
        let db = open(kind);
        let sql = "SELECT name FROM sqlite_schema WHERE type = 'table' AND name <> 'meta'";
        let mut statement = db.prepare(sql).unwrap();
        let names = statement.query_map([], |row| row.get::<_, String>(0));
        for name in names.unwrap().map(Result::unwrap) {
            let table = tables::ALL.iter().find(|table| table.name == name);
            let expected = table.unwrap().columns.iter().map(|column| {
                let Column { kind, nullable, .. } = *column;
                (column.name.to_owned(), kind, nullable, column.key)
            });
            let mut found = columns(&db, &name);
            // Only one row can exist.
            found.retain(|(name, ..)| name != "id");
            assert_eq!(found, expected.collect::<Vec<_>>(), "{name}");
            count += 1;
        }
    }
    // Only shared databases have `dispatch`.
    assert_eq!(count, tables::ALL.len() - 1);
}

#[test]
fn every_statement_fits_the_schema() {
    for kind in KINDS {
        let db = open(kind);
        for spec in statement::all(kind) {
            assert_eq!(problems(&db, spec), [""; 0], "{spec:?}");
        }
    }
}

#[test]
fn a_mistake_in_a_statement_is_found() {
    let db = open(Kind::Graph);
    let spec = |name: &str| {
        let found = statement::all(Kind::Graph).find(|spec| spec.name == name);
        *found.unwrap()
    };
    // Each statement runs in place of another one that returns or takes something else.
    let with = |name, other| Spec {
        sql: spec(other).sql,
        ..spec(name)
    };
    let found = problems(&db, &with("EDGES", "TASK_NO"));
    assert_eq!(
        found,
        [
            "1 parameters",
            "1 columns",
            "task.task_no instead of edge.child"
        ]
    );
    let found = problems(&db, &with("LIVE_SLOT_COUNT", "STATE_COUNTS"));
    assert_eq!(found, ["2 columns"]);
    let pool = statement::all(Kind::Pool).find(|spec| spec.name == "DEMAND");
    assert_eq!(problems(&db, pool.unwrap()), ["no such table: demand"]);
}

/// The steps of the plan of a statement.
fn plan(db: &Connection, spec: &Spec) -> Vec<String> {
    let sql = format!("EXPLAIN QUERY PLAN {}", spec.sql.as_str());
    let mut statement = db.prepare(&sql).unwrap();
    // Without values, the parameters are NULL. The plan does not depend on them.
    let steps = statement
        .raw_query()
        .mapped(|row| row.get(3))
        .map(Result::unwrap);
    steps.collect()
}

#[test]
fn statements_with_parameters_search_an_index() {
    let mut all = Vec::new();
    for kind in KINDS {
        let db = open(kind);
        for spec in statement::all(kind) {
            let steps = plan(&db, spec);
            for step in &steps {
                let Some(scan) = step
                    .strip_prefix("SCAN ")
                    .filter(|_| !spec.params.is_empty())
                else {
                    continue;
                };
                let is_small = SMALL.iter().any(|table| scan.starts_with(table));
                // This reads the first events in their order.
                let is_ordered = spec.name == "EVENTS" && scan == "event";
                assert!(is_small || is_ordered, "{step}: {spec:?}");
            }
            all.extend(steps);
        }
    }
    for index in ["task_ready", "task_wake", "edge_parent", "entry_check"] {
        let is_used = all.iter().any(|step| step.contains(index));
        assert!(is_used, "{index} is not used");
    }
}

/// SQLite can compile a statement again when a parameter gets a value, for example to know the
/// number of a `LIMIT`. That takes longer than running most of them. A `+` before the parameter
/// prevents it.
#[test]
fn statements_are_compiled_only_once() {
    let mut found = Vec::new();
    for kind in KINDS {
        let db = open(kind);
        db.set_prepared_statement_cache_capacity(1);
        for spec in statement::all(kind) {
            let mut count = 0;
            for number in [2, 1, 0, 3, 3] {
                let mut statement = db.prepare_cached(spec.sql.as_str()).unwrap();
                for (index, param) in (1..).zip(spec.params) {
                    let value = match param.kind {
                        Type::Int => Value::Integer(number),
                        Type::Text => Value::Text("[]".into()),
                        Type::Blob => Value::Blob(vec![1]),
                    };
                    statement.raw_bind_parameter(index, value).unwrap();
                }
                let mut rows = statement.raw_query();
                // An error, for example because a row exists already, does not matter here.
                while let Ok(Some(_)) = rows.next() {}
                drop(rows);
                count += statement.reset_status(StatementStatus::RePrepare);
            }
            if count > 0 {
                found.push(spec.name);
            }
        }
    }
    assert_eq!(found, [""; 0]);
}
