//! Compares every statement and every column with the schema of real databases. They tell where each
//! column of a result comes from, so a mistake is found without running the statement.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use stepwell_core::columns::{Column, Type, tables};
use stepwell_shared::statement::{self, ParamType, Spec};
use stepwell_shared::tables::{Kind, SHAPES};
use stepwell_shared::{Options, migrate};
use tokio_postgres::SimpleQueryMessage;
use tokio_postgres::types::Type as PgType;

mod common;
use common::{create, drop_database, execute, servers};

/// Columns that the core does not know: the numbers of graphs and pools, their next timers, and the
/// order of offers.
const EXTRA: [&str; 5] = [
    "graph_no",
    "pool_no",
    "graph.wake_at",
    "pool.wake_at",
    "dispatch_no",
];

/// Statements that MySQL does not prepare, or never receives.
const NOT_PREPARED: [&str; 3] = ["BEGIN", "BEGIN_READ", "TAKE"];

/// A column of a result: the table and the name, unless it is an expression, and the type.
type Found = (Option<(String, String)>, Option<Type>);

/// What is wrong with the result of a statement.
fn problems(expected: &[Column], found: &[Found]) -> Vec<String> {
    if expected.len() != found.len() {
        return vec![format!("{} columns", found.len())];
    }
    let mut problems = Vec::new();
    for (column, (origin, kind)) in expected.iter().zip(found) {
        let Column { table, name, .. } = column;
        let is_other =
            |(of, column): &(String, String)| (of.as_str(), column.as_str()) != (*table, *name);
        if !table.is_empty() && origin.as_ref().is_none_or(is_other) {
            problems.push(format!("{origin:?} instead of {table}.{name}"));
        } else if *kind != Some(column.kind) {
            problems.push(format!("{kind:?} instead of {column:?}"));
        }
    }
    problems
}

/// What a database says about its tables.
struct Schema {
    /// The type of each column, and whether it can be `NULL`.
    columns: BTreeMap<(String, String), (Type, bool)>,
    /// The columns of each unique key with their table.
    unique: Vec<(String, BTreeSet<String>)>,
}

async fn schema(url: &str) -> Schema {
    let of = if url.starts_with("mysql") {
        "DATABASE()"
    } else {
        "current_schema()"
    };
    let list = async |columns: &str, table: &str| {
        let sql = format!(
            "SELECT concat_ws(' ', {columns}) FROM information_schema.{table} \
             WHERE table_schema = {of} AND table_name NOT IN ('meta', 'migration')"
        );
        execute(url, &sql).await
    };
    let columns = "table_name, column_name, is_nullable, data_type";
    let columns = list(columns, "columns").await.into_iter().map(|line| {
        let parts: Vec<&str> = line.split(' ').collect();
        let [table, name, nullable, kind] = parts[..] else {
            panic!("{line}");
        };
        let kind = match kind {
            "smallint" | "int" | "integer" | "bigint" => Type::Int,
            "text" | "varchar" => Type::Text,
            "bytea" | "varbinary" | "blob" | "mediumblob" => Type::Blob,
            _ => panic!("{line}"),
        };
        ((table.into(), name.into()), (kind, nullable == "YES"))
    });
    let columns = columns.collect();
    let mut unique: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    let keys = "table_name, constraint_name, column_name";
    for line in list(keys, "key_column_usage").await {
        let parts: Vec<&str> = line.split(' ').collect();
        let key = (parts[0].into(), parts[1].into());
        unique.entry(key).or_default().insert(parts[2].into());
    }
    let unique = unique
        .into_iter()
        .map(|((table, _), columns)| (table, columns));
    Schema {
        columns,
        unique: unique.collect(),
    }
}

/// Compares the tables with those that the core knows.
fn compare(server: &str, mut schema: Schema) {
    // Only SQLite has a catalog.
    let is_shared = |table: &&tables::Table| !table.name.ends_with("_entry");
    for table in tables::ALL.iter().filter(is_shared) {
        for column in table.columns {
            let found = schema
                .columns
                .remove(&(table.name.into(), column.name.into()));
            let expected = Some((column.kind, column.nullable));
            assert_eq!(found, expected, "{server}: {column:?}");
        }
        let is_pool = table.name != "pool_link"
            && (table.name.starts_with("pool") || ["demand", "owner_turn"].contains(&table.name));
        let parent = if is_pool { "pool_no" } else { "graph_no" };
        let key = table.columns.iter().filter(|column| column.key);
        let key: BTreeSet<String> = key
            .map(|column| column.name)
            .chain([parent])
            .map(Into::into)
            .collect();
        let is_unique = schema.unique.contains(&(table.name.into(), key));
        assert!(is_unique, "{server}: the key of {}", table.name);
    }
    for (table, name) in schema.columns.into_keys() {
        let is_known =
            EXTRA.contains(&name.as_str()) || EXTRA.contains(&format!("{table}.{name}").as_str());
        assert!(is_known, "{server}: the core does not know {table}.{name}");
    }
}

/// A connection with the settings of the server that decide about plans.
struct Postgres {
    client: tokio_postgres::Client,
    /// The table and the name of each column by the numbers of both.
    origins: HashMap<(u32, i16), (String, String)>,
}

impl Postgres {
    async fn connect(url: &str) -> Self {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        let settings = "SET plan_cache_mode = force_generic_plan; SET enable_seqscan = off; \
                        SET enable_hashjoin = off; SET enable_mergejoin = off";
        client.batch_execute(settings).await.unwrap();
        let sql = "SELECT attrelid, attnum, attrelid::regclass::text, attname::text \
                   FROM pg_attribute WHERE attnum > 0 AND attrelid IN \
                   (SELECT oid FROM pg_class WHERE relnamespace = current_schema()::regnamespace)";
        let origins = client.query(sql, &[]).await.unwrap();
        let origins = origins
            .iter()
            .map(|row| ((row.get(0), row.get(1)), (row.get(2), row.get(3))));
        Self {
            origins: origins.collect(),
            client,
        }
    }

    async fn problems(&self, sql: &str, types: &[PgType], result: &[Column]) -> Vec<String> {
        let statement = match self.client.prepare_typed(sql, types).await {
            Ok(statement) => statement,
            Err(error) => return vec![error.as_db_error().unwrap().message().to_owned()],
        };
        let columns = statement.columns().iter().map(|column| {
            let origin = column.table_oid().zip(column.column_id());
            let kind = match *column.type_() {
                PgType::INT2 | PgType::INT4 | PgType::INT8 => Some(Type::Int),
                PgType::TEXT => Some(Type::Text),
                PgType::BYTEA => Some(Type::Blob),
                _ => None,
            };
            (origin.map(|origin| self.origins[&origin].clone()), kind)
        });
        problems(result, &columns.collect::<Vec<_>>())
    }

    /// The steps of the plan that read a table without an index. The settings forbid them if there
    /// is another way.
    async fn scans(&self, sql: &str, types: &[PgType]) -> Vec<String> {
        let command = sql.split(' ').next().unwrap_or_default();
        if !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE"].contains(&command) {
            return Vec::new();
        }
        let names = types
            .iter()
            .map(|kind| match kind.name().strip_prefix('_') {
                Some(element) => format!("{element}[]"),
                None => kind.name().to_owned(),
            });
        let (names, nulls) = (names.collect::<Vec<_>>(), vec!["NULL"; types.len()]);
        let list = |parts: String| match parts.as_str() {
            "" => String::new(),
            parts => format!("({parts})"),
        };
        let explain = format!(
            "PREPARE plan{} AS {sql}; EXPLAIN EXECUTE plan{}; DEALLOCATE plan",
            list(names.join(", ")),
            list(nulls.join(", "))
        );
        let answers = self.client.simple_query(&explain).await.unwrap();
        let steps = answers.iter().filter_map(|answer| match answer {
            SimpleQueryMessage::Row(row) => row.get(0).map(|step| step.trim().to_owned()),
            _ => None,
        });
        steps.filter(|step| step.contains("Seq Scan")).collect()
    }
}

fn types(spec: &Spec) -> Vec<PgType> {
    let types = spec.params.iter().map(|param| match param {
        ParamType::Int => PgType::INT8,
        ParamType::Text => PgType::TEXT,
        ParamType::Ints => PgType::INT8_ARRAY,
        ParamType::Texts => PgType::TEXT_ARRAY,
    });
    types.collect()
}

async fn check_postgres(server: &str, options: &Options) {
    let database = Postgres::connect(&options.url).await;
    for spec in statement::all() {
        let (sql, types) = (spec.postgres, types(spec));
        let problems = database.problems(sql, &types, spec.result).await;
        assert_eq!(problems, [""; 0], "{server}: {spec:?}");
        assert_eq!(
            database.scans(sql, &types).await,
            [""; 0],
            "{server}: {spec:?}"
        );
    }
    for shape in SHAPES {
        let sql = shape.postgres();
        let lists = shape.columns.iter().map(|column| match column.kind {
            Type::Int => PgType::INT8_ARRAY,
            Type::Text => PgType::TEXT_ARRAY,
            Type::Blob => PgType::BYTEA_ARRAY,
        });
        let parent = (shape.kind != Kind::InsertParent).then_some(PgType::INT8);
        let types: Vec<PgType> = parent.into_iter().chain(lists).collect();
        let statement = database.client.prepare_typed(&sql, &types).await;
        assert!(statement.is_ok(), "{server}: {sql}: {statement:?}");
        assert_eq!(
            database.scans(&sql, &types).await,
            [""; 0],
            "{server}: {sql}"
        );
    }
    // A mistake is found: a statement in place of one that returns something else, a column that
    // does not exist, and a condition without an index.
    let spec = |name: &str| statement::all().find(|spec| spec.name == name).unwrap();
    let (edges, counts) = (spec("ALL_EDGES"), spec("STATE_COUNTS"));
    let int = [PgType::INT8];
    let found = database.problems(counts.postgres, &int, edges.result).await;
    assert_eq!(found, ["2 columns"]);
    let swapped = "SELECT parent, child, satisfied_by FROM edge WHERE graph_no = $1";
    let found = database.problems(swapped, &int, edges.result).await;
    assert_eq!(found.len(), 2, "{found:?}");
    let wrong = edges.postgres.replace("e.child", "e.childs");
    let found = database.problems(&wrong, &int, edges.result).await;
    assert_eq!(found, ["column e.childs does not exist"]);
    let scan = "SELECT attempt FROM attempt WHERE slot_no = $1";
    assert_eq!(database.scans(scan, &int).await.len(), 1);
}

async fn check_mysql(server: &str, options: &Options) {
    let mut database = mysql_async::Conn::from_url(&options.url).await.unwrap();
    for spec in statement::all().filter(|spec| !NOT_PREPARED.contains(&spec.name)) {
        // The server sends values as text. Here, question marks take their places.
        let mut sql = String::new();
        for (index, part) in spec.mysql.split('$').enumerate() {
            if index == 0 {
                sql.push_str(part);
                continue;
            }
            let digits = part.bytes().take_while(u8::is_ascii_digit).count();
            let number: usize = part[..digits].parse().unwrap();
            if matches!(spec.params[number - 1], ParamType::Ints | ParamType::Texts) {
                sql.truncate(sql.strip_suffix("= ANY(").unwrap().len());
                sql.push_str("IN (");
            }
            sql.push('?');
            sql.push_str(&part[digits..]);
        }
        let statement = match database.prep(&sql).await {
            Ok(statement) => statement,
            Err(error) => panic!("{server}: {error}: {spec:?}"),
        };
        let columns = statement.columns();
        let columns = columns.iter().map(|column| {
            let origin = (
                column.org_table_str().into_owned(),
                column.org_name_str().into_owned(),
            );
            let kind = match column.column_type() {
                ColumnType::MYSQL_TYPE_SHORT
                | ColumnType::MYSQL_TYPE_LONG
                | ColumnType::MYSQL_TYPE_LONGLONG => Some(Type::Int),
                ColumnType::MYSQL_TYPE_VAR_STRING | ColumnType::MYSQL_TYPE_BLOB => {
                    // The character set of bytes.
                    let is_text = column.character_set() != 63;
                    Some(if is_text { Type::Text } else { Type::Blob })
                }
                _ => None,
            };
            (Some(origin).filter(|(table, _)| !table.is_empty()), kind)
        });
        let problems = problems(spec.result, &columns.collect::<Vec<_>>());
        assert_eq!(problems, [""; 0], "{server}: {spec:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_statement_fits_the_schema() {
    let mut running = tokio::task::JoinSet::new();
    for server in servers() {
        running.spawn(async move {
            let options = create(&server).await;
            migrate(&options).await.unwrap();
            compare(&server, schema(&options.url).await);
            if server.starts_with("mysql") {
                check_mysql(&server, &options).await;
            } else {
                check_postgres(&server, &options).await;
            }
            drop_database(&options).await;
        });
    }
    while let Some(result) = running.join_next().await {
        result.unwrap();
    }
}
