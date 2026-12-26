//! Creating and checking the schema.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use stepwell_core::columns::Row as _;

use crate::Error;
use crate::driver::{Connection, Connections, Options, Row};
use crate::error::Result;

/// The version that this engine writes.
const VERSION: i64 = 2;
/// The steps of each version for PostgreSQL. A published version never changes.
const POSTGRES: &[&str] = &[
    include_str!("schema/postgres_v1.sql"),
    include_str!("schema/postgres_v2.sql"),
];
/// The steps of each version for MySQL. A published version never changes.
const MYSQL: &[&str] = &[
    include_str!("schema/mysql_v1.sql"),
    include_str!("schema/mysql_v2.sql"),
];
/// Key of the lock that keeps two migrations apart.
const LOCK: i64 = 74_007_401;
/// How long a change of a table tries to get its lock.
const LOCK_WAIT: Duration = Duration::from_mins(10);
/// Time in which the running servers catch up before it tries again.
const LOCK_PAUSE: Duration = Duration::from_secs(5);

fn steps(schema: &str) -> impl Iterator<Item = String> {
    let lines = schema.lines().filter(|line| !line.starts_with("--"));
    let schema = lines.collect::<Vec<_>>().join("\n");
    let steps: Vec<String> = schema
        .split(";\n")
        .map(|step| step.trim().trim_end_matches(';').to_owned())
        .filter(|step| !step.is_empty())
        .collect();
    steps.into_iter()
}

/// An integer of the first row, or nothing if it is missing.
fn int(rows: &[Row], column: usize) -> Option<i64> {
    rows.first()?.int(column).ok().flatten()
}

fn first_int(rows: &[Row]) -> Option<i64> {
    int(rows, 0)
}

fn first_text(rows: &[Row]) -> String {
    let text = rows.first().and_then(|row| row.text(0).ok().flatten());
    text.unwrap_or_default()
}

/// Creates or upgrades the schema while other servers may be running. Returns the number of steps
/// that were necessary.
///
/// # Errors
///
/// Fails if the database does not fit or a step fails. Running it again continues.
pub async fn migrate(options: &Options) -> Result<u32> {
    let connections = Connections::new(&Options {
        connections: 1,
        ..options.clone()
    })?;
    let mut lease = connections.get().await?;
    let connection = &mut *lease;
    check_settings(connection).await?;
    let is_postgres = connection.is_postgres();
    let lock = if is_postgres {
        connection.raw("SET lock_timeout = 0; ").await.ok();
        connection.raw("SET statement_timeout = 0").await?;
        format!("SELECT 1 FROM (SELECT pg_advisory_lock({LOCK})) l")
    } else {
        "SELECT GET_LOCK('stepwell_migrate', 600)".into()
    };
    if first_int(&connection.raw_slow(&lock).await?) != Some(1) {
        return Err(Error::Unavailable("another migration is running".into()));
    }
    let versions = if is_postgres { POSTGRES } else { MYSQL };
    let mut count = 0;
    for (version, schema) in (1i64..).zip(versions) {
        let done = if exists(connection, "migration").await? {
            let sql = format!("SELECT step FROM migration WHERE version = {version}");
            connection
                .raw(&sql)
                .await?
                .iter()
                .filter_map(|row| row.int(0).ok().flatten())
                .collect()
        } else {
            Vec::new()
        };
        for (step, sql) in (1i64..).zip(steps(schema)) {
            if done.contains(&step) {
                continue;
            }
            let elapsed = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let record = format!(
                "INSERT INTO migration (version, step, finished_at) VALUES ({version}, {step}, {})",
                elapsed.as_millis()
            );
            if version == 1 && step <= 2 {
                // The first two steps create the table that records steps. Afterwards, both are
                // recorded in one statement, so that an interruption cannot separate them.
                if !exists(connection, if step == 1 { "meta" } else { "migration" }).await? {
                    connection.raw_slow(&sql).await?;
                }
                if step == 2 {
                    let time = elapsed.as_millis();
                    let both = format!("{record}, (1, 1, {time})");
                    connection.raw(&both).await?;
                }
                count += 1;
                continue;
            }
            change_schema(connection, &sql, &record).await?;
            count += 1;
        }
        let known = first_int(&connection.raw("SELECT schema_version FROM meta").await?);
        match known {
            None => {
                let sql = "INSERT INTO meta (id, schema_version, compatible_from) VALUES (1, 1, 1)";
                connection.raw(sql).await?;
            }
            Some(known) if known < version => {
                connection
                    .raw(&format!("UPDATE meta SET schema_version = {version}"))
                    .await?;
            }
            Some(_) => {}
        }
    }
    // Closing the connection releases the lock.
    Ok(count)
}

async fn exists(connection: &mut Connection, table: &str) -> Result<bool> {
    let schema = if connection.is_postgres() {
        "current_schema()"
    } else {
        "DATABASE()"
    };
    let sql = format!(
        "SELECT count(*) FROM information_schema.tables \
         WHERE table_schema = {schema} AND table_name = '{table}'"
    );
    Ok(first_int(&connection.raw(&sql).await?).unwrap_or(0) > 0)
}

/// Runs a step and records it.
///
/// A change of a table waits until no transaction uses the table, and all later statements wait
/// behind it, also those of running servers. A backup can take hours. The step therefore gives up
/// after a short time, lets the others go on, and tries again.
async fn change_schema(connection: &mut Connection, sql: &str, record: &str) -> Result<()> {
    let is_postgres = connection.is_postgres();
    let changes_table = sql.starts_with("ALTER TABLE");
    let wait = match (is_postgres, changes_table) {
        (true, true) => "SET LOCAL lock_timeout = '2s'",
        (true, false) => "SET LOCAL lock_timeout = 0",
        (false, true) => "SET SESSION lock_wait_timeout = 2",
        (false, false) => "SET SESSION lock_wait_timeout = DEFAULT",
    };
    let started = Instant::now();
    loop {
        let result = if is_postgres {
            async {
                connection.raw("BEGIN").await?;
                connection.raw(wait).await?;
                connection.raw_slow(sql).await?;
                connection.raw(record).await?;
                connection.raw("COMMIT").await.map(drop)
            }
            .await
        } else {
            async {
                connection.raw(wait).await?;
                // MySQL commits after every change of the schema. The statements do nothing if
                // their change exists already, except for new columns, which it adds all at once.
                let is_done = match new_column(sql) {
                    Some((table, column)) => has_column(connection, table, column).await?,
                    None => false,
                };
                if !is_done {
                    connection.raw_slow(sql).await?;
                }
                connection.raw(record).await.map(drop)
            }
            .await
        };
        match result {
            Err(Error::Conflict(_)) if changes_table && started.elapsed() < LOCK_WAIT => {
                if is_postgres {
                    connection.raw("ROLLBACK").await?;
                }
                tokio::time::sleep(LOCK_PAUSE).await;
            }
            Err(Error::Conflict(message)) if changes_table => {
                return Err(Error::Unavailable(format!(
                    "a long transaction, for example a backup, uses a table that has to change; \
                     run the migration again when it has ended: {message}"
                )));
            }
            result => return result,
        }
    }
}

/// The table and the first column that a step adds.
fn new_column(sql: &str) -> Option<(&str, &str)> {
    let mut words = sql.split_whitespace();
    let start: [&str; 6] = std::array::from_fn(|_| words.next().unwrap_or_default());
    let ["ALTER", "TABLE", table, "ADD", "COLUMN", column] = start else {
        return None;
    };
    Some((table, column))
}

async fn has_column(connection: &mut Connection, table: &str, column: &str) -> Result<bool> {
    let sql = format!(
        "SELECT count(*) FROM information_schema.columns WHERE table_schema = DATABASE() \
         AND table_name = '{table}' AND column_name = '{column}'"
    );
    Ok(first_int(&connection.raw(&sql).await?).unwrap_or(0) > 0)
}

/// Checks the version, the settings and the schema.
pub(crate) async fn check(connection: &mut Connection) -> Result<()> {
    check_settings(connection).await?;
    let missing = || {
        Error::Unsuitable(
            "the database has no schema for this engine; run `stepwell-server migrate` first"
                .into(),
        )
    };
    if !exists(connection, "meta").await? {
        return Err(missing());
    }
    let rows = connection
        .raw("SELECT schema_version, compatible_from FROM meta")
        .await?;
    let version = int(&rows, 0).ok_or_else(missing)?;
    let compatible_from = int(&rows, 1).unwrap_or(0);
    if version < VERSION {
        return Err(missing());
    }
    if compatible_from > VERSION {
        return Err(Error::Unsuitable(format!(
            "the database was upgraded by a newer engine; this one knows schema version {VERSION}, \
             but at least {compatible_from} is necessary"
        )));
    }
    Ok(())
}

async fn check_settings(connection: &mut Connection) -> Result<()> {
    let unsuitable = |message: String| Err(Error::Unsuitable(message));
    if connection.is_postgres() {
        let version = first_text(&connection.raw("SHOW server_version_num").await?);
        if version.parse::<u32>().unwrap_or(0) < 180_000 {
            return unsuitable(format!(
                "PostgreSQL 18 or newer is necessary, not {version}"
            ));
        }
        let rows = connection.raw("SELECT pg_is_in_recovery()::int").await?;
        if first_int(&rows) != Some(0) {
            return unsuitable("the address belongs to a replica, not to the primary".into());
        }
        for setting in ["fsync", "full_page_writes"] {
            if first_text(&connection.raw(&format!("SHOW {setting}")).await?) != "on" {
                return unsuitable(format!("the setting {setting} of PostgreSQL has to be on"));
            }
        }
        return Ok(());
    }
    let version = first_text(&connection.raw("SELECT VERSION()").await?);
    let mut numbers = version
        .split(['.', '-'])
        .map(|part| part.parse::<u32>().unwrap_or(0));
    let number = (numbers.next().unwrap_or(0), numbers.next().unwrap_or(0));
    if version.contains("MariaDB") || number < (9, 7) {
        return unsuitable(format!("MySQL 9.7 or newer is necessary, not {version}"));
    }
    let sql = "SELECT @@global.innodb_flush_log_at_trx_commit = 1, \
               @@global.sync_binlog = 1 OR @@global.log_bin = 0, \
               @@global.read_only = 0, @@global.max_allowed_packet >= 16777216";
    let rows = connection.raw(sql).await?;
    for (column, message) in [
        "innodb_flush_log_at_trx_commit has to be 1",
        "sync_binlog has to be 1",
        "the server is read-only; the address has to belong to the primary",
        "max_allowed_packet has to be at least 16 MiB",
    ]
    .into_iter()
    .enumerate()
    {
        if int(&rows, column) != Some(1) {
            return unsuitable(format!("MySQL: {message}"));
        }
    }
    Ok(())
}
