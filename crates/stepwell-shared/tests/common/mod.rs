//! The databases for the tests. `STEPWELL_TEST_DATABASES` contains their addresses, separated by
//! commas and without the name of a database. `scripts/databases.yaml` starts them in containers.
#![allow(dead_code, reason = "not every test uses all of it")]

mod proxy;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

pub use proxy::Proxy;
use stepwell_shared::Options;

/// Age from which a database of an earlier run is deleted. No run takes that long.
const LEFTOVER: Duration = Duration::from_secs(3_600);

/// Addresses of the servers. The tests do nothing if there are none.
pub fn servers() -> Vec<String> {
    let list = std::env::var("STEPWELL_TEST_DATABASES").unwrap_or_default();
    let servers: Vec<String> = list
        .split(',')
        .filter(|url| !url.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if servers.is_empty() {
        eprintln!("skipped because STEPWELL_TEST_DATABASES is not set");
    }
    servers
}

/// How to reach a database.
fn options(server: &str, database: &str) -> Options {
    Options {
        url: format!("{}/{database}", server.trim_end_matches('/')),
        connections: 8,
        tls: false,
        ca_file: None,
    }
}

/// Runs a statement next to the storage and returns the first column of its rows.
pub async fn execute(url: &str, sql: &str) -> Vec<String> {
    if url.starts_with("mysql") {
        use mysql_async::prelude::Queryable;
        let mut connection = mysql_async::Conn::from_url(url).await.unwrap();
        connection.query(sql).await.unwrap()
    } else {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        let answers = client.simple_query(sql).await.unwrap();
        let first = answers.iter().filter_map(|answer| match answer {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(ToOwned::to_owned),
            _ => None,
        });
        first.collect()
    }
}

/// Runs a statement that concerns a whole server.
async fn administrate(server: &str, sql: &str) -> Vec<String> {
    let database = if server.starts_with("mysql") {
        ""
    } else {
        "postgres"
    };
    execute(&format!("{server}/{database}"), sql).await
}

async fn drop_named(server: &str, name: &str) {
    let force = if server.starts_with("mysql") {
        ""
    } else {
        " WITH (FORCE)"
    };
    administrate(server, &format!("DROP DATABASE IF EXISTS {name}{force}")).await;
}

/// Deletes databases that earlier runs have left behind. Their names contain the time at which they
/// were created, and other tests may run right now, so only old ones are deleted.
async fn drop_leftovers(server: &str) {
    let list = if server.starts_with("mysql") {
        "SELECT schema_name FROM information_schema.schemata"
    } else {
        "SELECT datname FROM pg_database"
    };
    let limit = UNIX_EPOCH.elapsed().unwrap().saturating_sub(LEFTOVER);
    for name in administrate(server, list).await {
        let parts: Vec<&str> = name.split('_').collect();
        if let ["stepwell", created, _, ..] = parts[..]
            && created
                .parse()
                .is_ok_and(|time| Duration::from_micros(time) < limit)
        {
            drop_named(server, &name).await;
        }
    }
}

/// Creates an empty database. A test that has passed deletes it with [`drop_database`].
pub async fn create(server: &str) -> Options {
    static NUMBER: AtomicU64 = AtomicU64::new(0);
    let server = server.trim_end_matches('/');
    let number = NUMBER.fetch_add(1, Ordering::Relaxed);
    if number == 0 {
        for server in servers() {
            drop_leftovers(server.trim_end_matches('/')).await;
        }
    }
    let elapsed = UNIX_EPOCH.elapsed().unwrap().as_micros();
    let name = format!("stepwell_{elapsed}_{number}");
    administrate(server, &format!("CREATE DATABASE {name}")).await;
    options(server, &name)
}

/// Creates a database with all tables, and returns how to reach it through a new proxy.
pub async fn create_behind_proxy(server: &str) -> (Options, Proxy) {
    let direct = create(server).await;
    stepwell_shared::migrate(&direct).await.unwrap();
    let proxy = Proxy::start(server).await;
    let (_, database) = direct.url.rsplit_once('/').unwrap();
    (options(&proxy.url, database), proxy)
}

/// Deletes a database, even if there are still connections to it.
pub async fn drop_database(options: &Options) {
    let (server, name) = options.url.rsplit_once('/').unwrap();
    drop_named(server, name).await;
}
