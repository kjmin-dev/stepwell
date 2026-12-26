//! Tests on real databases. `STEPWELL_TEST_DATABASES` contains their addresses, separated by
//! commas and without the name of a database. `scripts/databases.yaml` starts them in containers.

use std::sync::atomic::{AtomicU64, Ordering};

use stepwell_core::graph::{self, Graph, TaskSpec};
use stepwell_core::memory::{Committed, GraphData, PoolData};
use stepwell_core::pool::{self, Pool, Settings};
use stepwell_core::{Context, Name, UnitId, UnitKind};
use stepwell_shared::{Error, Options, Shared, migrate};
use stepwell_sim::{Config, Database, Shadow, run_on};
use tokio::runtime::Runtime;

/// Seeds for each database.
const SEEDS: u64 = 40;

fn servers() -> Vec<String> {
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

fn options(server: &str, database: &str) -> Options {
    Options {
        url: format!("{}/{database}", server.trim_end_matches('/')),
        connections: 8,
        tls: false,
        ca_file: None,
    }
}

/// Creates an empty database, which stays on the server.
async fn create(server: &str) -> Options {
    static NUMBER: AtomicU64 = AtomicU64::new(0);
    let elapsed = std::time::UNIX_EPOCH.elapsed().unwrap().as_micros();
    let name = format!(
        "stepwell_{elapsed}_{}",
        NUMBER.fetch_add(1, Ordering::Relaxed)
    );
    if server.starts_with("mysql") {
        use mysql_async::prelude::Queryable;
        let mut connection = mysql_async::Conn::from_url(server).await.unwrap();
        connection
            .query_drop(format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
    } else {
        let url = format!("{server}/postgres");
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        client
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
    }
    options(server, &name)
}

struct Tested<'a> {
    shared: &'a Shared,
    runtime: &'a Runtime,
}

impl Database for Tested<'_> {
    fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Graph> {
        self.runtime.block_on(async {
            if rollback {
                self.shared
                    .transact_with::<Graph>(id, &events, context, true)
                    .await
                    .unwrap();
            }
            self.shared
                .transact_with(id, &events, context, false)
                .await
                .unwrap()
        })
    }

    fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Pool> {
        self.runtime.block_on(async {
            if rollback {
                self.shared
                    .transact_with::<Pool>(id, &events, context, true)
                    .await
                    .unwrap();
            }
            self.shared
                .transact_with(id, &events, context, false)
                .await
                .unwrap()
        })
    }

    fn graph_data(&mut self, id: &UnitId) -> GraphData {
        self.runtime.block_on(self.shared.dump_graph(id)).unwrap()
    }

    fn pool_data(&mut self, id: &UnitId) -> PoolData {
        self.runtime.block_on(self.shared.dump_pool(id)).unwrap()
    }
}

#[test]
fn shared_databases_behave_like_the_storage_in_memory() {
    let servers = servers();
    std::thread::scope(|scope| {
        for server in &servers {
            for part in 0..2 {
                scope.spawn(move || {
                    let runtime = Runtime::new().unwrap();
                    for seed in (part..SEEDS).step_by(2) {
                        // Every run uses the same IDs, so each needs a database of its own.
                        let options = runtime.block_on(create(server));
                        runtime.block_on(migrate(&options)).unwrap();
                        let shared = Shared::new(&options).unwrap();
                        let config = Config::from_seed(seed).without_restore();
                        let tested = Tested {
                            shared: &shared,
                            runtime: &runtime,
                        };
                        if let Err(failure) = run_on(&config, &mut Shadow::new(tested)) {
                            panic!("{server}: {failure}");
                        }
                    }
                });
            }
        }
    });
}

fn name(text: &str) -> Name {
    Name::new(text).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_migration_can_be_repeated_and_run_twice_at_once() {
    for server in servers() {
        let options = create(&server).await;
        let shared = Shared::new(&options).unwrap();
        let error = shared.check().await.unwrap_err();
        assert!(
            matches!(&error, Error::Unsuitable(text) if text.contains("migrate")),
            "{error}"
        );
        let (first, second) = tokio::join!(migrate(&options), migrate(&options));
        let counts = [first.unwrap(), second.unwrap()];
        assert!(
            counts.contains(&0) && counts.iter().sum::<u32>() > 10,
            "{counts:?}"
        );
        assert_eq!(migrate(&options).await.unwrap(), 0);
        shared.check().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn instances_do_not_disturb_each_other() {
    for server in servers() {
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        let instances = [
            Shared::new(&options).unwrap(),
            Shared::new(&options).unwrap(),
        ];
        let instances = std::sync::Arc::new(instances);
        let id = UnitId::pool(name("n"), name("p"));
        let mut running = tokio::task::JoinSet::new();
        for number in 0..64u32 {
            let (instances, id) = (instances.clone(), id.clone());
            running.spawn(async move {
                let settings = Settings {
                    route: name("r"),
                    capacity: number + 1,
                    max_attempt_ms: 60_000,
                    reserved: Vec::new(),
                    max_per_owner: Some(number + 1),
                };
                let event = [pool::Event::Configure(settings)];
                let shared = &instances[number as usize % 2];
                shared.transact::<Pool>(&id, &event, 1, 1).await.unwrap();
            });
        }
        while let Some(result) = running.join_next().await {
            result.unwrap();
        }
        assert_eq!(
            instances[0].all(UnitKind::Pool).await.unwrap(),
            std::slice::from_ref(&id)
        );
        assert!(instances[1].pool(&id).await.unwrap().pool.is_some());
        assert_eq!(instances[1].due().await.unwrap(), []);
        let nothing = instances[0].claim(&name("n"), &name("r"), 5).await.unwrap();
        assert_eq!(nothing, []);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_migration_continues() {
    for server in servers() {
        for time in [2, 4, 6, 8, 11, 15, 20, 30, 45, 60, 90, 120] {
            let options = create(&server).await;
            // Dropping the migration closes its connection somewhere in the middle.
            let time = std::time::Duration::from_millis(time);
            let _ = tokio::time::timeout(time, migrate(&options)).await;
            migrate(&options).await.unwrap();
            assert_eq!(migrate(&options).await.unwrap(), 0);
            Shared::new(&options).unwrap().check().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn many_large_payloads_change_in_one_transaction() {
    for server in servers() {
        if server.starts_with("postgres") {
            // Its statements are not text and have no limit that matters.
            continue;
        }
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        let shared = Shared::new(&options).unwrap();
        let id = UnitId::graph(name("n"), name("g"));
        // In hexadecimal, all payloads together have more bytes than MySQL accepts by default.
        let tasks = |byte: u8| -> Vec<TaskSpec> {
            let task = |number| TaskSpec {
                key: name(&format!("t{number}")),
                kind: name("k"),
                pool: name("p"),
                class: 0,
                max_tries: 1,
                max_attempts: 50,
                after: Vec::new(),
                payload: vec![byte; 64 << 10].into(),
            };
            (0..520).map(task).collect()
        };
        let submission = graph::Submission {
            owner: name("o"),
            sink: None,
            retain_ms: 0,
            tasks: tasks(b'1'),
        };
        let amendment = graph::Amendment {
            base_revision: 1,
            put: tasks(b'2'),
            remove: Vec::new(),
            rerun: Vec::new(),
        };
        for event in [
            graph::Event::Submit(submission),
            graph::Event::Amend(amendment),
        ] {
            let committed = shared.transact::<Graph>(&id, &[event], 1, 1).await.unwrap();
            assert!(matches!(
                committed.replies[..],
                [graph::Reply::Applied { .. }]
            ));
        }
        let data = shared.dump_graph(&id).await.unwrap();
        assert!(data.bodies.values().all(|body| body.payload[0] == b'2'));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replica_of_postgres_counts_as_unavailable() {
    for server in servers() {
        if server.starts_with("mysql") {
            continue;
        }
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        // The setting applies to the connections of this test only.
        let url = format!(
            "{}?options=-c%20default_transaction_read_only%3Don",
            options.url
        );
        let shared = Shared::new(&Options { url, ..options }).unwrap();
        let id = UnitId::pool(name("n"), name("p"));
        let settings = Settings {
            route: name("r"),
            capacity: 1,
            max_attempt_ms: 60_000,
            reserved: Vec::new(),
            max_per_owner: None,
        };
        let event = [pool::Event::Configure(settings)];
        let error = shared.transact::<Pool>(&id, &event, 1, 1).await;
        let error = error.map(drop).unwrap_err();
        assert!(matches!(error, Error::Unavailable(_)), "{error}");
    }
}
