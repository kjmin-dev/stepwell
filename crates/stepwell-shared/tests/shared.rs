//! Tests on real databases. `STEPWELL_TEST_DATABASES` contains their addresses, separated by
//! commas and without the name of a database. `scripts/databases.yaml` starts them in containers.

use mysql_async::prelude::Queryable;
use stepwell_core::constants::{MAX_PAYLOAD, PAGE_BYTES};
use stepwell_core::graph::{self, Graph, TaskSpec};
use stepwell_core::memory::{Committed, GraphData, PoolData};
use stepwell_core::pool::{self, Pool, Settings};
use stepwell_core::view::{Input, Query, TaskItem, View};
use stepwell_core::{Context, Name, UnitId, UnitKind};
use stepwell_shared::{Error, Options, Shared, migrate};
use stepwell_sim::{Config, Database, Shadow, compare_pages, run_on};
use tokio::runtime::Runtime;

mod common;
use common::{Proxy, create, create_behind_proxy, drop_database, execute, servers};

/// Seeds for each database.
const SEEDS: u64 = 40;

struct Tested<'a> {
    shared: &'a Shared,
    runtime: &'a Runtime,
    /// Checks how much each query reads.
    proxy: Option<Proxy>,
}

/// Bytes of the results, errors, and events in an answer, and what they need at most in addition.
fn size(view: &View) -> (usize, usize) {
    match view {
        View::Inputs(page) => {
            let items = page.items.iter();
            (items.map(Input::size).sum(), page.items.len() * 500)
        }
        View::Tasks(page) => {
            let items = page.items.iter();
            (items.map(TaskItem::size).sum(), page.items.len() * 500)
        }
        View::Events(_, events) => {
            let bytes = events.iter().map(|event| event.body.len()).sum();
            (bytes, events.len() * 500)
        }
        // The page is read together with the attempt, and dropped if the attempt has ended.
        View::Refused(_) => (PAGE_BYTES, 0),
        _ => (0, 0),
    }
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

    fn view(&mut self, id: &UnitId, query: &Query) -> View {
        if let Some(proxy) = &self.proxy {
            proxy.take();
        }
        let view = self.runtime.block_on(self.shared.view(id, query)).unwrap();
        if let Some(proxy) = &self.proxy {
            let received = usize::try_from(proxy.take().received).unwrap();
            let (bytes, rest) = size(&view);
            // One item more than the page has, and the messages around the rows.
            let limit = bytes + rest + MAX_PAYLOAD + 10_000;
            assert!(received <= limit, "{received} bytes for {bytes}: {query:?}");
        }
        view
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
                            proxy: None,
                        };
                        if let Err(failure) = run_on(&config, &mut Shadow::new(tested)) {
                            panic!("{server}: {failure}");
                        }
                        runtime.block_on(drop_database(&options));
                    }
                });
            }
        }
    });
}

#[test]
fn pages_of_large_results_are_the_same_as_in_memory_and_read_no_more() {
    for server in servers() {
        let runtime = Runtime::new().unwrap();
        let (options, proxy) = runtime.block_on(create_behind_proxy(&server));
        let shared = Shared::new(&options).unwrap();
        compare_pages(Tested {
            shared: &shared,
            runtime: &runtime,
            proxy: Some(proxy),
        });
        runtime.block_on(drop_database(&options));
    }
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
        drop_database(&options).await;
    }
}

/// Removes everything that the second version has added.
async fn downgrade(options: &Options) {
    for sql in [
        "ALTER TABLE pool DROP COLUMN rate_slots, DROP COLUMN rate_ms, DROP COLUMN rate_until",
        "DROP TABLE pool_rate",
        "ALTER TABLE task DROP COLUMN delay_ms",
        "DELETE FROM migration WHERE version = 2",
        "UPDATE meta SET schema_version = 1",
    ] {
        execute(&options.url, sql).await;
    }
}

/// Reads tables in a transaction that stays open, like a backup.
enum LongRead {
    Postgres(tokio_postgres::Client),
    Mysql(mysql_async::Conn),
}

impl LongRead {
    async fn begin(options: &Options) -> Self {
        let sql = "BEGIN; SELECT count(*) FROM pool; SELECT count(*) FROM task";
        if options.url.starts_with("mysql") {
            let mut connection = mysql_async::Conn::from_url(&options.url).await.unwrap();
            for sql in sql.split("; ") {
                connection.query_drop(sql).await.unwrap();
            }
            return Self::Mysql(connection);
        }
        let connected = tokio_postgres::connect(&options.url, tokio_postgres::NoTls).await;
        let (client, connection) = connected.unwrap();
        tokio::spawn(connection);
        client.batch_execute(sql).await.unwrap();
        Self::Postgres(client)
    }

    async fn end(self) {
        match self {
            Self::Postgres(client) => client.batch_execute("COMMIT").await.unwrap(),
            Self::Mysql(mut connection) => connection.query_drop("COMMIT").await.unwrap(),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_migration_that_waits_for_a_backup_does_not_stop_the_servers() {
    let run = async |server: String| {
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        let id = UnitId::pool(name("n"), name("p"));
        let shared = Shared::new(&options).unwrap();
        let event = [pool::Event::Resume];
        shared.transact::<Pool>(&id, &event, 1, 1).await.unwrap();
        downgrade(&options).await;
        let backup = LongRead::begin(&options).await;
        let migrating = {
            let options = options.clone();
            tokio::spawn(async move { migrate(&options).await })
        };
        // The change of the first table waits, and other statements wait behind it.
        for _ in 0..4 {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let started = std::time::Instant::now();
            execute(&options.url, "SELECT count(*) FROM task").await;
            let waited = started.elapsed();
            assert!(waited.as_secs() < 4, "{server}: {waited:?}");
        }
        assert!(!migrating.is_finished(), "{server}");
        backup.end().await;
        assert_eq!(migrating.await.unwrap().unwrap(), 3, "{server}");
        shared.check().await.unwrap();
        drop_database(&options).await;
    };
    futures_util::future::join_all(servers().into_iter().map(run)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_of_the_first_version_is_upgraded_with_its_rows() {
    for server in servers() {
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        let id = UnitId::pool(name("n"), name("p"));
        let configure = |rate| {
            [pool::Event::Configure(Settings {
                route: name("r"),
                capacity: 3,
                max_attempt_ms: 60_000,
                reserved: Vec::new(),
                max_per_owner: None,
                rate,
            })]
        };
        let shared = Shared::new(&options).unwrap();
        let event = configure(None);
        shared.transact::<Pool>(&id, &event, 1, 1).await.unwrap();
        let before = shared.pool(&id).await.unwrap();
        downgrade(&options).await;
        let shared = Shared::new(&options).unwrap();
        let error = shared.check().await.unwrap_err();
        assert!(matches!(&error, Error::Unsuitable(text) if text.contains("migrate")));
        assert_eq!(migrate(&options).await.unwrap(), 3, "{server}");
        // An interruption can separate a step of MySQL from the row that records it.
        if !server.starts_with("postgres") {
            execute(&options.url, "DELETE FROM migration WHERE version = 2").await;
            assert_eq!(migrate(&options).await.unwrap(), 3, "{server}");
        }
        shared.check().await.unwrap();
        assert_eq!(shared.pool(&id).await.unwrap(), before);
        let rate = pool::Rate {
            slots: 5,
            per_ms: 1_000,
        };
        let event = configure(Some(rate));
        shared.transact::<Pool>(&id, &event, 1, 1).await.unwrap();
        let after = shared.pool(&id).await.unwrap().pool.unwrap();
        assert_eq!(after.rate(), Some(rate));
        drop_database(&options).await;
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
                    rate: None,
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
        drop_database(&options).await;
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
            drop_database(&options).await;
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
                delay_ms: None,
                after: Vec::new(),
                payload: vec![byte; 64 << 10].into(),
                known: None,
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
        drop_database(&options).await;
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
        let read_only = Options {
            url,
            ..options.clone()
        };
        let shared = Shared::new(&read_only).unwrap();
        let id = UnitId::pool(name("n"), name("p"));
        let settings = Settings {
            route: name("r"),
            capacity: 1,
            max_attempt_ms: 60_000,
            reserved: Vec::new(),
            max_per_owner: None,
            rate: None,
        };
        let event = [pool::Event::Configure(settings)];
        let error = shared.transact::<Pool>(&id, &event, 1, 1).await;
        let error = error.map(drop).unwrap_err();
        assert!(matches!(error, Error::Unavailable(_)), "{error}");
        drop_database(&options).await;
    }
}
