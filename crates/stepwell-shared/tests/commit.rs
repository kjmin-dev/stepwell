//! What happens to a transaction whose last statements fail, and how often the server waits for the
//! database.

use stepwell_core::constants::LEASE;
use stepwell_core::graph::{
    Caller, Command, Dependency, Event, Graph, Reply, Report, Submission, TaskSpec,
};
use stepwell_core::memory::{Committed, GraphData, transact};
use stepwell_core::message::{self, Grant, GraphRef, Offer};
use stepwell_core::model::Condition;
use stepwell_core::pool::{self, Pool, Settings};
use stepwell_core::{Context, Millis, Name, UnitId};
use stepwell_shared::{Error, Options, Shared, migrate};

mod common;
use common::{create, create_behind_proxy, servers};

const NOW: Millis = 1_000_000_000_000;

fn name(text: &str) -> Name {
    Name::new(text).unwrap()
}

fn graph(id: &str) -> UnitId {
    UnitId::graph(name("n"), name(id))
}

/// A graph with two tasks, of which the second one waits for the first one.
fn submission() -> Event {
    let spec = |key, after| TaskSpec {
        key: name(key),
        kind: name("job"),
        pool: name("p"),
        class: 0,
        max_tries: 5,
        after,
        payload: (*b"1").into(),
    };
    let after = Dependency {
        key: name("a"),
        on: Condition::Succeeded,
    };
    Event::Submit(Submission {
        owner: name("o"),
        sink: None,
        retain_ms: 1_000,
        tasks: vec![spec("a", vec![]), spec("b", vec![after])],
    })
}

/// Offers a slot for the first task, and confirms all reports.
fn grant(id: &UnitId, incarnation: Millis) -> Event {
    Event::Grant(Grant {
        graph: GraphRef {
            namespace: id.namespace.clone(),
            id: id.name.clone(),
            incarnation,
        },
        pool: name("p"),
        acked_seq: 1,
        route: name("r"),
        max_attempt_ms: 600_000,
        offers: vec![Offer {
            slot: 1,
            class: 0,
            expires_at: i64::MAX,
        }],
    })
}

fn with_connections(options: &Options, connections: u32) -> Shared {
    Shared::new(&Options {
        connections,
        ..options.clone()
    })
    .unwrap()
}

async fn run(
    shared: &Shared,
    id: &UnitId,
    event: Event,
    now: Millis,
) -> Result<Committed<Graph>, Error> {
    shared
        .transact_with(id, &[event], Context::new(now, 7, 1), false)
        .await
}

/// Runs a statement next to the server.
async fn execute(options: &Options, sql: &str) {
    if options.url.starts_with("mysql") {
        use mysql_async::prelude::Queryable;
        let mut connection = mysql_async::Conn::from_url(&options.url).await.unwrap();
        connection.query_drop(sql).await.unwrap();
    } else {
        let (client, connection) = tokio_postgres::connect(&options.url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        client.batch_execute(sql).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_committed_if_one_of_the_last_statements_fails() {
    // The first statement makes one of the last writes fail: a new row, the row for executors, or
    // the time of the next timer. The second one repairs the database.
    let obstacles = [
        (
            "INSERT INTO attempt (graph_no, task_no, attempt, generation, state, token_key, \
             pool_id, slot_no, granted_at, lease_until) \
             SELECT graph_no, 1, 1, 1, 0, 1, 'p', 9, 1, 1 FROM graph",
            "DELETE FROM attempt",
        ),
        (
            "ALTER TABLE dispatch ADD CONSTRAINT obstacle CHECK (attempt < 0)",
            "ALTER TABLE dispatch DROP CONSTRAINT obstacle",
        ),
        (
            "ALTER TABLE graph ADD CONSTRAINT obstacle CHECK (wake_at < 1000000050000)",
            "ALTER TABLE graph DROP CONSTRAINT obstacle",
        ),
    ];
    for server in servers() {
        for (number, (obstruct, repair)) in obstacles.iter().enumerate() {
            let options = create(&server).await;
            migrate(&options).await.unwrap();
            let shared = with_connections(&options, 1);
            let id = graph("g");
            run(&shared, &id, submission(), NOW).await.unwrap();
            execute(&options, obstruct).await;
            let before = shared.dump_graph(&id).await.unwrap();
            let later = NOW + 100_000;
            let Err(error) = run(&shared, &id, grant(&id, NOW), later).await else {
                panic!("{server}: committed in spite of obstacle {number}");
            };
            let is_expected = match number {
                0 => matches!(error, Error::Conflict(_)) && shared.repeated() == 8,
                _ => matches!(&error, Error::Failed(text) if text.contains("obstacle")),
            };
            assert!(is_expected, "{server}: {error:?}");
            assert_eq!(shared.dump_graph(&id).await.unwrap(), before, "{server}");
            // The same connection still works.
            execute(&options, repair).await;
            let committed = run(&shared, &id, grant(&id, NOW), later).await.unwrap();
            assert!(matches!(committed.commands[..], [Command::Dispatch(_)]));
            assert_eq!(committed.wake_at, Some(later + 10_000));
            assert_ne!(shared.dump_graph(&id).await.unwrap(), before);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_connection_leaves_a_whole_transaction_or_nothing() {
    for server in servers() {
        let (options, proxy) = create_behind_proxy(&server).await;
        let shared = with_connections(&options, 1);
        let mut lost = 0;
        loop {
            let id = graph(&format!("g{lost}"));
            run(&shared, &id, submission(), NOW).await.unwrap();
            proxy.lose(lost + 1);
            let result = run(&shared, &id, grant(&id, NOW), NOW).await;
            proxy.take();
            let Err(error) = result else { break };
            assert!(matches!(error, Error::Unavailable(_)), "{error:?}");
            // The caller does not know the outcome and repeats the event.
            run(&shared, &id, grant(&id, NOW), NOW).await.unwrap();
            let mut expected = GraphData::default();
            let mut states = Vec::new();
            for event in [submission(), grant(&id, NOW), grant(&id, NOW)] {
                let context = Context::new(NOW, 7, 1);
                transact::<Graph, _>(&mut expected, id.clone(), vec![event], context);
                states.push(expected.clone());
            }
            let found = shared.dump_graph(&id).await.unwrap();
            assert!(states[1..].contains(&found), "{server}: {found:?}");
            lost += 1;
        }
        assert!(lost >= 2, "{server}: only {lost} answers were lost");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn common_transactions_need_few_round_trips() {
    for server in servers() {
        let (options, proxy) = create_behind_proxy(&server).await;
        let shared = with_connections(&options, 1);
        let mut counts = Vec::new();
        // The first round prepares the statements of the connection.
        for round in ["first", "second"] {
            counts.clear();
            let mut count = |what| counts.push((what, proxy.take().round_trips));
            count("");
            let id = graph(round);
            run(&shared, &id, submission(), NOW).await.unwrap();
            count("submit");
            run(&shared, &id, grant(&id, NOW), NOW).await.unwrap();
            count("grant");
            let caller = || Caller {
                incarnation: NOW,
                task: name("a"),
                attempt: 1,
                executor: name("e"),
            };
            let start = run(&shared, &id, Event::Start(caller()), NOW).await;
            assert!(matches!(start.unwrap().replies[..], [Reply::Started(_)]));
            count("start");
            let beat = Event::Heartbeat(caller());
            run(&shared, &id, beat, NOW + LEASE / 2).await.unwrap();
            count("heartbeat");
            let report = Report::Succeeded {
                result: (*b"1").into(),
                digest: None,
            };
            let done = Event::Complete(caller(), report);
            let done = run(&shared, &id, done, NOW + LEASE).await.unwrap();
            assert_eq!(done.replies, [Reply::Completed(Ok(()))]);
            count("complete");

            let pool = UnitId::pool(name("n"), name(round));
            let context = Context::new(NOW, 7, 1);
            let settings = Settings {
                route: name("r"),
                capacity: 4,
                max_attempt_ms: 60_000,
                reserved: Vec::new(),
            };
            let configure = [pool::Event::Configure(settings)];
            let run = shared.transact_with::<Pool>(&pool, &configure, context, false);
            run.await.unwrap();
            count("configure");
            let report = [pool::Event::Report(message::Report {
                graph: GraphRef {
                    namespace: name("n"),
                    id: name("g"),
                    incarnation: NOW,
                },
                pool: name(round),
                owner: name("o"),
                seq: 1,
                waiting: vec![(0, 1)],
                held: Vec::new(),
                released: Vec::new(),
                closed: false,
            })];
            let run = shared.transact_with::<Pool>(&pool, &report, context, false);
            assert_eq!(run.await.unwrap().commands.len(), 1);
            count("report");
        }
        let expected = [
            ("submit", 5),
            ("grant", 2),
            ("start", 2),
            ("heartbeat", 2),
            ("complete", 4),
            ("configure", 4),
            ("report", 2),
        ];
        assert_eq!(counts[1..], expected, "{server}");
    }
}
