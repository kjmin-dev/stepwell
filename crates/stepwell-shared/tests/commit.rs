//! What happens to a transaction whose last statements fail, and how often the server waits for the
//! database.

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
use common::{create, create_behind_proxy, drop_database, execute, servers};

const NOW: Millis = 1_000_000_000_000;
/// Shorter than any lease.
const LATER: Millis = NOW + 30_000;
/// Attempts to count round trips. The proxy counts too many if the computer is busy.
const ROUNDS: usize = 10;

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
        max_attempts: 50,
        delay_ms: None,
        after,
        payload: (*b"1").into(),
        known: None,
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

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_committed_if_one_of_the_last_statements_fails() {
    // The first statement makes one of the last writes fail: a new row, the row for executors, or
    // the time of the next timer. The second one repairs the database.
    let obstacles = [
        (
            "INSERT INTO attempt (graph_no, task_no, attempt, generation, state, token_key, \
             pool_id, slot_no, granted_at, lease_until, woken) \
             SELECT graph_no, 1, 1, 1, 0, 1, 'p', 9, 1, 1, 0 FROM graph",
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
            execute(&options.url, obstruct).await;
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
            execute(&options.url, repair).await;
            let committed = run(&shared, &id, grant(&id, NOW), later).await.unwrap();
            assert!(matches!(committed.commands[..], [Command::Dispatch(_)]));
            assert_eq!(committed.wake_at, Some(later + 10_000));
            assert_ne!(shared.dump_graph(&id).await.unwrap(), before);
            drop_database(&options).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_dispatch_does_not_offer_a_claimed_attempt_again() {
    for server in servers() {
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        let shared = with_connections(&options, 1);
        let id = graph("g");
        run(&shared, &id, submission(), NOW).await.unwrap();
        run(&shared, &id, grant(&id, NOW), NOW).await.unwrap();
        // The first repetition comes before the claim, and the second one after it.
        for (delay, expected) in [(30_000, 1), (90_000, 0)] {
            let repeated = run(&shared, &id, Event::Timer, NOW + delay).await.unwrap();
            let is_dispatch = |command: &Command| matches!(command, Command::Dispatch(_));
            assert!(repeated.commands.iter().any(is_dispatch), "{server}");
            let claimed = shared.claim(&name("n"), &name("r"), 5).await.unwrap();
            assert_eq!(claimed.len(), expected, "{server}");
        }
        drop_database(&options).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn offers_are_claimed_once_by_class_and_age() {
    for server in servers() {
        let options = create(&server).await;
        migrate(&options).await.unwrap();
        let shared = with_connections(&options, 4);
        let id = graph("g");
        let Event::Submit(mut submission) = submission() else {
            unreachable!("the function returns a submission");
        };
        let first = submission.tasks.swap_remove(0);
        let task = |(key, class)| TaskSpec {
            key: name(key),
            class,
            ..first.clone()
        };
        let tasks = [("a", 5), ("b", 2), ("c", 5), ("d", 0), ("e", 2)];
        submission.tasks = tasks.into_iter().map(task).collect();
        let submit = Event::Submit(submission);
        run(&shared, &id, submit, NOW).await.unwrap();
        let Event::Grant(mut grant) = grant(&id, NOW) else {
            unreachable!("the function returns a grant");
        };
        let slots = (1..).zip([5, 2, 5, 0, 2]);
        let offer = |(slot, class)| Offer {
            slot,
            class,
            expires_at: i64::MAX,
        };
        grant.offers = slots.map(offer).collect();
        run(&shared, &id, Event::Grant(grant), NOW).await.unwrap();
        let claim = async |limit| {
            let claimed = shared.claim(&name("n"), &name("r"), limit).await.unwrap();
            let keys = claimed.iter().map(|offer| offer.task.to_string());
            keys.collect::<Vec<_>>()
        };
        assert_eq!(claim(3).await, ["d", "b", "e"], "{server}");
        let (one, other) = tokio::join!(claim(1), claim(1));
        let mut rest = [one, other].concat();
        rest.sort_unstable();
        assert_eq!(rest, ["a", "c"], "{server}");
        assert_eq!(claim(5).await, [""; 0], "{server}");
        drop_database(&options).await;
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
        drop_database(&options).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines, reason = "one transaction after the other")]
async fn common_transactions_need_few_round_trips() {
    for server in servers() {
        let (options, proxy) = create_behind_proxy(&server).await;
        let shared = with_connections(&options, 1);
        let mut counts = Vec::new();
        let expected = [
            ("submit", 3),
            ("grant", 2),
            ("claim", if server.starts_with("postgres") { 1 } else { 2 }),
            ("start", 2),
            ("heartbeat", 2),
            ("complete", 3),
            ("configure", 3),
            ("complete the last", 3),
            ("complete another", 2),
            ("report", 2),
        ];
        // The first round also prepares the statements of the connection.
        for round in 0..ROUNDS {
            let round = &format!("r{round}");
            counts.clear();
            let mut count = |what| counts.push((what, proxy.take().round_trips));
            count("");
            let id = graph(round);
            run(&shared, &id, submission(), NOW).await.unwrap();
            count("submit");
            run(&shared, &id, grant(&id, NOW), NOW).await.unwrap();
            count("grant");
            let claimed = shared.claim(&name("n"), &name("r"), 5).await.unwrap();
            assert_eq!(claimed.len(), 1);
            count("claim");
            let caller = || Caller {
                incarnation: NOW,
                task: name("a"),
                attempt: 1,
                executor: name("e"),
            };
            let start = run(&shared, &id, Event::Start(caller()), NOW).await;
            assert!(matches!(start.unwrap().replies[..], [Reply::Started(_)]));
            count("start");
            let beat = Event::Heartbeat(caller(), None);
            run(&shared, &id, beat, LATER).await.unwrap();
            count("heartbeat");
            let report = Report::Succeeded {
                result: (*b"1").into(),
                digest: None,
            };
            let done = Event::Complete(caller(), report);
            let done = run(&shared, &id, done, LATER).await.unwrap();
            assert_eq!(done.replies, [Reply::Completed(Ok(()))]);
            count("complete");

            let pool = UnitId::pool(name("n"), name(round));
            let context = Context::new(NOW, 7, 1);
            let settings = Settings {
                route: name("r"),
                capacity: 4,
                max_attempt_ms: 60_000,
                reserved: Vec::new(),
                max_per_owner: None,
                rate: None,
            };
            let configure = [pool::Event::Configure(settings)];
            let configured = shared.transact_with::<Pool>(&pool, &configure, context, false);
            configured.await.unwrap();
            count("configure");
            // The other task has no dependents. It is the last one of its graph, or not.
            for (what, more) in [("complete the last", false), ("complete another", true)] {
                let id = graph(&format!("{round}-{more}"));
                let Event::Submit(mut submission) = submission() else {
                    unreachable!("the function returns a submission");
                };
                submission.tasks[1].after.clear();
                submission.tasks.rotate_left(1);
                submission.tasks.truncate(1 + usize::from(more));
                submission.tasks[0].key = name("a");
                if let Some(task) = submission.tasks.get_mut(1) {
                    task.key = name("b");
                }
                run(&shared, &id, Event::Submit(submission), NOW)
                    .await
                    .unwrap();
                run(&shared, &id, grant(&id, NOW), NOW).await.unwrap();
                run(&shared, &id, Event::Start(caller()), NOW)
                    .await
                    .unwrap();
                proxy.take();
                let report = Report::Succeeded {
                    result: (*b"1").into(),
                    digest: None,
                };
                let done = Event::Complete(caller(), report);
                run(&shared, &id, done, LATER).await.unwrap();
                count(what);
            }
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
            if counts[1..] == expected {
                break;
            }
        }
        assert_eq!(counts[1..], expected, "{server}");
        drop_database(&options).await;
    }
}
