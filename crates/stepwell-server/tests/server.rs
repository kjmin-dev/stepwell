//! Tests of the complete server, used through the SDK.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use stepwell::{
    Attempt, AttemptState, ErrorCode, Executor, Failure, Graph, GraphStatus, KnownResult, Pool,
    Success, Task, TaskState,
};
use support::{Server, Sink};

fn chain(tasks: u32, pool: &str) -> Graph {
    let tasks = (0..tasks).map(|number| {
        let task = Task::new(format!("t-{number}"), "work", pool)
            .payload(&number)
            .unwrap();
        if number == 0 {
            task
        } else {
            task.after(format!("t-{}", number - 1))
        }
    });
    Graph::new("owner").tasks(tasks)
}

fn wide(tasks: u32, pool: &str) -> Graph {
    let tasks = (0..tasks).map(|number| {
        Task::new(format!("t-{number}"), "work", pool)
            .payload(&number)
            .unwrap()
    });
    Graph::new("owner").tasks(tasks)
}

fn adder(server: &Server, route: &str, concurrency: usize) -> Executor {
    Executor::new(server.executor(), route)
        .concurrency(concurrency)
        .handle_fn("work", async |attempt: Attempt| {
            let number: u32 = attempt.payload()?;
            Success::json(&(number + 1))
        })
}

#[tokio::test(flavor = "multi_thread")]
async fn graphs_run_to_their_end_and_events_reach_the_sink() {
    let sink = Sink::start().await;
    let server = Server::start(&[("app", &sink.url)]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 8))
        .await
        .unwrap();
    let worker = tokio::spawn(adder(&server, "work", 8).run());
    let client = server.client();
    client
        .submit("chain", &chain(20, "work").sink("app"))
        .await
        .unwrap();
    client
        .submit("wide", &wide(200, "work").sink("app"))
        .await
        .unwrap();
    for id in ["chain", "wide"] {
        let view = client.wait(id).await.unwrap();
        assert_eq!(view.state, GraphStatus::Settled);
        assert_eq!(view.tasks.failed, 0);
    }
    let events = sink.wait_for(20 + 200 + 2).await;
    assert_eq!(
        events.iter().filter(|event| event.task.is_some()).count(),
        220
    );
    let detail = client.task("chain", "t-19").await.unwrap();
    assert_eq!(detail.result.unwrap().parse::<u32>().unwrap(), 20);
    let pool = server.admin().pool("work").await.unwrap();
    assert_eq!((pool.used, pool.waiting.len()), (0, 0));
    client.delete("chain").await.unwrap();
    assert!(
        client
            .graph("chain")
            .await
            .unwrap_err()
            .is(&ErrorCode::NotFound)
    );
    let graphs = server.admin().graphs(None).await.unwrap().graphs;
    assert!(
        graphs.iter().any(|entry| entry.graph == "wide"),
        "{graphs:?}"
    );
    worker.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_graph_continues_with_the_results_of_a_deleted_one() {
    let server = Server::start(&[]).await;
    let settings = Pool::new("work", 8);
    server
        .admin()
        .configure_pool("work", &settings)
        .await
        .unwrap();
    let worker = tokio::spawn(adder(&server, "work", 8).run());
    let client = server.client();
    client.submit("first", &chain(20, "work")).await.unwrap();
    assert_eq!(client.wait("first").await.unwrap().tasks.succeeded, 20);
    worker.abort();
    let known: Vec<KnownResult> = client
        .events("first", 0, Duration::ZERO)
        .await
        .unwrap()
        .events
        .iter()
        .filter_map(KnownResult::of)
        .collect();
    assert_eq!(known.len(), 20);
    client.delete("first").await.unwrap();
    // Nobody works any more, so only the changed task and those after it stay open.
    let tasks = (0..20u32).map(|number| {
        let payload = if number == 15 { 100 } else { number };
        let task = Task::new(format!("t-{number}"), "work", "work")
            .payload(&payload)
            .unwrap();
        let task = task.known(known[number as usize].clone());
        if number == 0 {
            task
        } else {
            task.after(format!("t-{}", number - 1))
        }
    });
    let graph = Graph::new("owner").retain_until_deleted().tasks(tasks);
    client.submit("second", &graph).await.unwrap();
    for _ in 0..100 {
        if client.graph("second").await.unwrap().tasks.succeeded == 15 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let view = client.graph("second").await.unwrap();
    assert_eq!((view.tasks.succeeded, view.tasks.open()), (15, 5));
    let last = client.task("second", "t-14").await.unwrap();
    assert_eq!(
        (last.attempts, last.result.unwrap().parse::<u32>().unwrap()),
        (0, 15)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn news_of_a_job_outside_wake_its_task() {
    let mut server = Server::start(&[]).await;
    let settings = Pool::new("work", 1);
    server
        .admin()
        .configure_pool("work", &settings)
        .await
        .unwrap();
    let begin = |server: &Server| {
        let executor = Executor::new(server.executor(), "work").concurrency(4);
        tokio::spawn(
            executor
                .handle_fn("train", async |attempt: Attempt| {
                    if let Some(job) = attempt.checkpoint::<String>()? {
                        return Success::json(&format!("{job} by {}", attempt.number()));
                    }
                    attempt.save_checkpoint("job-7").await?;
                    // Far longer than this test.
                    Err(Failure::waiting(Duration::from_hours(1)))
                })
                .run(),
        )
    };
    let worker = begin(&server);
    let graph = Graph::new("owner")
        .task(Task::new("first", "train", "work"))
        .task(Task::new("second", "train", "work"));
    server.client().submit("g", &graph).await.unwrap();
    for (number, task) in ["first", "second"].into_iter().enumerate() {
        let client = server.client();
        let waited = async || {
            for _ in 0..200 {
                let history = client.task("g", task).await.unwrap().history;
                if history.iter().any(|a| a.state == AttemptState::Waited) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("{task} does not wait");
        };
        waited().await;
        let view = client.graph("g").await.unwrap();
        assert_eq!(
            view.tasks.ready,
            1 - u32::try_from(number).unwrap(),
            "the slot is in use"
        );
        if number == 1 {
            // The wait survives a crash.
            worker.abort();
            server.kill();
            server.restart().await;
            begin(&server);
            // Nobody looks after the job before the news arrive.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let history = server.client().task("g", task).await.unwrap().history;
            assert_eq!(history[0].state, AttemptState::Granted);
        }
        assert!(server.client().wake("g", task).await.unwrap());
        for _ in 0..200 {
            if server.client().task("g", task).await.unwrap().state == TaskState::Succeeded {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let done = server.client().task("g", task).await.unwrap();
        let result = done.result.expect("the task has a result");
        assert!(result.parse::<String>().unwrap().starts_with("job-7 by "));
        assert_eq!(done.attempts, 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_server_continues_where_it_stopped() {
    let sink = Sink::start().await;
    let mut server = Server::start(&[("app", &sink.url)]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 4))
        .await
        .unwrap();
    let successes = Arc::new(AtomicU32::new(0));
    let count = successes.clone();
    let executor = Executor::new(server.executor(), "work")
        .concurrency(4)
        .handle_fn("work", move |_| {
            let count = count.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                count.fetch_add(1, Ordering::Relaxed);
                Ok(Success::empty())
            }
        });
    let worker = tokio::spawn(executor.run());
    let client = server.client();
    client
        .submit("g", &wide(300, "work").sink("app"))
        .await
        .unwrap();
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        server.kill_and_restart().await;
    }
    let view = tokio::time::timeout(Duration::from_secs(50), client.wait("g")).await;
    let view = view
        .expect("the graph settles soon after the restart")
        .unwrap();
    assert_eq!(view.tasks.succeeded, 300);
    let events = sink.wait_for(301).await;
    let mut tasks: Vec<_> = events
        .iter()
        .filter_map(|event| event.task.clone())
        .collect();
    tasks.sort_unstable();
    tasks.dedup();
    assert_eq!(tasks.len(), 300, "each outcome arrives");
    // Attempts that were lost with the server run again, but only those.
    assert!(successes.load(Ordering::Relaxed) <= 300 + 4 * 8);
    worker.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attempt_that_is_not_started_goes_to_another_executor() {
    let server = Server::start(&[]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 1))
        .await
        .unwrap();
    let client = server.client();
    client.submit("g", &wide(1, "work")).await.unwrap();
    // This executor claims the attempt and disappears.
    let claimed = server
        .executor()
        .claim("work", 1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(claimed.attempts.len(), 1);
    let nothing = server
        .executor()
        .claim("work", 1, Duration::from_millis(50))
        .await
        .unwrap();
    assert_eq!(nothing.attempts, []);
    let again = server
        .executor()
        .claim("work", 1, Duration::from_secs(30))
        .await
        .unwrap();
    let again = if again.attempts.is_empty() {
        server
            .executor()
            .claim("work", 1, Duration::from_secs(10))
            .await
            .unwrap()
    } else {
        again
    };
    assert_eq!(again.attempts, claimed.attempts);
}

/// Much shorter than the requests wait, but enough for a slow disk.
const AT_ONCE: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread")]
async fn waiting_requests_are_answered_at_once() {
    let server = Server::start(&[]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 1))
        .await
        .unwrap();
    let client = server.client();
    let executor = server.executor();
    let claim = tokio::spawn(async move {
        executor
            .claim("work", 1, Duration::from_secs(20))
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = std::time::Instant::now();
    client.submit("g", &wide(1, "work")).await.unwrap();
    let message = claim.await.unwrap().attempts.remove(0);
    assert!(started.elapsed() < AT_ONCE, "{:?}", started.elapsed());

    let reader = client.clone();
    let events = tokio::spawn(async move {
        reader
            .events("g", 0, Duration::from_secs(20))
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = std::time::Instant::now();
    adder(&server, "work", 1).process(message).await;
    let events = events.await.unwrap();
    assert!(started.elapsed() < AT_ONCE, "{:?}", started.elapsed());
    client
        .ack("g", events.incarnation, events.events[0].seq)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_graph_is_not_listed_while_its_attempts_end() {
    let server = Server::start(&[]).await;
    let pool = Pool::new("work", 1);
    server.admin().configure_pool("work", &pool).await.unwrap();
    let client = server.client();
    let listed = async || -> Vec<String> {
        let list = server.admin().graphs(None).await.unwrap();
        list.graphs.into_iter().map(|entry| entry.graph).collect()
    };
    // The executor does not notice the cancellation before its next heartbeat.
    let (started, mut has_started) = tokio::sync::mpsc::unbounded_channel();
    let executor = Executor::new(server.executor(), "work").handle_fn("work", move |_| {
        started.send(()).unwrap();
        std::future::pending()
    });
    let worker = tokio::spawn(executor.run());
    client.submit("deleted", &wide(1, "work")).await.unwrap();
    has_started.recv().await.unwrap();
    client.submit("kept", &wide(1, "work")).await.unwrap();
    let mut before = listed().await;
    before.sort_unstable();
    assert_eq!(before, ["deleted", "kept"]);
    client.cancel("deleted").await.unwrap();
    client.delete("deleted").await.unwrap();
    assert_eq!(listed().await, ["kept"]);
    // The client repeats a submission that comes too early, and that changes nothing here.
    let graph = wide(2, "work");
    let again = tokio::time::timeout(Duration::from_millis(300), client.submit("deleted", &graph));
    assert!(again.await.is_err());
    assert_eq!(listed().await, ["kept"]);
    worker.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_waits_for_events_notices_every_change() {
    let server = Server::start(&[]).await;
    let pool = Pool::new("work", 1);
    server.admin().configure_pool("work", &pool).await.unwrap();
    let client = server.client();
    let long = Duration::from_secs(25);
    let wait = |id: &'static str, after: i64, time: Duration| {
        let client = client.clone();
        tokio::spawn(async move {
            let started = std::time::Instant::now();
            let result = client.events(id, after, time).await;
            (result, started.elapsed())
        })
    };
    // The graph has one event after it has settled, and none before.
    for id in ["finished", "canceled"] {
        client.submit(id, &wide(1, "work")).await.unwrap();
    }
    let (nothing, time) = wait("canceled", 0, Duration::from_secs(1)).await.unwrap();
    assert_eq!(nothing.unwrap().events.len(), 0);
    assert!((1.0..3.0).contains(&time.as_secs_f64()), "{time:?}");
    let readers = [wait("finished", 0, long), wait("canceled", 0, long)];
    tokio::time::sleep(Duration::from_millis(300)).await;
    client.cancel("canceled").await.unwrap();
    let worker = tokio::spawn(adder(&server, "work", 1).run());
    for reader in readers {
        let (list, time) = reader.await.unwrap();
        assert!(list.unwrap().last_seq > 0);
        assert!(time < Duration::from_secs(10), "{time:?}");
    }
    // A graph that is deleted, and another one that takes its place.
    let known = client.events("canceled", 0, long).await.unwrap().last_seq;
    let readers = [wait("canceled", known, long), wait("canceled", known, long)];
    tokio::time::sleep(Duration::from_millis(300)).await;
    client.delete("canceled").await.unwrap();
    client.submit("canceled", &wide(1, "work")).await.unwrap();
    for reader in readers {
        let (list, time) = reader.await.unwrap();
        // The reader sees either no graph or the first event of the new one.
        match list {
            Ok(list) => assert!(list.last_seq > known),
            Err(error) => assert!(error.is(&ErrorCode::NotFound), "{error}"),
        }
        assert!(time < Duration::from_secs(10), "{time:?}");
    }
    worker.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sink_that_fails_gets_the_events_later() {
    let sink = Sink::start().await;
    sink.fail(3);
    let server = Server::start(&[("app", &sink.url)]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 1))
        .await
        .unwrap();
    let worker = tokio::spawn(adder(&server, "work", 1).run());
    server
        .client()
        .submit("g", &chain(3, "work").sink("app"))
        .await
        .unwrap();
    let events = sink.wait_for(4).await;
    let numbers: Vec<i64> = events.iter().map(|event| event.seq).collect();
    assert_eq!(numbers, [1, 2, 3, 4], "in order, and without gaps");
    worker.abort();
}

/// The address of a sink that accepts connections and never answers.
async fn hanging_sink() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut connections = Vec::new();
        loop {
            connections.push(listener.accept().await.unwrap());
        }
    });
    url
}

#[tokio::test(flavor = "multi_thread")]
async fn sinks_that_hang_do_not_delay_the_others() {
    let sink = Sink::start().await;
    let hanging = hanging_sink().await;
    let names: Vec<String> = (0..5).map(|number| format!("hangs-{number}")).collect();
    let mut sinks: Vec<(&str, &str)> = names.iter().map(|name| (&**name, &*hanging)).collect();
    sinks.push(("app", &sink.url));
    let mut server = Server::start(&sinks).await;
    let client = server.client();
    // An empty graph settles at once and has one event.
    for number in 0..64 {
        for name in &names {
            let graph = Graph::new("o").sink(name);
            let id = format!("{name}-{number}");
            client.submit(&id, &graph).await.unwrap();
        }
    }
    let started = std::time::Instant::now();
    let graph = Graph::new("o").sink("app");
    client.submit("healthy", &graph).await.unwrap();
    sink.wait_for(1).await;
    assert!(started.elapsed() < Duration::from_secs(5));
    // They do not delay the end of the server either.
    let seconds = server.stop().await;
    assert!(seconds < 12.0, "stopping took {seconds} seconds");
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_are_checked() {
    let server = Server::start(&[]).await;
    let client = server.client();
    let unknown = client.submit("g", &wide(1, "missing")).await.unwrap_err();
    assert!(unknown.is(&ErrorCode::UnknownPool), "{unknown}");
    let sink = client
        .submit("g", &wide(0, "work").sink("missing"))
        .await
        .unwrap_err();
    assert!(
        sink.is(&ErrorCode::UnknownSink) || sink.is(&ErrorCode::InvalidGraph),
        "{sink}"
    );
    // The engine does not look for thousands of pools.
    let pools = (0..33).map(|number| Task::new(format!("t-{number}"), "k", format!("p-{number}")));
    let pools = pools.fold(Graph::new("o"), Graph::task);
    let pools = client.submit("g", &pools).await.unwrap_err();
    assert!(pools.is(&ErrorCode::InvalidGraph), "{pools}");
    let scope = client.pools(None).await.unwrap_err();
    assert!(scope.is(&ErrorCode::Forbidden), "{scope}");
    let token = stepwell::Client::new(&server.address, "swt_wrong").unwrap();
    assert!(
        token
            .info()
            .await
            .unwrap_err()
            .is(&ErrorCode::Unauthenticated)
    );
    assert_eq!(client.info().await.unwrap().host, "server");

    server
        .admin()
        .configure_pool("work", &Pool::new("work", 1))
        .await
        .unwrap();
    let cycle = Graph::new("o")
        .task(Task::new("a", "k", "work").after("b"))
        .task(Task::new("b", "k", "work").after("a"));
    assert!(
        client
            .submit("g", &cycle)
            .await
            .unwrap_err()
            .is(&ErrorCode::InvalidGraph)
    );
    assert_eq!(
        server.data_files("graphs"),
        0,
        "a refused graph leaves no file"
    );
    let error = client.graph("g").await.unwrap_err();
    assert!(error.is(&ErrorCode::NotFound));
    // The list shows a graph as soon as its submission is confirmed, and never a refused one.
    client.submit("h", &wide(1, "work")).await.unwrap();
    let list = server.admin().graphs(None).await.unwrap().graphs;
    let list: Vec<&str> = list.iter().map(|entry| entry.graph.as_str()).collect();
    assert_eq!(list, ["h"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_server_reports_its_state_and_stops_gracefully() {
    let mut server = Server::start(&[]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 2))
        .await
        .unwrap();
    let started = Arc::new(AtomicU32::new(0));
    let count = started.clone();
    let slow = Executor::new(server.executor(), "work")
        .concurrency(2)
        .handle_fn("work", move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            async { Err(Failure::transient("too slow")) }
        });
    let worker = tokio::spawn(slow.run());
    server.client().submit("g", &wide(2, "work")).await.unwrap();
    while started.load(Ordering::Relaxed) < 2 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(server.admin_get("/healthz").await.0, 200);
    assert_eq!(server.admin_get("/readyz").await.0, 200);
    let names = [
        "stepwell_requests_total{",
        "stepwell_pool_capacity{",
        "stepwell_attempts_total{",
    ];
    let mut metrics = String::new();
    for _ in 0..200 {
        metrics = server.admin_get("/metrics").await.1;
        if names.iter().all(|name| metrics.contains(name)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for name in names {
        assert!(metrics.contains(name), "{name} is missing in\n{metrics}");
    }
    let claim = {
        let executor = server.executor();
        tokio::spawn(async move { executor.claim("other", 1, Duration::from_secs(30)).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let seconds = server.stop().await;
    assert!(seconds < 9.0, "stopping took {seconds} seconds");
    assert!(
        claim.await.unwrap().unwrap().attempts.is_empty(),
        "waiting requests get an answer"
    );
    worker.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restored_backup_works_after_the_command_recover() {
    let mut server = Server::start(&[]).await;
    if server.is_shared() {
        // The backup of a shared database belongs to its operator.
        return;
    }
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 4))
        .await
        .unwrap();
    let client = server.client();
    client.submit("g", &wide(20, "work")).await.unwrap();
    let claimed = server
        .executor()
        .claim("work", 4, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(claimed.attempts.len(), 4);
    let before = client.graph("g").await.unwrap().incarnation;
    server.kill();
    let backup = server.copy_data("backup");

    // The graph finishes, and then the computer is replaced and the backup restored.
    server.restart().await;
    let worker = tokio::spawn(adder(&server, "work", 4).run());
    assert_eq!(client.wait("g").await.unwrap().tasks.succeeded, 20);
    worker.abort();
    server.kill();
    server.restore_data(&backup);
    let output = server.command(&["recover"]);
    assert!(output.contains("1 graphs and 1 pools"), "{output}");

    server.restart().await;
    let late = adder(&server, "work", 1)
        .process(claimed.attempts[0].clone())
        .await;
    assert_eq!(
        late,
        stepwell::Processed::Skipped,
        "a token from before the restore is invalid"
    );
    let worker = tokio::spawn(adder(&server, "work", 4).run());
    let view = client.wait("g").await.unwrap();
    assert_eq!(view.tasks.succeeded, 20);
    assert!(view.incarnation > before);
    let detail = client.task("g", "t-0").await.unwrap();
    assert_eq!(
        detail.tries, 0,
        "the loss of an attempt does not count as a try"
    );
    worker.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_configuration_can_change_while_the_server_runs() {
    let sink = Sink::start().await;
    let server = Server::start(&[]).await;
    server
        .admin()
        .configure_pool("work", &Pool::new("work", 1))
        .await
        .unwrap();
    let graph = wide(1, "work").sink("late");
    let refused = server.client().submit("g", &graph).await.unwrap_err();
    assert!(refused.is(&ErrorCode::UnknownSink), "{refused}");

    server.add_sink("late", &sink.url);
    server.reload();
    let mut applied = server.client().submit("g", &graph).await;
    for _ in 0..100 {
        if applied.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        applied = server.client().submit("g", &graph).await;
    }
    assert_eq!(applied.unwrap().revision, 1);

    // A mistake does not stop the server.
    server.append_config("nonsense");
    server.reload();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(server.client().graph("g").await.unwrap().revision, 1);
    assert!(server.log().contains("the old configuration stays in use"));
}

#[tokio::test(flavor = "multi_thread")]
async fn only_one_server_uses_a_directory() {
    let server = Server::start(&[]).await;
    if server.is_shared() {
        return;
    }
    let output = server.command(&["check"]);
    assert!(output.contains("The configuration is valid"), "{output}");
    let output = server.command(&["recover"]);
    assert!(
        output.contains("another server uses the directory"),
        "{output}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn several_servers_share_a_database() {
    let sink = Sink::start().await;
    let mut first = Server::start(&[("app", &sink.url)]).await;
    if !first.is_shared() {
        return;
    }
    let second = first.start_another().await;
    // Attempts whose answer is lost with the first server run again after a short lease.
    let pool = Pool::new("work", 16).max_attempt(Duration::from_secs(60));
    first.admin().configure_pool("work", &pool).await.unwrap();
    let workers = [&first, &second].map(|server| tokio::spawn(adder(server, "work", 8).run()));
    for number in 0..10 {
        let client = if number % 2 == 0 {
            first.client()
        } else {
            second.client()
        };
        client
            .submit(&format!("g-{number}"), &wide(50, "work").sink("app"))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    first.kill();
    for number in 0..10 {
        let view = second.client().wait(&format!("g-{number}")).await.unwrap();
        assert_eq!(view.tasks.succeeded, 50);
    }
    // The other server delivers what the first one was sending.
    let events = sink.wait_for(510).await;
    assert!(events.len() >= 510);
    workers.iter().for_each(tokio::task::JoinHandle::abort);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_waits_for_its_database() {
    let mut server = Server::start(&[]).await;
    if !server.is_shared() {
        return;
    }
    server.kill();
    server.restart_before_its_database().await;
    server.admin().pools(None).await.unwrap();
}
