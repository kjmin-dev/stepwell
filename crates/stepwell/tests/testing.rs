//! Tests of the SDK against the engine in memory.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use stepwell::testing::{Engine, Local, with_time};
use stepwell::{
    Attempt, AttemptState, ErrorCode, EventKey, EventKind, Executor, Failure, Graph, GraphStatus,
    Handler, Json, KnownResult, Pool, PoolState, Processed, Success, Task, TaskFilter, TaskState,
};

fn two_pages() -> Graph {
    Graph::new("user-42")
        .sink("app")
        .task(Task::new("page-1", "render", "work").payload(&1).unwrap())
        .task(Task::new("page-2", "render", "work").payload(&2).unwrap())
        .task(
            Task::new("book", "bind", "work")
                .after("page-1")
                .after("page-2"),
        )
}

fn engine() -> Engine {
    Engine::new()
        .pool("work", &Pool::new("work", 2))
        .sink("app")
}

fn binder(engine: &Engine) -> Executor<Local> {
    Executor::new(engine.client(), "work")
        .handle_fn("render", async |attempt: Attempt| {
            let page: u32 = attempt.payload()?;
            Success::json(&format!("page {page}"))
        })
        .handle_fn("bind", async |attempt: Attempt| {
            let first: String = attempt.input("page-1").await?;
            let pages = attempt.inputs().await?.len();
            Success::json(&format!("{first} of {pages}"))
        })
}

#[tokio::test]
async fn a_graph_runs_to_its_end() {
    let engine = engine();
    let client = engine.client();
    let applied = client.submit("a/b?c", &two_pages()).await;
    assert!(applied.is_err(), "the characters of a name are limited");
    let applied = client.submit("book-9", &two_pages()).await.unwrap();
    assert_eq!((applied.revision, applied.replayed), (1, false));
    assert!(
        client
            .submit("book-9", &two_pages())
            .await
            .unwrap()
            .replayed
    );
    assert!(engine.run_until_settled(&binder(&engine)).await);

    let view = client.graph("book-9").await.unwrap();
    assert_eq!(
        (view.state, view.tasks.succeeded),
        (GraphStatus::Settled, 3)
    );
    let book = client.task("book-9", "book").await.unwrap();
    assert_eq!(
        book.result.unwrap().parse::<String>().unwrap(),
        "page 1 of 2"
    );
    let page = TaskFilter::new().limit(2);
    let list = client.tasks("book-9", &page).await.unwrap();
    assert_eq!(list.tasks.len(), 2);
    let rest = TaskFilter::new().after(list.next.unwrap());
    assert_eq!(
        client.tasks("book-9", &rest).await.unwrap().tasks[0].key,
        "book"
    );

    let mut keys = Vec::new();
    for batch in engine.delivered() {
        keys.extend(
            batch
                .events
                .iter()
                .filter_map(|event| EventKey::of(&batch.graph, event)),
        );
    }
    let keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
    assert_eq!(
        keys,
        ["book-9|page-1|1", "book-9|page-2|1", "book-9|book|1"]
    );

    client.delete("book-9").await.unwrap();
    client.delete("book-9").await.unwrap();
    assert!(
        client
            .graph("book-9")
            .await
            .unwrap_err()
            .is(&ErrorCode::NotFound)
    );
}

#[tokio::test]
async fn an_amendment_runs_only_what_has_changed() {
    let engine = engine();
    let client = engine.client();
    let revision = client.submit("g", &two_pages()).await.unwrap().revision;
    engine.run_until_settled(&binder(&engine)).await;
    let page = Task::new("page-1", "render", "work").payload(&7).unwrap();
    let applied = client.amend("g", revision).put(page).send().await.unwrap();
    assert_eq!(applied.revision, 2);
    engine.run_until_settled(&binder(&engine)).await;
    let generation = async |key| client.task("g", key).await.unwrap().generation;
    assert_eq!(generation("page-1").await, 2);
    assert_eq!(generation("page-2").await, 1);
    assert_eq!(generation("book").await, 2);
    let conflict = client
        .amend("g", revision)
        .rerun("book")
        .send()
        .await
        .unwrap_err();
    assert!(conflict.is(&ErrorCode::RevisionConflict), "{conflict}");
}

#[tokio::test]
async fn a_new_graph_continues_with_the_results_of_a_deleted_one() {
    let first = engine();
    first.client().submit("g", &two_pages()).await.unwrap();
    first.run_until_settled(&binder(&first)).await;
    // An application stores the results as JSON next to the keys of their tasks.
    let results: Vec<(String, String)> = first
        .delivered()
        .iter()
        .flat_map(|batch| &batch.events)
        .filter_map(|event| {
            let result = serde_json::to_string(&KnownResult::of(event)?).unwrap();
            Some((event.task.clone()?, result))
        })
        .collect();
    assert_eq!(results.len(), 3);
    let known = |key: &str| -> KnownResult {
        let (_, result) = results.iter().find(|(task, _)| task == key).unwrap();
        serde_json::from_str(result).unwrap()
    };
    let graph = |second: u32| {
        let page = |key, number: u32| Task::new(key, "render", "work").payload(&number).unwrap();
        let book = Task::new("book", "bind", "work")
            .after("page-1")
            .after("page-2");
        Graph::new("user-42")
            .sink("app")
            .retain_until_deleted()
            .task(page("page-1", 1).known(known("page-1")))
            .task(page("page-2", second).known(known("page-2")))
            .task(book.known(known("book")))
    };

    // Another engine that knows nothing of the first graph. Nothing runs, so it needs no executor.
    let second = engine();
    let client = second.client();
    client.submit("same", &graph(2)).await.unwrap();
    let nobody: [Executor<Local>; 0] = [];
    assert!(second.run_until_settled(nobody).await);
    assert!(client.submit("same", &graph(2)).await.unwrap().replayed);
    let book = client.task("same", "book").await.unwrap();
    assert_eq!((book.state, book.attempts), (TaskState::Succeeded, 0));
    assert_eq!(
        book.result.unwrap().parse::<String>().unwrap(),
        "page 1 of 2"
    );
    assert_eq!(book.inputs_hash, Some(known("book").inputs_hash));

    // One page has changed, so this page and the book run.
    client.submit("changed", &graph(7)).await.unwrap();
    assert!(second.run_until_settled(&binder(&second)).await);
    let attempts = async |key| client.task("changed", key).await.unwrap().attempts;
    assert_eq!(attempts("page-1").await, 0);
    assert_eq!(attempts("page-2").await, 1);
    assert_eq!(attempts("book").await, 1);
}

#[tokio::test]
async fn failures_are_repeated_without_waiting_in_the_test() {
    let engine = engine();
    let count = Arc::new(AtomicU32::new(0));
    let runs = count.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("flaky", move |attempt| {
        let runs = runs.clone();
        async move {
            assert_eq!(attempt.tries(), runs.fetch_add(1, Ordering::Relaxed));
            match attempt.tries() {
                0 => Err(Failure::transient("a broken connection")),
                1 => panic!("a mistake in the handler"),
                2 => "x"
                    .parse::<u32>()
                    .map(|_| Success::empty())
                    .map_err(Failure::from),
                _ if attempt.is_last_try() => Err(Failure::permanent("over")),
                _ => Ok(Success::empty()),
            }
        }
    });
    let graph = Graph::new("o").task(Task::new("t", "flaky", "work"));
    engine.client().submit("g", &graph).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    assert_eq!(engine.state("g", "t"), Some(TaskState::Succeeded));
    assert_eq!(count.load(Ordering::Relaxed), 4);
}

/// Waits until it is canceled.
struct Endless(Arc<AtomicU32>);

impl Handler for Endless {
    async fn run(&self, attempt: &Attempt) -> Result<Success, Failure> {
        attempt
            .until_canceled(std::future::pending::<()>())
            .await
            .inspect_err(|_| {
                self.0.fetch_add(1, Ordering::Relaxed);
            })?;
        Ok(Success::empty())
    }
}

#[tokio::test]
async fn canceling_a_graph_stops_its_handlers() {
    let engine = engine();
    let client = engine.client();
    let canceled = Arc::new(AtomicU32::new(0));
    let executor =
        Executor::new(engine.client(), "work").handle("endless", Endless(canceled.clone()));
    let graph = Graph::new("o").task(Task::new("t", "endless", "work"));
    client.submit("g", &graph).await.unwrap();
    let test = async {
        while engine.state("g", "t") != Some(TaskState::Running) {
            tokio::task::yield_now().await;
        }
        // Heartbeats keep the attempt alive for longer than its lease.
        for _ in 0..20 {
            engine.advance(Duration::from_secs(10));
            tokio::task::yield_now().await;
        }
        assert_eq!(engine.state("g", "t"), Some(TaskState::Running));
        assert_eq!(client.task("g", "t").await.unwrap().attempts, 1);
        client.cancel("g").await.unwrap();
        // The next heartbeat tells the executor. Long attempts send one every minute.
        engine.advance(Duration::from_secs(60));
    };
    tokio::join!(engine.run_until_settled(&executor), test);
    assert_eq!(canceled.load(Ordering::Relaxed), 1);
    assert_eq!(engine.state("g", "t"), Some(TaskState::Canceled));
}

#[tokio::test]
async fn requests_are_repeated_until_the_engine_answers() {
    let engine = engine();
    engine.set_reachable(false);
    let client = engine.client();
    let graph = two_pages();
    let submit = client.submit("g", &graph);
    let reconnect = async {
        tokio::task::yield_now().await;
        engine.set_reachable(true);
    };
    let (applied, ()) = tokio::join!(with_time(&engine, submit), reconnect);
    assert_eq!(applied.unwrap().revision, 1);

    engine.set_reachable(false);
    let error = with_time(&engine, client.graph("g")).await.unwrap_err();
    assert!(error.is_retryable(), "{error}");
}

#[tokio::test]
async fn an_operator_error_stops_the_pool_until_it_is_resumed() {
    let engine = engine();
    let client = engine.client();
    client
        .configure_pool("work", &Pool::new("work", 1).reserve(0, 0))
        .await
        .unwrap_err();
    let expired = Arc::new(AtomicU32::new(1));
    let state = expired.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("call", move |_| {
        let state = state.clone();
        async move {
            match state.load(Ordering::Relaxed) {
                0 => Ok(Success::empty()),
                _ => Err(Failure::from_status(401, "expired credentials")),
            }
        }
    });
    let graph = Graph::new("o").task(Task::new("t", "call", "work"));
    client.submit("g", &graph).await.unwrap();
    assert!(
        !engine.run_until_settled(&executor).await,
        "a stopped pool needs an operator"
    );
    assert_eq!(client.pool("work").await.unwrap().state, PoolState::Stopped);
    expired.store(0, Ordering::Relaxed);
    client.resume_pool("work").await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    assert_eq!(client.task("g", "t").await.unwrap().tries, 0);
}

#[tokio::test]
async fn events_can_be_read_without_a_sink() {
    let engine = Engine::new().pool("work", &Pool::new("work", 2));
    let client = engine.client();
    let graph = Graph::new("o").task(Task::new("page-1", "render", "work").payload(&1).unwrap());
    client.submit("g", &graph).await.unwrap();
    let mut reader = client.read_events("g");
    let executor = binder(&engine);
    let read = async {
        let events = reader.next().await.unwrap();
        reader.ack().await.unwrap();
        events
    };
    let (events, _) = tokio::join!(read, engine.run_until_settled(&executor));
    assert_eq!(events[0].task.as_deref(), Some("page-1"));
}

#[tokio::test]
async fn a_result_can_be_null() {
    let engine = engine();
    let executor = Executor::new(engine.client(), "work")
        .handle_fn("first", async |_| Ok(Success::empty()))
        .handle_fn("second", async |attempt: Attempt| {
            let nothing: Option<u32> = attempt.input("a").await?;
            Success::json(&nothing.is_none())
        });
    let graph = Graph::new("o").sink("app");
    let graph = graph.task(Task::new("a", "first", "work"));
    let graph = graph.task(Task::new("b", "second", "work").after("a"));
    engine.client().submit("g", &graph).await.unwrap();
    engine.run_until_settled(&executor).await;
    assert_eq!(engine.state("g", "b"), Some(TaskState::Succeeded));
    let events: Vec<_> = engine
        .delivered()
        .into_iter()
        .flat_map(|batch| batch.events)
        .collect();
    assert!(events.iter().any(|event| matches!(
        event.kind(),
        EventKind::Succeeded { task: "a", result, .. } if *result == Json::null()
    )));
}

#[tokio::test]
async fn a_handler_can_ask_whether_its_attempt_is_over() {
    let engine = engine();
    let client = engine.client();
    let seen = Arc::new(AtomicU32::new(0));
    let counter = seen.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("loop", move |attempt| {
        let counter = counter.clone();
        async move {
            while !Attempt::is_canceled(&attempt) {
                tokio::task::yield_now().await;
            }
            counter.fetch_add(1, Ordering::Relaxed);
            Ok(Success::empty())
        }
    });
    let graph = Graph::new("o").task(Task::new("t", "loop", "work"));
    client.submit("g", &graph).await.unwrap();
    let message = client
        .claim("work", 1, Duration::ZERO)
        .await
        .unwrap()
        .attempts
        .remove(0);
    let test = async {
        while engine.state("g", "t") != Some(TaskState::Running) {
            tokio::task::yield_now().await;
        }
        client.cancel("g").await.unwrap();
        for _ in 0..130 {
            engine.advance(Duration::from_millis(500));
            tokio::task::yield_now().await;
        }
    };
    tokio::join!(executor.process(message), test);
    assert_eq!(seen.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_panic_outside_of_the_future_is_a_failure() {
    let engine = engine();
    let client = engine.client();
    let executor = Executor::new(engine.client(), "work").handle_fn("panic", |attempt: Attempt| {
        assert!(attempt.number() == 0, "this is a test");
        std::future::ready(Ok(Success::empty()))
    });
    let graph = Graph::new("o").task(Task::new("t", "panic", "work"));
    client.submit("g", &graph).await.unwrap();
    let message = client
        .claim("work", 1, Duration::ZERO)
        .await
        .unwrap()
        .attempts
        .remove(0);
    let processed = executor.process(message).await;
    assert_eq!(processed, Processed::Reported { accepted: true });
    assert_eq!(engine.state("g", "t"), Some(TaskState::RetryWait));
}

/// Counts handlers that run at the same time.
struct Running(Arc<AtomicU32>);

impl Running {
    fn new(now: &Arc<AtomicU32>, highest: &AtomicU32) -> Self {
        highest.fetch_max(now.fetch_add(1, Ordering::Relaxed) + 1, Ordering::Relaxed);
        Self(now.clone())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn a_handler_ends_before_its_slot_is_free() {
    let engine = Engine::new();
    let client = engine.client();
    let pool = Pool::new("work", 1).max_attempt(Duration::from_secs(10));
    client.configure_pool("work", &pool).await.unwrap();
    let (now, highest) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let measured = highest.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("endless", move |_| {
        let running = Running::new(&now, &highest);
        async move {
            let _running = running;
            std::future::pending().await
        }
    });
    let graph = Graph::new("o")
        .task(Task::new("a", "endless", "work"))
        .task(Task::new("b", "endless", "work"));
    client.submit("g", &graph).await.unwrap();
    let mut claimed = 0;
    let local = tokio::task::LocalSet::new();
    let test = async {
        for _ in 0..300 {
            let list = client.claim("work", 10, Duration::ZERO).await.unwrap();
            for message in list.attempts {
                claimed += 1;
                let executor = executor.clone();
                tokio::task::spawn_local(async move { executor.process(message).await });
            }
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            engine.advance(Duration::from_millis(100));
        }
    };
    local.run_until(test).await;
    assert!(claimed >= 3, "{claimed}");
    assert_eq!(measured.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn several_pools_and_executors_work_together() {
    let engine = Engine::new()
        .pool("render", &Pool::new("workers", 4))
        .pool("cpu", &Pool::new("workers", 1))
        .pool("gpu", &Pool::new("gpu-workers", 1));
    let answer = async |attempt: Attempt| Success::json(attempt.task());
    let executors = ["workers", "gpu-workers"]
        .map(|route| Executor::new(engine.client(), route).handle_fn("work", answer));
    let graph = Graph::new("o")
        .task(Task::new("a", "work", "render"))
        .task(Task::new("b", "work", "gpu").after("a"))
        .task(Task::new("c", "work", "cpu").after("b"));
    engine.client().submit("g", &graph).await.unwrap();
    assert!(engine.run_until_settled(executors).await);
    assert_eq!(engine.state("g", "c"), Some(TaskState::Succeeded));
}

#[tokio::test]
#[should_panic(expected = "no executor works on the route")]
async fn a_route_without_an_executor_is_reported() {
    let engine = Engine::new().pool("work", &Pool::new("other", 1));
    let executor = Executor::new(engine.client(), "work");
    let graph = Graph::new("o").task(Task::new("a", "work", "work"));
    engine.client().submit("g", &graph).await.unwrap();
    engine.run_until_settled(&executor).await;
}

#[tokio::test]
async fn a_second_owner_starts_at_once_if_owners_have_a_limit() {
    let engine = Engine::new().pool("work", &Pool::new("work", 10).max_per_owner(8));
    let client = engine.client();
    let executor = Executor::new(engine.client(), "work")
        .handle_fn("long", async |_| std::future::pending().await)
        .handle_fn("short", async |_| Ok(Success::empty()));
    let tasks = (0..100).map(|number| Task::new(format!("t-{number}"), "long", "work"));
    let first = Graph::new("first").tasks(tasks);
    let second = Graph::new("second").task(Task::new("t", "short", "work"));
    let local = tokio::task::LocalSet::new();
    let run = async || {
        let list = client.claim("work", 100, Duration::ZERO).await.unwrap();
        let count = list.attempts.len();
        for message in list.attempts {
            let executor = executor.clone();
            tokio::task::spawn_local(async move { executor.process(message).await });
        }
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        count
    };
    let test = async {
        client.submit("a", &first).await.unwrap();
        assert_eq!(run().await, 8);
        client.submit("b", &second).await.unwrap();
        assert_eq!(run().await, 1);
    };
    local.run_until(test).await;
    // The clock has not moved.
    assert_eq!(engine.state("b", "t"), Some(TaskState::Succeeded));
    assert_eq!(client.pool("work").await.unwrap().used, 8);
}

#[tokio::test]
async fn new_settings_replace_the_limit_of_an_owner() {
    let engine = Engine::new();
    let client = engine.client();
    let limited = Pool::new("work", 4).max_per_owner(9);
    let pool = client.configure_pool("work", &limited).await.unwrap();
    assert_eq!(pool.max_per_owner, Some(9));
    assert_eq!(client.pool("work").await.unwrap(), pool);
    let invalid = limited.max_per_owner(0);
    let error = client.configure_pool("work", &invalid).await.unwrap_err();
    assert!(error.is(&ErrorCode::InvalidRequest));
    let pool = client.configure_pool("work", &Pool::new("work", 4)).await;
    assert_eq!(pool.unwrap().max_per_owner, None);
}

#[tokio::test]
async fn a_pool_with_a_rate_starts_a_few_attempts_per_period() {
    let period = Duration::from_secs(60);
    let engine = Engine::new().pool("work", &Pool::new("work", 100).rate(3, period));
    let client = engine.client();
    let executor =
        Executor::new(engine.client(), "work").handle_fn("short", async |_| Ok(Success::empty()));
    let tasks = (0..10).map(|number| Task::new(format!("t-{number}"), "short", "work"));
    let graph = Graph::new("o").tasks(tasks);
    client.submit("g", &graph).await.unwrap();
    let rate = async || client.pool("work").await.unwrap().rate.unwrap();
    assert_eq!((rate().await.slots, rate().await.used), (3, 3));
    engine.run_until_settled(&executor).await;
    // Three at once, and then three in each of three further periods.
    let status = client.graph("g").await.unwrap();
    let took = status.settled_at.unwrap() - status.created_at;
    assert!((3 * 60_000..4 * 60_000).contains(&took), "{took} ms");
    let info = client.info().await.unwrap();
    assert!(info.features.iter().any(|feature| feature == "pool_rate"));
    let invalid = Pool::new("work", 4).rate(0, period);
    let error = client.configure_pool("work", &invalid).await.unwrap_err();
    assert!(error.is(&ErrorCode::InvalidRequest));
}

#[tokio::test]
async fn a_task_can_start_some_time_after_its_dependencies() {
    let day = Duration::from_hours(24);
    let engine = Engine::new().pool("work", &Pool::new("work", 1));
    let client = engine.client();
    let executor =
        Executor::new(engine.client(), "work").handle_fn("send", async |_| Ok(Success::empty()));
    let graph = Graph::new("o")
        .task(Task::new("invoice", "send", "work"))
        .task(
            Task::new("reminder", "send", "work")
                .after("invoice")
                .delay(day),
        );
    client.submit("g", &graph).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    let status = client.graph("g").await.unwrap();
    let took = status.settled_at.unwrap() - status.created_at;
    assert!((86_400_000..86_401_000).contains(&took), "{took} ms");
    let task = client.task("g", "reminder").await.unwrap();
    assert_eq!(task.delay_ms, Some(86_400_000));
    let events = client.events("g", 0, Duration::ZERO).await.unwrap().events;
    let timing = events.iter().find_map(|event| match event.kind() {
        EventKind::Succeeded {
            task: "reminder",
            timing,
            ..
        } => timing,
        _ => None,
    });
    assert_eq!(
        timing.unwrap().wait_ms,
        0,
        "the delay does not count as waiting"
    );
}

/// A service that works on jobs for ten minutes and counts how many run at the same time.
#[derive(Default)]
struct Outside {
    jobs: Vec<(Duration, bool)>,
    most: usize,
}

#[tokio::test]
async fn jobs_outside_need_no_executor_that_waits() {
    let engine = Engine::new().pool("gpu", &Pool::new("work", 2).max_attempt(hours(1)));
    let outside = Arc::new(Mutex::new(Outside::default()));
    let service = outside.clone();
    let looks = Arc::new(AtomicU32::new(0));
    let counted = looks.clone();
    let executor =
        Executor::new(engine.client(), "work").handle_fn("train", move |attempt: Attempt| {
            let (service, looks) = (service.clone(), counted.clone());
            async move {
                looks.fetch_add(1, Ordering::Relaxed);
                let Some(job) = attempt.checkpoint::<usize>()? else {
                    let job = {
                        let mut outside = service.lock().unwrap();
                        outside.jobs.push((Duration::ZERO, false));
                        let running = outside.jobs.iter().filter(|(_, done)| !done).count();
                        outside.most = outside.most.max(running);
                        outside.jobs.len() - 1
                    };
                    attempt.save_checkpoint(&job).await?;
                    return Err(Failure::waiting(Duration::from_mins(5)));
                };
                let mut outside = service.lock().unwrap();
                outside.jobs[job].0 += Duration::from_mins(5);
                if outside.jobs[job].0 < Duration::from_mins(10) {
                    return Err(Failure::waiting(Duration::from_mins(5)));
                }
                outside.jobs[job].1 = true;
                Success::json(&job)
            }
        });
    let tasks = (0..6).map(|no| Task::new(format!("t-{no}"), "train", "gpu"));
    let client = engine.client();
    client
        .submit("g", &Graph::new("o").tasks(tasks))
        .await
        .unwrap();
    assert!(engine.run_until_settled(&executor).await);
    {
        let outside = outside.lock().unwrap();
        assert_eq!(
            (outside.jobs.len(), outside.most),
            (6, 2),
            "each job ran once"
        );
    }
    assert_eq!(looks.load(Ordering::Relaxed), 18);
    let task = client.task("g", "t-0").await.unwrap();
    assert_eq!(
        (task.state, task.attempts, task.tries),
        (TaskState::Succeeded, 1, 0)
    );
    let states: Vec<_> = task.history.iter().map(|attempt| attempt.state).collect();
    assert_eq!(
        states,
        [
            AttemptState::Succeeded,
            AttemptState::Waited,
            AttemptState::Waited
        ]
    );
    assert!(!client.wake("g", "t-0").await.unwrap());
}

fn hours(hours: u64) -> Duration {
    Duration::from_hours(hours)
}
