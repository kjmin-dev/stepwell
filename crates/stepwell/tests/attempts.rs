//! Tests of the SDK for what one attempt leaves to the next one.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use stepwell::testing::Engine;
use stepwell::{Attempt, Executor, Failure, Graph, Pool, Success, Task, TaskState};

fn engine() -> Engine {
    Engine::new().pool("work", &Pool::new("work", 2))
}

/// Lets handlers and the clock take turns.
async fn pass(engine: &Engine, seconds: u32) {
    for _ in 0..seconds {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        engine.advance(Duration::from_secs(1));
    }
}

#[tokio::test]
async fn replacing_executors_costs_no_tries() {
    let engine = engine();
    let task = Task::new("film", "render", "work").max_tries(1);
    let graph = Graph::new("user-42").task(task);
    engine.client().submit("g", &graph).await.unwrap();
    for _ in 0..6 {
        let executor = Executor::new(engine.client(), "work")
            .shutdown_time(Duration::ZERO)
            .handle_fn("render", async |attempt: Attempt| {
                attempt.until_canceled(std::future::pending::<()>()).await?;
                Ok(Success::empty())
            });
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let running = tokio::spawn(executor.run_until(async {
            let _ = stopped.await;
        }));
        pass(&engine, 30).await;
        assert_eq!(engine.state("g", "film"), Some(TaskState::Running));
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
    }
    let task = engine.client().task("g", "film").await.unwrap();
    assert_eq!((task.tries, task.attempts), (0, 6));
    // The next executor can go on at once.
    assert_eq!(task.state, TaskState::Granted);
    let classes = task.history[1..]
        .iter()
        .map(|attempt| attempt.error_class.as_deref());
    assert_eq!(classes.collect::<Vec<_>>(), [Some("interrupted"); 6]);
}

#[tokio::test]
async fn a_request_that_never_works_is_not_repeated_without_end() {
    let engine = engine();
    let calls = Arc::new(AtomicU32::new(0));
    let counted = calls.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("render", move |_| {
        counted.fetch_add(1, Ordering::Relaxed);
        std::future::ready(Err(Failure::from_status(504, "no answer")))
    });
    let task = |key: &str| Task::new(key, "render", "work");
    let graph = Graph::new("user-42")
        .task(task("default"))
        .task(task("cheap").max_attempts(4));
    engine.client().submit("g", &graph).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    assert_eq!(calls.load(Ordering::Relaxed), 54);
    let cheap = engine.client().task("g", "cheap").await.unwrap();
    assert_eq!((cheap.attempts, cheap.max_attempts), (4, 4));
    let error = cheap.error.unwrap();
    assert_eq!(error.class, "unavailable");
    assert!(error.message.contains("HTTP 504"), "{}", error.message);
}

#[tokio::test]
async fn an_attempt_that_takes_too_long_says_so() {
    let limit = Duration::from_mins(2);
    let engine = Engine::new().pool("work", &Pool::new("work", 1).max_attempt(limit));
    let task = Task::new("film", "render", "work").max_tries(1);
    let graph = Graph::new("user-42").task(task);
    engine.client().submit("g", &graph).await.unwrap();
    let executor =
        Executor::new(engine.client(), "work").handle_fn("render", async |attempt: Attempt| {
            attempt.until_canceled(std::future::pending::<()>()).await?;
            Ok(Success::empty())
        });
    let running = tokio::spawn(executor.run());
    pass(&engine, 130).await;
    let task = engine.client().task("g", "film").await.unwrap();
    assert_eq!(task.state, TaskState::Failed);
    assert_eq!(task.error.unwrap().class, "timeout");
    running.abort();
}

#[tokio::test]
async fn a_retry_has_the_same_idempotency_key_and_a_new_generation_another_one() {
    let engine = engine();
    let keys = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = keys.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("render", move |attempt| {
        let attempt: Attempt = attempt;
        let mut keys = seen.lock().unwrap();
        keys.push(attempt.idempotency_key());
        std::future::ready(if attempt.tries() < 2 {
            Err(Failure::transient("the answer was lost"))
        } else {
            Ok(Success::empty())
        })
    });
    let graph = |owner: &str| {
        let task = |key: &str| Task::new(key, "render", "work");
        Graph::new(owner).task(task("a"))
    };
    let client = engine.client();
    client.submit("g", &graph("user-42")).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    client.amend("g", 1).rerun("a").send().await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    // Another graph with the same ID.
    client.delete("g").await.unwrap();
    engine.advance(Duration::from_mins(1));
    client.submit("g", &graph("user-42")).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    let keys = keys.lock().unwrap();
    assert_eq!(keys.len(), 9);
    for generation in keys.chunks(3) {
        assert!(generation.iter().all(|key| *key == generation[0]));
    }
    assert!(keys[0] != keys[3] && keys[3] != keys[6] && keys[0] != keys[6]);
}

#[tokio::test]
async fn the_next_attempt_continues_where_the_last_one_stopped() {
    let engine = engine();
    let orders = Arc::new(AtomicU32::new(0));
    let counted = orders.clone();
    let executor = Executor::new(engine.client(), "work").handle_fn("render", move |attempt| {
        let (attempt, orders): (Attempt, _) = (attempt, counted.clone());
        async move {
            // Orders an expensive job at another service only once.
            let job = if let Some(job) = attempt.checkpoint::<String>()? {
                job
            } else {
                let job = format!("job-{}", orders.fetch_add(1, Ordering::Relaxed));
                attempt.save_checkpoint(&job).await?;
                // Nothing has changed, so nothing is sent.
                attempt.save_checkpoint(&job).await?;
                job
            };
            if attempt.tries() < 2 {
                return Err(Failure::transient("the connection broke while waiting"));
            }
            Success::json(&job)
        }
    });
    let graph = Graph::new("user-42").task(Task::new("film", "render", "work"));
    let client = engine.client();
    client.submit("g", &graph).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    let task = client.task("g", "film").await.unwrap();
    assert_eq!((task.tries, orders.load(Ordering::Relaxed)), (2, 1));
    assert_eq!(task.result.unwrap().parse::<String>().unwrap(), "job-0");
    // Another generation starts from the beginning.
    client.amend("g", 1).rerun("film").send().await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    assert_eq!(orders.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn a_checkpoint_has_a_limit() {
    let engine = engine();
    let executor =
        Executor::new(engine.client(), "work").handle_fn("render", async |attempt: Attempt| {
            attempt.save_checkpoint(&"x".repeat(16 * 1024)).await?;
            Ok(Success::empty())
        });
    let graph = Graph::new("user-42").task(Task::new("film", "render", "work"));
    engine.client().submit("g", &graph).await.unwrap();
    assert!(engine.run_until_settled(&executor).await);
    let task = engine.client().task("g", "film").await.unwrap();
    assert_eq!(task.error.unwrap().class, "permanent");
}
