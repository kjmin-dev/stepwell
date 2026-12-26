//! Runs a large graph while everything around it breaks: servers are killed, connections to the
//! database are cut, attempts fail, the sink refuses events, and the graph is amended.
//!
//! `STEPWELL_TEST_TASKS` changes the number of tasks.

mod support;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use stepwell::{
    Attempt, Error, EventKey, Executor, Failure, Graph, GraphStatus, Pool, Success, Task,
    TaskFilter,
};
use support::{Server, Sink};

const POOLS: [(&str, u32); 3] = [("a", 6), ("b", 12), ("c", 3)];

/// Attempts that run in a pool now, and the highest number so far.
#[derive(Default)]
struct Working {
    now: AtomicU32,
    highest: AtomicU32,
}

struct Counted(Arc<Working>);

impl Counted {
    fn new(working: &Arc<Working>) -> Self {
        let now = working.now.fetch_add(1, Ordering::SeqCst) + 1;
        working.highest.fetch_max(now, Ordering::SeqCst);
        Self(working.clone())
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::SeqCst);
    }
}

fn task(number: u32, value: u32) -> Task {
    let (pool, _) = POOLS[number as usize % POOLS.len()];
    let task = Task::new(format!("t-{number}"), "work", pool)
        .payload(&value)
        .unwrap();
    if number < 40 {
        task
    } else {
        task.after(format!("t-{}", number - 40))
    }
}

fn executor(server: &Server, working: &[Arc<Working>; 3]) -> Executor {
    let runs = Arc::new(AtomicU32::new(0));
    let working = working.clone();
    Executor::new(server.executor(), "work")
        .concurrency(16)
        .handle_fn("work", move |attempt: Attempt| {
            let run = runs.fetch_add(1, Ordering::Relaxed);
            let number: usize = attempt.task()[2..].parse().unwrap();
            let counted = Counted::new(&working[number % POOLS.len()]);
            async move {
                let _counted = counted;
                let value: u32 = attempt.payload()?;
                let work = tokio::time::sleep(Duration::from_millis(u64::from(run % 7) + 1));
                attempt.until_canceled(work).await?;
                match run % 20 {
                    7 => Err(Failure::transient("a broken connection")),
                    _ => Success::json(&(value * 2)),
                }
            }
        })
}

/// Repeats a request, because a server may be down for longer than the client tries.
async fn repeat<T>(mut run: impl AsyncFnMut() -> Result<T, Error>) -> T {
    loop {
        match run().await {
            Ok(value) => return value,
            Err(error) => assert!(error.is_retryable(), "{error}"),
        }
    }
}

#[allow(clippy::too_many_lines, reason = "one story from start to end")]
#[tokio::test(flavor = "multi_thread")]
async fn a_large_graph_survives_interruptions() {
    let count: u32 = std::env::var("STEPWELL_TEST_TASKS").map_or(600, |text| text.parse().unwrap());
    let sink = Sink::start().await;
    let mut server = Server::start(&[("app", &sink.url)]).await;
    // With a shared database, a second server stays alive.
    let other = if server.is_shared() {
        Some(server.start_another().await)
    } else {
        None
    };
    for (pool, capacity) in POOLS {
        let settings = Pool::new("work", capacity).max_attempt(Duration::from_secs(60));
        server
            .admin()
            .configure_pool(pool, &settings)
            .await
            .unwrap();
    }
    let working = std::array::from_fn(|_| Arc::new(Working::default()));
    let mut workers = vec![tokio::spawn(executor(&server, &working).run())];
    if let Some(other) = &other {
        workers.push(tokio::spawn(executor(other, &working).run()));
    }

    let client = server.client();
    let graph = Graph::new("owner")
        .sink("app")
        .tasks((0..count).map(|number| task(number, 1)));
    client.submit("g", &graph).await.unwrap();

    let is_done = Arc::new(AtomicBool::new(false));
    let database = server.database();
    let done = is_done.clone();
    let cuts = tokio::spawn(async move {
        while !done.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(700)).await;
            if let Some(database) = &database {
                support::cut_connections(database).await;
            }
        }
    });
    // Every refusal doubles the delay before the next try.
    sink.fail(4);
    let started = Instant::now();
    let mut revision = 1;
    for round in 0..3 {
        tokio::time::sleep(Duration::from_millis(400)).await;
        server.kill_and_restart().await;
        if round < 2 {
            let changed = 100 + round;
            let applied = repeat(async || {
                let new = Task::new(format!("t-{}", count + round), "work", "a").payload(&0)?;
                let amendment = client.amend("g", revision).put(task(changed, 5)).put(new);
                amendment.rerun("t-3").send().await
            });
            revision = applied.await.revision;
        }
    }
    let view = loop {
        let view = repeat(async || client.wait("g").await).await;
        if view.revision == 3 {
            break view;
        }
    };
    is_done.store(true, Ordering::Relaxed);
    cuts.await.unwrap();
    println!("{count} tasks in {:.1} s", started.elapsed().as_secs_f64());
    assert_eq!(view.state, GraphStatus::Settled);
    assert_eq!(view.tasks.succeeded, count + 2, "{view:?}");

    // Every outcome arrived, and each one belongs to a single event.
    let mut generations = HashMap::new();
    let mut filter = TaskFilter::new().limit(500);
    loop {
        let page = client.tasks("g", &filter).await.unwrap();
        generations.extend(
            page.tasks
                .into_iter()
                .map(|task| (task.key, task.generation)),
        );
        filter.cursor = page.next;
        if filter.cursor.is_none() {
            break;
        }
    }
    let last = usize::try_from(view.events.last_seq).unwrap();
    let events = sink.wait_for_distinct(last).await;
    let mut outcomes: HashMap<EventKey, HashSet<i64>> = HashMap::new();
    for event in &events {
        if let Some(key) = EventKey::of("g", event) {
            outcomes.entry(key).or_default().insert(event.seq);
        }
    }
    assert!(
        outcomes.values().all(|numbers| numbers.len() == 1),
        "an outcome was recorded twice"
    );
    for (task, generation) in generations {
        let key = EventKey {
            graph: "g".into(),
            task,
            generation,
        };
        assert!(
            outcomes.contains_key(&key),
            "the outcome of {key} is missing"
        );
    }
    for ((pool, capacity), working) in POOLS.iter().zip(&working) {
        let highest = working.highest.load(Ordering::SeqCst);
        assert!(
            highest <= *capacity,
            "{highest} attempts ran at the same time in {pool}"
        );
    }
    workers.iter().for_each(tokio::task::JoinHandle::abort);
}
