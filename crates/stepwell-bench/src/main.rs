//! Measures a running stepwell engine through its public protocol. `docs/testing.md` describes
//! the scenarios and the goals.

use std::error::Error;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Parser, ValueEnum};
use stepwell::{Client, Executor, Graph, GraphStatus, Pool, Success, Task};
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

/// The kind of all tasks.
const KIND: &str = "nothing";

#[derive(Parser)]
#[command(about = "Measures a running stepwell engine.")]
struct Arguments {
    /// Address of the engine. Several instances are separated by commas.
    #[arg(
        long,
        env = "STEPWELL_URL",
        default_value = "http://127.0.0.1:7400",
        value_delimiter = ','
    )]
    url: Vec<String>,
    #[arg(long, env = "STEPWELL_CLIENT_TOKEN", hide_env_values = true)]
    client_token: String,
    #[arg(long, env = "STEPWELL_EXECUTOR_TOKEN", hide_env_values = true)]
    executor_token: String,
    #[arg(long, env = "STEPWELL_ADMIN_TOKEN", hide_env_values = true)]
    admin_token: String,
    /// What to measure. Everything by default.
    #[arg(long, value_enum)]
    only: Vec<Scenario>,
    /// Attempts that run at the same time for each instance.
    #[arg(long, default_value_t = 128)]
    concurrency: usize,
    /// Tasks in the scenarios that measure throughput.
    #[arg(long, default_value_t = 10_000)]
    tasks: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Scenario {
    /// Submitting and amending a graph with 20,000 tasks.
    Large,
    /// Tasks per second in one graph and one pool.
    OneGraph,
    /// Tasks per second across 50 graphs and 10 pools.
    ManyGraphs,
    /// Tasks per second with 1,000 graphs that wait for one pool.
    SharedPool,
    /// Time between the end of a task and the start of the next one.
    Latency,
}

struct Bench {
    clients: Vec<Client>,
    executors: Vec<Client>,
    admin: Client,
    concurrency: usize,
    /// Makes the names of this run unique.
    run: String,
}

fn task(number: u32, pool: &str) -> Task {
    Task::new(format!("task-{number}"), KIND, pool)
        .payload(&number)
        .expect("numbers are JSON")
}

fn wide(tasks: u32, pool: &str) -> Graph {
    Graph::new("bench").tasks((0..tasks).map(|number| task(number, pool)))
}

impl Bench {
    fn client(&self, number: usize) -> &Client {
        &self.clients[number % self.clients.len()]
    }

    fn id(&self, name: &str) -> String {
        format!("{}-{name}", self.run)
    }

    async fn pool(&self, name: &str, capacity: usize) -> Result<String> {
        let pool = self.id(name);
        let capacity = u32::try_from(capacity)?;
        self.admin
            .configure_pool(&pool, &Pool::new(&self.run, capacity))
            .await?;
        Ok(pool)
    }

    /// Starts one executor for each instance. They answer at once, and tell when they have run this
    /// number of tasks.
    fn executors(&self, tasks: u32, ran_all: &Arc<Notify>) -> Vec<JoinHandle<()>> {
        let left = Arc::new(AtomicU32::new(tasks));
        let start = |client: &Client| {
            let (left, ran_all) = (left.clone(), ran_all.clone());
            let handler = move |_| {
                if left.fetch_sub(1, Ordering::Relaxed) == 1 {
                    ran_all.notify_one();
                }
                std::future::ready(Ok(Success::empty()))
            };
            let executor = Executor::new(client.clone(), &self.run)
                .concurrency(self.concurrency)
                .handle_fn(KIND, handler);
            tokio::spawn(async move {
                if let Err(error) = executor.run().await {
                    eprintln!("an executor has stopped: {error}");
                }
            })
        };
        self.executors.iter().map(start).collect()
    }

    async fn wait(&self, number: usize, id: &str) -> Result<()> {
        // `Client::wait` asks less and less often, which is too imprecise here.
        let mut view = self.client(number).graph(id).await?;
        while view.state == GraphStatus::Active {
            tokio::time::sleep(Duration::from_millis(5)).await;
            view = self.client(number).graph(id).await?;
        }
        if view.state == GraphStatus::Settled && view.tasks.failed == 0 {
            Ok(())
        } else {
            Err(format!("the graph {id} did not succeed: {view:?}").into())
        }
    }

    /// Submits graphs, then measures until all of them are settled.
    async fn throughput(&self, name: &str, graphs: u32, pools: u32, tasks: u32) -> Result<f64> {
        let capacity = self.concurrency * self.executors.len();
        let mut names = Vec::new();
        for pool in 0..pools {
            let capacity = capacity.div_ceil(pools as usize);
            names.push(self.pool(&format!("{name}-{pool}"), capacity).await?);
        }
        let mut submissions = JoinSet::new();
        for number in 0..graphs {
            if submissions.len() == 32 {
                submissions.join_next().await.expect("some are running")??;
            }
            let pool = &names[(number % pools) as usize];
            let graph = wide(tasks / graphs, pool);
            let (client, id) = (
                self.client(number as usize).clone(),
                self.id(&format!("{name}-{number}")),
            );
            submissions.spawn(async move { client.submit(&id, &graph).await });
        }
        while let Some(result) = submissions.join_next().await {
            result??;
        }
        let started = Instant::now();
        let ran_all = Arc::new(Notify::new());
        let executors = self.executors(tasks / graphs * graphs, &ran_all);
        ran_all.notified().await;
        for number in 0..graphs {
            self.wait(number as usize, &self.id(&format!("{name}-{number}")))
                .await?;
        }
        let seconds = started.elapsed().as_secs_f64();
        executors.iter().for_each(JoinHandle::abort);
        Ok(f64::from(tasks / graphs * graphs) / seconds)
    }

    async fn large(&self) -> Result<()> {
        let pool = self.pool("large", 1).await?;
        self.admin.stop_pool(&pool).await?;
        let id = self.id("large");
        let tasks = (0..20_000).map(|number| match number {
            0..100 => task(number, &pool),
            _ => task(number, &pool).after(format!("task-{}", number - 100)),
        });
        let graph = Graph::new("bench").tasks(tasks);
        let started = Instant::now();
        let revision = self.client(0).submit(&id, &graph).await?.revision;
        println!(
            "submit 20,000 tasks: {:.2} s",
            started.elapsed().as_secs_f64()
        );
        let started = Instant::now();
        let changed = task(10_000, &pool).class(3).after("task-9900");
        self.client(0)
            .amend(&id, revision)
            .put(changed)
            .send()
            .await?;
        println!(
            "amend one of them: {:.2} s",
            started.elapsed().as_secs_f64()
        );
        self.client(0).cancel(&id).await?;
        Ok(())
    }

    async fn latency(&self) -> Result<()> {
        const TASKS: u32 = 500;
        let pool = self.pool("latency", 1).await?;
        let starts = Arc::new(Mutex::new(Vec::new()));
        let recorded = starts.clone();
        let executor = Executor::new(self.executors[0].clone(), &self.run).concurrency(4);
        let executor = executor.handle_fn(KIND, move |_| {
            recorded.lock().expect("nobody panics").push(Instant::now());
            std::future::ready(Ok(Success::empty()))
        });
        let executor = tokio::spawn(executor.run());
        let tasks = (0..TASKS).map(|number| match number {
            0 => task(0, &pool),
            _ => task(number, &pool).after(format!("task-{}", number - 1)),
        });
        let id = self.id("latency");
        self.client(0)
            .submit(&id, &Graph::new("bench").tasks(tasks))
            .await?;
        self.wait(0, &id).await?;
        executor.abort();
        let starts = starts.lock().expect("nobody panics");
        let mut steps: Vec<Duration> = starts.windows(2).map(|pair| pair[1] - pair[0]).collect();
        steps.sort_unstable();
        let at = |percent: usize| steps[(steps.len() - 1) * percent / 100].as_secs_f64() * 1_000.0;
        println!(
            "start to next start: median {:.1} ms, 99% {:.1} ms",
            at(50),
            at(99)
        );
        Ok(())
    }

    async fn run(&self, scenario: Scenario, tasks: u32) -> Result<()> {
        match scenario {
            Scenario::Large => self.large().await?,
            Scenario::OneGraph => {
                let rate = self.throughput("one", 1, 1, tasks).await?;
                println!("one graph and one pool: {rate:.0} tasks/s");
            }
            Scenario::ManyGraphs => {
                let rate = self.throughput("many", 50, 10, tasks).await?;
                println!("50 graphs and 10 pools: {rate:.0} tasks/s");
            }
            Scenario::SharedPool => {
                let rate = self
                    .throughput("shared", 1_000, 1, tasks.max(1_000))
                    .await?;
                println!("1,000 graphs and one pool: {rate:.0} tasks/s");
            }
            Scenario::Latency => self.latency().await?,
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let arguments = Arguments::parse();
    let connect = |token: &str| -> Result<Vec<Client>> {
        arguments
            .url
            .iter()
            .map(|url| Ok(Client::new(url, token)?))
            .collect()
    };
    let seconds = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let bench = Bench {
        clients: connect(&arguments.client_token)?,
        executors: connect(&arguments.executor_token)?,
        admin: connect(&arguments.admin_token)?.remove(0),
        concurrency: arguments.concurrency,
        run: format!("bench-{seconds}"),
    };
    let info = bench.admin.info().await?;
    println!("engine {} on the host {:?}", info.engine, info.host);
    let selected = if arguments.only.is_empty() {
        Scenario::value_variants().to_vec()
    } else {
        arguments.only.clone()
    };
    for scenario in selected {
        bench.run(scenario, arguments.tasks).await?;
    }
    Ok(())
}
