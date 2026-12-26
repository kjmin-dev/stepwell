//! Renders the pages of a book at the same time and binds them afterwards.
//!
//! ```sh
//! stepwell-server init && stepwell-server serve
//! export STEPWELL_CLIENT_TOKEN=… STEPWELL_EXECUTOR_TOKEN=… STEPWELL_ADMIN_TOKEN=…
//! cargo run -p books
//! ```

use std::collections::HashSet;
use std::error::Error;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use stepwell::{
    Attempt, Client, EventKey, EventKind, Executor, Failure, Graph, Pool, Success, Task,
};

/// The payload of a task that renders a page.
#[derive(Serialize, Deserialize)]
struct Page {
    number: u32,
    text: String,
}

/// Stands for a call to a slow service, which fails sometimes.
async fn render(attempt: Attempt) -> Result<Success, Failure> {
    let page: Page = attempt.payload()?;
    let work = tokio::time::sleep(Duration::from_millis(300));
    attempt.until_canceled(work).await?;
    if page.number == 3 && attempt.tries() == 0 {
        return Err(Failure::transient("the connection was lost"));
    }
    // Two attempts can overlap, so the name of a file contains the number of the attempt.
    let file = format!("page-{}-{}.svg", page.number, attempt.number());
    Success::json(&file).map(|success| success.digest_of(page.text.as_bytes()))
}

async fn bind(attempt: Attempt) -> Result<Success, Failure> {
    let mut files = Vec::new();
    for input in attempt.inputs().await? {
        let result = input
            .result
            .ok_or_else(|| Failure::permanent("a page is missing"))?;
        files.push(result.parse::<String>()?);
    }
    Success::json(&files)
}

fn page(number: u32, text: &str) -> Result<Task, Box<dyn Error>> {
    let payload = Page {
        number,
        text: text.to_owned(),
    };
    let task = Task::new(format!("page-{number}"), "render", "render").class(5);
    Ok(task.payload(&payload)?)
}

/// Processes events until the graph is settled.
async fn follow(client: &Client, graph: &str) -> Result<(), Box<dyn Error>> {
    // An application stores these keys in its database, together with the outcome.
    let mut processed = HashSet::new();
    let mut events = client.read_events(graph);
    loop {
        for event in events.next().await? {
            // `EventKey` identifies the outcome of a task, even if it arrives twice.
            if EventKey::of(graph, &event).is_some_and(|key| !processed.insert(key)) {
                continue;
            }
            match event.kind() {
                EventKind::Succeeded {
                    task,
                    result,
                    reused,
                    ..
                } => {
                    println!(
                        "{task}: {result}{}",
                        if reused { " (as before)" } else { "" }
                    );
                }
                EventKind::Failed { task, error, .. } => println!("{task}: {}", error.message),
                EventKind::Settled { revision, .. } => {
                    println!("revision {revision} is finished");
                    events.ack().await?;
                    return Ok(());
                }
                _ => {}
            }
        }
        events.ack().await?;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("warn,stepwell=info")
        .init();
    let address =
        std::env::var("STEPWELL_URL").unwrap_or_else(|_| "http://127.0.0.1:7400".to_owned());
    let connect = |name: &str| -> Result<Client, Box<dyn Error>> {
        let token = std::env::var(name).map_err(|_| format!("{name} is not set"))?;
        Ok(Client::new(&address, &token)?)
    };

    // Usually done once, by an operator or when the application is deployed.
    let admin = connect("STEPWELL_ADMIN_TOKEN")?;
    admin
        .configure_pool("render", &Pool::new("workers", 4))
        .await?;
    admin
        .configure_pool("cpu", &Pool::new("workers", 1))
        .await?;

    let executor = Executor::new(connect("STEPWELL_EXECUTOR_TOKEN")?, "workers")
        .concurrency(8)
        .handle_fn("render", render)
        .handle_fn("bind", bind);
    let executor = tokio::spawn(executor.run_until(async {
        let _ = tokio::signal::ctrl_c().await;
    }));

    let client = connect("STEPWELL_CLIENT_TOKEN")?;
    let id = format!("book-{}", std::process::id());
    let mut graph = Graph::new("user-42");
    let mut book = Task::new("book", "bind", "cpu").class(2);
    for number in 1..=6 {
        graph = graph.task(page(number, "first draft")?);
        book = book.after(format!("page-{number}"));
    }
    let submitted = client.submit(&id, &graph.task(book)).await?;
    println!("submitted {id}");
    follow(&client, &id).await?;

    // Only the changed page and the book run again.
    let amended = client
        .amend(&id, submitted.revision)
        .put(page(2, "second draft")?);
    println!("amended to revision {}", amended.send().await?.revision);
    follow(&client, &id).await?;

    client.delete(&id).await?;
    executor.abort();
    Ok(())
}
