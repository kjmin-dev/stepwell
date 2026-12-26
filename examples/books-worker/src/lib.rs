//! An application on Cloudflare Workers. It submits books, runs their tasks, and stores the
//! outcomes in D1.

#![cfg(target_arch = "wasm32")]

use serde::{Deserialize, Serialize};
use stepwell::protocol::AttemptMessage;
use stepwell::worker::{Binding, read_events};
use stepwell::{Attempt, Client, EventKey, Executor, Failure, Graph, Secret, Success, Task};
use worker::{Context, Env, MessageBatch, Method, Request, Response, Result, Router, event, query};

/// The payload of a task that renders a page.
#[derive(Serialize, Deserialize)]
struct Page {
    number: u32,
    /// How often the task fails before it succeeds, to try out retries.
    failures: u32,
}

/// The body of `PUT /books/{id}`.
#[derive(Deserialize)]
struct Book {
    pages: u32,
    #[serde(default)]
    failures: u32,
}

fn failed(error: impl std::fmt::Display) -> worker::Error {
    worker::Error::RustError(error.to_string())
}

fn client(env: &Env, secret: &str) -> Result<Client<Binding>> {
    let token = env.secret(secret)?.to_string();
    Client::with_transport(Binding::service(env.service("STEPWELL")?), &token).map_err(failed)
}

fn graph(book: &Book) -> std::result::Result<Graph, serde_json::Error> {
    let mut graph = Graph::new("user-42").sink("books");
    let mut bind = Task::new("book", "bind", "cpu").class(2);
    for number in 1..=book.pages {
        let key = format!("page-{number}");
        let page = Page {
            number,
            failures: if number == 1 { book.failures } else { 0 },
        };
        graph = graph.task(Task::new(&key, "render", "render").payload(&page)?);
        bind = bind.after(key);
    }
    Ok(graph.task(bind))
}

#[event(fetch)]
async fn fetch(request: Request, env: Env, _: Context) -> Result<Response> {
    if request.method() == Method::Post && request.path() == "/stepwell/events" {
        return receive(request, &env).await;
    }
    // Anybody can call these. A real application checks first who sends the request.
    Router::new()
        .put_async("/books/:id", async |mut request, context| {
            let id = context.param("id").cloned().unwrap_or_default();
            let graph = graph(&request.json::<Book>().await?)?;
            let client = client(&context.env, "STEPWELL_CLIENT_TOKEN")?;
            let applied = client.submit(&id, &graph).await.map_err(failed)?;
            Response::from_json(&applied)
        })
        .get_async("/books/:id", async |_, context| {
            let id = context.param("id").cloned().unwrap_or_default();
            let client = client(&context.env, "STEPWELL_CLIENT_TOKEN")?;
            Response::from_json(&client.graph(&id).await.map_err(failed)?)
        })
        .get_async("/books/:id/outcomes", async |_, context| {
            let id = context.param("id").cloned().unwrap_or_default();
            let database = context.env.d1("DB")?;
            let sql = "SELECT task, generation, type, result FROM outcome WHERE graph = ?1";
            let rows = query!(&database, sql, id)?.all().await?;
            Response::from_json(&rows.results::<serde_json::Value>()?)
        })
        .run(request, env)
        .await
}

/// Stores the outcomes of tasks. The engine sends a batch again until it is accepted.
///
/// This Worker has a public address, so others can send requests to this path as well. The
/// signature shows which ones come from the engine.
async fn receive(mut request: Request, env: &Env) -> Result<Response> {
    let key = env.secret("STEPWELL_EVENTS_KEY")?.to_string();
    let key = Secret::parse(&key).map_err(failed)?;
    let batch = match read_events(&mut request, &[key]).await {
        Ok(batch) => batch,
        Err(error) => return Response::error(error.to_string(), 400),
    };
    let database = env.d1("DB")?;
    let mut statements = Vec::new();
    for event in &batch.events {
        let Some(key) = EventKey::of(&batch.graph, event) else {
            continue;
        };
        let result = event.result.as_ref().map(ToString::to_string);
        statements.push(query!(
            &database,
            "INSERT OR IGNORE INTO outcome (graph, task, generation, type, result) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            key.graph,
            key.task,
            key.generation,
            event.type_name.as_str(),
            result
        )?);
    }
    if !statements.is_empty() {
        // The statements of a batch run in one transaction.
        database.batch(statements).await?;
    }
    Ok(Response::empty()?.with_status(204))
}

async fn render(attempt: Attempt) -> std::result::Result<Success, Failure> {
    let page: Page = attempt.payload()?;
    if attempt.tries() < page.failures {
        return Err(Failure::transient("the connection was lost"));
    }
    Success::json(&format!("page-{}-{}.svg", page.number, attempt.number()))
}

async fn bind(attempt: Attempt) -> std::result::Result<Success, Failure> {
    let mut files = Vec::new();
    for input in attempt.inputs().await? {
        let result = input
            .result
            .ok_or_else(|| Failure::permanent("a page is missing"))?;
        files.push(result.parse::<String>()?);
    }
    Success::json(&files)
}

#[event(queue)]
async fn work(batch: MessageBatch<AttemptMessage>, env: Env, _: Context) -> Result<()> {
    let client = client(&env, "STEPWELL_EXECUTOR_TOKEN")?;
    Executor::new(client, "workers")
        .handle_fn("render", render)
        .handle_fn("bind", bind)
        .handle_batch(&batch)
        .await
}
