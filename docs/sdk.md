# SDK

This document specifies the `stepwell` crate, the Rust SDK for applications and executors. It wraps the [protocol](protocol.md) and implements the [obligations of an executor](protocol.md#obligations-of-an-executor). Nothing here is implemented yet. Signatures can change before the first release, but the behavior specified here is required.

Other languages use the protocol directly. SDKs for other languages are not part of 1.0.

## Features

| Cargo feature | Contents |
|---|---|
| `http` (default) | `reqwest` transport and the executor claim loop. Requires Tokio |
| `worker` | Transport over a Cloudflare Workers service binding or `fetch`, and the queue message handler |

Without these features, the crate provides the types, the `Transport` trait, and runtime-independent logic. It compiles for `wasm32-unknown-unknown`.

```rust
pub trait Transport {
    async fn send(&self, request: Request) -> Result<Response, TransportError>;
    async fn sleep(&self, duration: Duration);
}
```

## Client

```rust
let client = Client::new("https://stepwell.internal", token)?;

let graph = Graph::new("user-42")
    .sink("app")
    .task(Task::new("page-1/render", "render", "render-api").class(2).payload(&page)?)
    .task(Task::new("book", "bind", "cpu").class(2).after_settled("page-1/render"));
let submitted = client.submit("book-9", &graph).await?;

let amended = client
    .amend("book-9", submitted.revision)
    .put(task)
    .rerun("book")
    .send()
    .await?;
```

- The client provides one method for each request in the [client API](protocol.md#client-api) and the [pool API](protocol.md#pool-api), and one for the [engine information](protocol.md#engine-information).
- Requests that fail with a retryable error or a connection failure are retried for up to 60 seconds by default. Retrying is safe because all requests can be repeated.
- `Error` has three variants: `Api` (with the code and details), `Transport`, and `Decode`. Unknown codes are kept as text.
- A payload is serialized once when the task is created. Retries send the same bytes because the engine compares bytes.

### Events

```rust
let batch = EventBatch::verify(&keys, &headers, &body, now)?;
for event in batch.events() {
    // store the outcome and event.key() in one transaction
}
```

`verify` checks the request's signature and age. For task events, `event.key()` returns the graph, task, and generation, forming the key for [processing an event once](protocol.md#processing-events-exactly-once). For applications without a sink, `Client::events` streams events using long polling.

## Executor

```rust
pub trait Handler {
    async fn run(&self, attempt: &Attempt) -> Result<Success, Failure>;
}

impl Handler for Render {
    async fn run(&self, attempt: &Attempt) -> Result<Success, Failure> {
        let page: Page = attempt.payload()?;
        let file = attempt.until_canceled(self.api.render(&page)).await??;
        let name = format!("{}-{}.png", attempt.task(), attempt.number());
        self.storage.put(&name, &file).await.map_err(Failure::transient)?;
        Ok(Success::json(&Output { name })?.digest_of(&file))
    }
}
```

| Item | Behavior |
|---|---|
| `Attempt` | Exposes the task, kind, attempt number, payload, and `inputs()`, which reads dependencies page by page |
| `until_canceled(future)` | Runs a future until it finishes or the attempt is over. If the attempt ends first, the future is dropped to cancel its requests, and `Canceled` is returned |
| `canceled()` | Resolves when the attempt is over, for handlers that need to clean up |
| `Failure` | One constructor per error class. `transient` accepts any error type, so `?` cannot accidentally pick a class that affects the pool |
| `Failure::from_status` | Selects a class from an HTTP status: 429 is `throttled`; 401 and 402 are `operator`; 502, 503, and 504 are `unavailable`; other 5xx are `transient`; and other 4xx are `permanent`. Carries over `Retry-After` |

For each message, the SDK:

1. Generates a random `executor` value and calls `start`. If the attempt is over or was started elsewhere, it stops here.
2. Runs the handler while sending heartbeats concurrently. Time limits are measured from the moment before each request is sent.
3. Cancels the attempt if a heartbeat returns `attempt_over` or a time limit is reached.
4. Reports the outcome, retrying until acknowledged for up to 10 minutes. If the handler finishes even though the attempt was canceled, a success is still reported.
5. Converts a handler panic into a `transient` failure.

If the engine rejects a result with `too_large`, the SDK reports a `permanent` failure instead.

### Running executors

With the `http` feature:

```rust
Executor::new(client, "render-workers")
    .concurrency(8)
    .handle("render", Render::new())
    .handle("bind", Bind::new())
    .run_until(shutdown_signal())
    .await?;
```

- The loop claims at most as many attempts as it can start at once.
- If an attempt's kind has no handler, the SDK logs an error without starting it, and the engine offers the attempt again. This allows new kinds to be introduced while older executors are still running.
- After the shutdown signal arrives, no more attempts are claimed. Running attempts may finish within a configurable grace period, 60 seconds by default; any remaining attempts are reported as `transient`.

With the `worker` feature, `Executor::handle_batch(batch)` processes a queue batch and acknowledges each message [when it is finished](cloudflare.md#executors).

## Testing

`stepwell::testing::Engine` runs the core in memory with a test-controlled clock. An application can test its graphs, handlers, and event processing without a server:

```rust
let engine = Engine::new().pool("render-api", 2).pool("cpu", 1).sink("app");
engine.client().submit("book-9", &graph).await?;
engine.run_until_settled(&executor).await;
assert_eq!(engine.state("book-9", "book"), State::Succeeded);
```

It is available under the `testing` feature, which adds a dependency on `stepwell-core`.
