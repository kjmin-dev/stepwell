# SDK

This document specifies the `stepwell` crate, the Rust SDK for applications and executors. It wraps the [protocol](protocol.md) and implements the [obligations of an executor](protocol.md#obligations-of-an-executor).

Other languages use the protocol directly. SDKs for other languages are not part of 1.0.

## Features

| Cargo feature | Contents |
|---|---|
| `http` (default) | `reqwest` transport and the executor claim loop. Requires Tokio |
| `worker` | For Cloudflare Workers: a transport over a service binding or `fetch`, reading events, and the queue message handler |
| `testing` | An [engine in memory](#testing) |

Without these features, the crate provides the types, the `Transport` trait, and runtime-independent logic. It compiles for `wasm32-unknown-unknown`.

```rust
pub trait Transport {
    async fn send(&self, request: Request) -> Result<Response, TransportError>;
    async fn sleep(&self, duration: Duration);
    fn elapsed(&self) -> Duration;
    fn call_limit(&self) -> Option<u32> { None }
    fn attempt_limit(&self) -> Option<usize> { None }
}
```

The two limits are only important for queue consumers on Cloudflare, and [`handle_batch`](cloudflare.md#calls-of-a-consumer) keeps to them. `call_limit` returns how many requests one invocation may send, and `attempt_limit` how many attempts of a batch may run at the same time.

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
- Requests that fail with a retryable error or a connection failure are retried for up to 60 seconds by default, the last time at the end. Retrying is safe because all requests can be repeated.
- The SDK follows `Retry-After` for up to 30 seconds. The engine never asks for more, but a proxy might, and a finished result must not be given up because of that.
- A 413 without a body from the engine comes from a proxy with a lower limit. It is reported as `too_large`.
- `Error` has the variants `Api` (with the code and details), `Transport`, `Decode`, and `Configuration`. `error.is(&ErrorCode::NotFound)` checks for a code. Unknown codes are kept as text.
- A payload is serialized once when the task is created. Retries send the same bytes because the engine compares bytes.
- `Graph::retain_until_deleted` keeps a graph for later amendments. After it was deleted, `Task::known` starts a new graph with the [results of the old one](protocol.md#results-from-before). `KnownResult::of(&event)` takes them from an event, and they can be stored as JSON.
- `Task::delay` lets a task start some time after its dependencies have finished.
- `Pool` holds the settings of a pool: `max_attempt`, `reserve`, `max_per_owner`, which keeps long tasks of one owner from occupying the whole pool, and `rate`, which limits how many attempts are granted in a period.

### Events

```rust
let request = SinkRequest::new(|name| headers.get(name)?.to_str().ok(), &body);
let batch = stepwell::verify(&secrets, &request, now_in_seconds)?;
for event in &batch.events {
    let key = EventKey::of(&batch.graph, event);
    // store the outcome and the key in one transaction
}
```

`verify` checks the request's signature and age. `event.kind()` gives access to the fields of each type of event. For task events, `EventKey::of` returns the graph, task, and generation, forming the key for [processing an event once](protocol.md#processing-events-exactly-once). An application without a sink reads events with `Client::read_events`: `next()` waits for the next ones, and `ack()` acknowledges them. If the engine answers without events and without waiting, because [too many requests wait already](server.md#overload), `next()` pauses before it asks again: about half a second at first and up to 5 seconds later.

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
        Success::json(&Output { name }).map(|success| success.digest_of(&file))
    }
}
```

| Item | Behavior |
|---|---|
| `Attempt` | Exposes the task, kind, attempt number, payload, and the results of the dependencies: `inputs()` returns all of them, and `input(key)` one. Both read all pages once and keep them in memory, so further calls send nothing. [Inputs](#inputs) describes the limits |
| `checkpoint()`, `save_checkpoint(&value)` | Reads what an earlier attempt of this generation has saved, and saves something for the next one. A handler that orders an expensive job elsewhere saves its number, so that a retry waits for the same job instead of ordering another one. Saving also extends the lease and replaces a heartbeat |
| `Failure::waiting(time)` | Ends the attempt while a [job outside](protocol.md#jobs-outside) goes on. The handler runs again after this time, or when `Client::wake` is called for the task, and finds the job in its checkpoint. This is not a failure and costs no try |
| `idempotency_key()` | A key for external services that recognize repeated requests. All attempts of a generation share it, so a retry does not pay twice for a request whose answer was lost. A handler that sends several requests adds something that tells them apart |
| `until_canceled(future)` | Runs a future until it finishes or the attempt is over. If the attempt ends first, the future is dropped to cancel its requests, and a failure is returned that `?` passes on |
| `time_left()` | The time until the attempt has to end because of the pool's `max_attempt_ms`. A handler can pass it on as the time limit of a request |
| `canceled()`, `is_canceled()` | Resolves, or tells, when the attempt is over, for handlers that need to clean up |
| `Failure` | One constructor per error class, except for `timeout`, which the SDK reports itself. `transient` accepts any error type, so `?` cannot accidentally pick a class that affects the pool |
| `Failure::from_status` | Selects a class from an HTTP status: 429 is `throttled`; 401 and 402 are `operator`; 502, 503, and 504 are `unavailable`; 408 and other 5xx are `transient`; and other 4xx are `permanent`. If the service sent `Retry-After`, add it with `.retry_after(duration)` |

For each message, the SDK:

1. Generates a random `executor` value and calls `start`. If the attempt is over or was started elsewhere, it stops here. If the engine does not answer, the request is repeated for up to 45 seconds, because the engine may have started the attempt already. The first answer may take five seconds, and every further one twice as long, so that an engine that is only slow can answer.
2. Runs the handler while sending heartbeats concurrently. Time limits are measured from the moment before the request is sent that the engine has answered. A heartbeat that fails is repeated after 1 to 2 seconds until the lease ends, whatever `Retry-After` says. Each one may take 10 seconds, but at most half of the time that is left, so a request that hangs leaves time for another one. An attempt therefore survives every outage that ends a few seconds before the handler has to stop.
3. Cancels the attempt if a heartbeat returns `attempt_over`, or shortly before a time limit is reached: five seconds, or a tenth of the time if an attempt may run for less than 50 seconds. A handler that does not finish in this time is dropped, so it never works longer than its lease.
4. Reports the outcome, retrying until acknowledged for up to an hour, or 10 minutes on Workers. An executor that stops does not wait longer than its shutdown time. Until the lease ends, the report is repeated every 1 to 2 seconds like a heartbeat, because afterwards the task can fail or run again. If the handler finishes even though the attempt was canceled, a success is still reported. Otherwise, the SDK reports why it has canceled the attempt: `timeout` if the attempt has run out of time, and `interrupted` if the executor stops or could not reach the engine.
5. Converts a handler panic into a `transient` failure, except [on Workers](#panics-on-workers).

Only the engine itself can refuse a request of an attempt. An error without its [body](protocol.md#errors) comes from something in between, for example a proxy that does not find the engine during a restart, and the request is repeated. The exception is the status 413.

An outage of the engine costs no try if it ends before the lease. Otherwise, the engine counts the attempt as `lost`, although it accepts a success that arrives before the task has finished in another way. Reading inputs is repeated as long as the attempt may run, and `save_checkpoint` for up to five minutes, both with the same short pauses as a heartbeat until the lease ends. The work therefore continues a moment after the engine is back. If the lease ends first, the attempt is `interrupted`.

Heartbeats are sent by the same Tokio task that runs the handler. A long computation therefore has to run on another thread, for example with `tokio::task::spawn_blocking`. Otherwise no heartbeat is sent, and the engine gives the attempt to another executor when the lease ends, after [one or three minutes](core.md#constants).

If the engine or a proxy rejects a result, for example with `too_large`, the SDK reports a `permanent` failure instead, because the work would only run again with the same end. A result above the [limit](protocol.md#limits) of 64 KiB is not sent at all.

### Inputs

A page has at most 500 inputs and ends at 1 MiB, so the size of the results decides how many requests are needed:

| Transport | Most inputs of a task |
|---|---|
| `Http` | As many as a graph can have |
| `Binding::service` | 24 pages: 12,000 inputs with results of up to 2 KB, or 24 MiB of results. Each heartbeat that is sent before the last page leaves one page less, and so do the [other attempts](cloudflare.md#calls-of-a-consumer) of the batch |
| `Binding::address` | As many as a graph can have on the paid plan of Workers. An invocation on the free plan can send only [50 requests](https://developers.cloudflare.com/workers/platform/limits/#subrequests) |

All inputs of an attempt have to fit into memory, which is 128 MB on Workers. If the calls of a service binding are not enough, `inputs()` returns an `interrupted` failure, because another invocation may have more of them. A task that always needs more fails when it reaches `max_attempts`. Combine such results in a layer of tasks in between, or let an executor with another transport run the task.

### Panics on Workers

WebAssembly is compiled without unwinding on stable Rust, so nothing can catch a panic there. A panic in a handler ends the whole invocation:

- All attempts of the batch that are still running stop without a report. The engine notices this when their leases end, after [one or three minutes](core.md#constants), and counts a try for each of them.
- Attempts that have already been reported are not affected.
- Other invocations in the same isolate use the same WebAssembly instance and can fail as well.

Handlers on Workers should therefore return errors and not use `unwrap` or `expect` on anything that comes from outside. With a `max_batch_size` of 1, a panic does not affect other messages of a batch.

### Running executors

With the `http` feature:

```rust
Executor::new(client, "render-workers")
    .concurrency(8)
    .handle("render", Render::new())
    .handle_fn("bind", async |attempt| bind(attempt).await)
    .run_until(shutdown_signal())
    .await?;
```

- The loop claims at most as many attempts as it can start at once. A claim that returns attempts, or that has waited, is followed by the next one immediately. If the engine returns nothing without waiting, the loop pauses like `next()` [above](#events).
- `run` and `run_until` return an error if the engine refuses the first claim, for example because the token has the wrong scope. Later errors are logged, and the loop tries again.
- If an attempt's kind has no handler, the SDK logs an error without starting it, and the engine offers the attempt again. This allows new kinds to be introduced while older executors are still running.
- After the shutdown signal arrives, no more attempts are claimed. Running attempts may finish within a configurable grace period, 60 seconds by default; any remaining attempts are canceled and reported as `interrupted`, so replacing executors costs no tries.

A service that receives its messages in another way, for example from a [pull consumer](cloudflare.md#long-tasks), calls `process(message)` for each of them, or `process_until(message, stop)`, which cancels the attempt and reports it as `interrupted` when the future `stop` resolves.

With the `worker` feature, `worker::Binding` is the transport, `worker::read_events` reads the events of a request, and `Executor::handle_batch(batch)` processes a queue batch and acknowledges each message [when it is finished](cloudflare.md#executors). It begins only as many attempts as the invocation has [calls and connections](cloudflare.md#calls-of-a-consumer) for.

## Testing

`stepwell::testing::Engine` runs the core in memory with a test-controlled clock. An application can test its graphs, handlers, and event processing without a server:

```rust
let engine = Engine::new().pool("render-api", &Pool::new("workers", 2)).sink("app");
engine.client().submit("book-9", &graph).await?;
engine.run_until_settled(&executor).await;
assert_eq!(engine.state("book-9", "book"), Some(TaskState::Succeeded));
```

`run_until_settled` takes one executor, or a list with one for each route. The clock stands still while handlers run and jumps to the next timer when nothing else is left to do, so a test never waits for retries. `engine.advance(duration)` moves it by hand, `engine.set_reachable(false)` interrupts the connection, and `engine.delivered()` returns the events that the sink has received.
