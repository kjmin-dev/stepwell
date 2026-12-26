# stepwell

The Rust SDK for [stepwell](https://github.com/kjmin-dev/stepwell), a small, durable task-graph engine that runs as a separate service. Applications submit graphs of tasks and read events. Executors do the work and report the outcome.

```sh
cargo add stepwell
```

```rust
use stepwell::{Attempt, Client, Executor, Graph, Success, Task};

// Submit work.
let client = Client::new(address, client_token)?;
let graph = Graph::new("user-42")
    .task(Task::new("page-1", "render", "render").payload(&page_1)?)
    .task(Task::new("page-2", "render", "render").payload(&page_2)?)
    .task(Task::new("book", "bind", "cpu").after("page-1").after("page-2"));
client.submit("book-9", &graph).await?;

// Do the work, in this program or in another one.
Executor::new(Client::new(address, executor_token)?, "workers")
    .handle_fn("render", async |attempt: Attempt| {
        let page: Page = attempt.payload()?;
        let file = attempt.until_canceled(render(page)).await??;
        Success::json(&file)
    })
    .handle_fn("bind", bind)
    .run()
    .await?;
```

The SDK needs a running engine: [`stepwell-server`](https://crates.io/crates/stepwell-server) on a virtual machine or in a container, or the Worker for Cloudflare. The [README of the project](https://github.com/kjmin-dev/stepwell#try-it) shows how to start one.

| Feature | Contents |
|---|---|
| `http` (default) | Transport with `reqwest`, and the loop of an executor. Needs Tokio |
| `worker` | For applications and executors on Cloudflare Workers |
| `testing` | An engine in memory with a clock that the test controls |

The [documentation of the SDK](https://github.com/kjmin-dev/stepwell/blob/main/docs/sdk.md) describes everything else. Before 1.0, a minor release can change the API. The [changelog](https://github.com/kjmin-dev/stepwell/blob/main/CHANGELOG.md) lists such changes.
