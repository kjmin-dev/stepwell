# stepwell

[한국어](README.ko.md)

stepwell is a small, durable task-graph engine in Rust that runs as a separate service. It is named after the stepped wells built to hold water through the dry season.

> **Status: 0.1.0, the first release.** Everything below works and is tested, but nobody has used it in production yet. Until 1.0, a minor release can change the protocol, the SDK, and stored data. [ROADMAP.md](ROADMAP.md) lists what is left.

stepwell is made for workloads that fan out into many slow, rate-limited, or unreliable calls:

- **Durable graphs:** task dependencies, delays, retries, timeouts, and cancellation survive crashes and duplicate messages.
- **Shared pools:** limits for concurrency and for the rate of attempts apply across graphs, with priority classes, fair sharing between owners, and an optional limit per owner.
- **Partial re-runs:** when an amendment changes an input, only the tasks affected by that change run again.
- **Ordered events:** each graph produces a numbered event stream so an application can record outcomes such as metered usage exactly once.

stepwell is not a general workflow platform. It does not replay arbitrary code or define a workflow language; see [alternatives considered](docs/design.md#alternatives-considered) for a comparison with other tools.

## Try it

The server needs no database for a first try. To build it, you need [rustup](https://rustup.rs), a C and C++ compiler, and CMake:

```sh
git clone https://github.com/kjmin-dev/stepwell
cd stepwell
cargo install --locked --path crates/stepwell-server
stepwell-server init    # writes stepwell.toml with the settings and stepwell.env with tokens
stepwell-server serve
```

The [releases](https://github.com/kjmin-dev/stepwell/releases) contain finished executables and the Worker for Cloudflare, and [docs/server.md](docs/server.md#containers) describes the container image.

In another terminal, run the [example](examples/books/src/main.rs) in the same directory. It renders the pages of a book at the same time, binds them, changes one page, and runs only what that change affects:

```sh
. ./stepwell.env
cargo run -p books
```

An application needs one dependency, which `cargo add stepwell` adds:

```rust
use stepwell::{Attempt, Client, Executor, Graph, Pool, Success, Task};

// Pools limit how many tasks run at the same time. Configure them once.
let admin = Client::new(address, admin_token)?;
admin.configure_pool("render", &Pool::new("workers", 4)).await?;
admin.configure_pool("cpu", &Pool::new("workers", 1)).await?;

// Submit work.
let client = Client::new(address, client_token)?;
let graph = Graph::new("user-42")
    .task(Task::new("page-1", "render", "render").payload(&page_1)?)
    .task(Task::new("page-2", "render", "render").payload(&page_2)?)
    .task(Task::new("book", "bind", "cpu").after("page-1").after("page-2"));
client.submit("book-9", &graph).await?;

// Do the work, in this program or in another one.
Executor::new(Client::new(address, executor_token)?, "workers")
    .concurrency(8)
    .handle_fn("render", async |attempt: Attempt| {
        let page: Page = attempt.payload()?;
        let file = attempt.until_canceled(render(page)).await??;
        Success::json(&file)
    })
    .handle_fn("bind", bind)
    .run()
    .await?;
```

The SDK takes care of heartbeats, cancellation, retries, and reports. [docs/sdk.md](docs/sdk.md) describes it, including an engine in memory for tests. Programs in other languages use the [HTTP protocol](docs/protocol.md).

## How it fits together

```
application ── graphs ──▶ stepwell ── attempts ──▶ executors
            ◀─ events ──           ◀── outcomes ──
```

The application submits graphs and consumes events; stepwell schedules tasks and dispatches attempts to executors, which do the work and report outcomes. All three components are deployed and scaled independently.

The engine runs on two hosts:

- **Cloudflare:** runs as a dedicated Worker using Durable Objects and Queues, with no servers to manage.
- **Standalone server:** a single executable for VMs or containers. It can run as one instance on local SQLite files, or as any number of instances sharing PostgreSQL (18 or 19) or MySQL (9.7 or 26.10).

## Documents

- [Design](docs/design.md): components, guarantees, and rationale (start here)
- [Core](docs/core.md): every state transition, internal messages, hashes, and tokens
- [Protocol](docs/protocol.md): HTTP and queue API for applications and executors, plus compatibility rules
- [Storage](docs/storage.md): column encoding, versioning, and migrations, with schemas for [SQLite](docs/storage-sqlite.md) and [PostgreSQL and MySQL](docs/storage-shared.md)
- Hosts: [Cloudflare](docs/cloudflare.md) and the [standalone server](docs/server.md)
- [SDK](docs/sdk.md): the Rust crate for applications and executors
- [Operations](docs/operations.md): credentials, monitoring, sizing, upgrades, and backups
- [Testing](docs/testing.md): fault simulation, database and end-to-end tests, and performance goals
- [Roadmap](ROADMAP.md): what is complete and what is left before 1.0
- [Repository rules](AGENTS.md): crate boundaries, engineering invariants, and check commands

## Workspace

| Crate | Purpose |
|---|---|
| [`stepwell`](crates/stepwell) | SDK for applications and executors |
| [`stepwell-core`](crates/stepwell-core) | Pure state machines for graphs and pools |
| [`stepwell-protocol`](crates/stepwell-protocol) | Public protocol message types |
| [`stepwell-host`](crates/stepwell-host) | What both hosts do in the same way |
| [`stepwell-sqlite`](crates/stepwell-sqlite) | SQLite schemas, queries, and migrations |
| [`stepwell-shared`](crates/stepwell-shared) | PostgreSQL and MySQL schemas, queries, and migrations |
| [`stepwell-cloudflare`](crates/stepwell-cloudflare) | Cloudflare Worker host |
| [`stepwell-server`](crates/stepwell-server) | Standalone server host |
| [`stepwell-sim`](crates/stepwell-sim) | Fault-injecting simulator |
| [`stepwell-bench`](crates/stepwell-bench) | Measures a running engine |

`examples/` contains an application for the [server](examples/books) and one for [Cloudflare](examples/books-worker).

## Development

Rust is pinned to 1.101.0 in `rust-toolchain.toml`, and [mise](https://mise.jdx.dev) manages the remaining tools:

```sh
mise trust
mise install
mise run check
```

[CONTRIBUTING.md](CONTRIBUTING.md) describes the other checks. Please report vulnerabilities as described in [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
