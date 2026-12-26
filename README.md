# stepwell

[한국어](README.ko.md)

stepwell is a small, durable task-graph engine in Rust that runs as a separate service. It is named after the stepped wells built to hold water through the dry season.

> **Status: design stage.** This repository contains only the specification and an empty workspace; nothing is implemented or published yet.

stepwell targets workloads that fan out into many slow, rate-limited, or unreliable calls. The design covers:

- **Durable graphs:** task dependencies, retries, timeouts, and cancellation survive crashes and duplicate messages.
- **Shared pools:** concurrency limits apply across graphs, with priority classes and fair sharing between owners.
- **Partial re-runs:** when an amendment changes an input, only the tasks affected by that change run again.
- **Ordered events:** each graph produces a numbered event stream so an application can record outcomes such as metered usage exactly once.

stepwell is not a general workflow platform. It does not replay arbitrary code or define a workflow language; see [alternatives considered](docs/design.md#alternatives-considered) for a comparison with other tools.

## How it fits together

```
application ── graphs ──▶ stepwell ── attempts ──▶ executors
            ◀─ events ──           ◀── outcomes ──
```

The application submits graphs and consumes events; stepwell schedules tasks and dispatches attempts to executors, which do the work and report outcomes. All three components are deployed and scaled independently.

Two hosts are planned for the engine:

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
- [Roadmap](ROADMAP.md): milestones through 1.0 and their exit criteria
- [Repository rules](AGENTS.md): crate boundaries, engineering invariants, and check commands

## Workspace

| Crate | Purpose |
|---|---|
| [`stepwell`](crates/stepwell) | SDK for applications and executors |
| [`stepwell-core`](crates/stepwell-core) | Pure state machines for graphs and pools |
| [`stepwell-protocol`](crates/stepwell-protocol) | Public protocol message types |
| [`stepwell-sqlite`](crates/stepwell-sqlite) | SQLite schema, queries, and migrations |
| [`stepwell-postgres`](crates/stepwell-postgres) | PostgreSQL schema, queries, and migrations |
| [`stepwell-mysql`](crates/stepwell-mysql) | MySQL schema, queries, and migrations |
| [`stepwell-cloudflare`](crates/stepwell-cloudflare) | Cloudflare Worker host |
| [`stepwell-server`](crates/stepwell-server) | Standalone server host |
| [`stepwell-sim`](crates/stepwell-sim) | Fault-injecting simulator |

## Development

Rust is pinned to 1.101.0 in `rust-toolchain.toml`, and [mise](https://mise.jdx.dev) manages the remaining tools:

```sh
mise trust
mise install
mise run check
```

## License

[MIT](LICENSE)
