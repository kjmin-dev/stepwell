# Working in `stepwell`

`stepwell` is a durable task-graph engine that runs as a separate service. `docs/` holds the specification, which the code has to follow.

## Directory map

| Path | Ownership |
|---|---|
| `crates/stepwell-core` | Pure graph and pool state machines (no dependencies except SHA-256 and HMAC) |
| `crates/stepwell-protocol` | Public protocol message types (no dependency on the core) |
| `crates/stepwell-host` | What both hosts share: routing, tokens, checking requests, responses, internal messages, and logs |
| `crates/stepwell-sqlite`, `crates/stepwell-shared` | Schemas, queries, and migrations for SQLite, and for PostgreSQL and MySQL; all SQL lives here |
| `crates/stepwell-cloudflare` | Cloudflare host (Durable Objects, alarms, Queues); no scheduling logic |
| `crates/stepwell-server` | Standalone server host; no scheduling logic |
| `crates/stepwell-sim` | Fault-injecting simulator and invariant checks |
| `crates/stepwell` | Application and executor SDK (depends only on the protocol, except for its `testing` feature) |
| `crates/stepwell-bench` | Measures a running engine |
| `examples/books`, `examples/books-worker` | Example applications for the server and for Cloudflare |
| `docs/design.md` | Overview: service boundaries, rules, guarantees, and reasons |
| `docs/core.md` | Spec for all transitions, internal messages, constants, hashes, and tokens |
| `docs/protocol.md` | Spec for wire messages and version compatibility |
| `docs/storage.md` | Spec for the storage interface, column encoding, and schema versioning |
| `docs/storage-sqlite.md`, `docs/storage-shared.md` | SQLite, PostgreSQL, and MySQL schemas |
| `docs/cloudflare.md`, `docs/server.md` | Specs for the two hosts |
| `docs/sdk.md` | Spec for the SDK |
| `docs/operations.md` | Credentials, logs, metrics, sizing, upgrades, and backups |
| `docs/testing.md` | Spec for the simulator, storage tests, end-to-end tests, and performance goals |
| `ROADMAP.md` | What is complete and what is left before 1.0 |

When you change behavior, update its spec doc in the same change. If a spec leaves a question open or contradicts another spec, settle it in the spec before writing code.

## Engineering invariants

1. **Keep the core pure.** `stepwell-core` tells the host which rows to load, takes those rows as input, and returns state changes. It does no I/O and never reads a clock or generates random numbers.
2. **Keep dependencies pointing inward.** Hosts may depend on the core, while the core never depends on hosts. Follow the dependency table in [docs/design.md](docs/design.md#structure), and add a dependency only when a crate's code first uses it.
3. **Leave scheduling in the core.** Hosts never pick between tasks; if a host needs to choose which task goes next, move that rule into `stepwell-core`.
4. **Keep user domain concepts out.** Payloads and results are opaque bytes to the engine. Product-specific concepts such as billing, upstream providers, or business terms never appear in any crate.
5. **Never edit or reuse released formats.** Once shipped in a release, integer codes, migrations, and protocol examples are never modified or reused.
6. **Give every engine field its own column.** Engine state is never stored as a serialized blob or struct. Enter each column in `stepwell_core::columns::tables`, and define every statement with `statements!`, as [docs/storage.md](docs/storage.md#statements) describes.
7. **Keep behavior identical across databases.** Every schema uses the same names and integer codes for the same data. A database-specific feature may improve speed, but it must never change results.
8. **Cover new transitions in the simulator.** Changing a state machine requires extending the simulator's fault injection or invariant checks to exercise the change. Add a [deliberate error](docs/testing.md#testing-the-tests) that the new check must catch.
9. **No `unsafe`.** Workspace lints forbid it.

## Commands

| Task | Command |
|---|---|
| Format Rust code | `mise run fmt` |
| Run all CI checks | `mise run check` |
| Run Rust fmt, lint, test, and doc checks | `mise run check:rust` |
| Check Markdown links and anchors | `mise run check:docs` |
| Lint GitHub Actions workflows | `mise run check:workflows` |
| Test the storage and the server on PostgreSQL and MySQL | `mise run check:databases`, see [CONTRIBUTING.md](CONTRIBUTING.md) |
| Build both Workers and test them on the local runtime | `mise run check:cloudflare` |
| Simulate 100,000 runs with faults | `mise run simulate` |
| Check that the tests find deliberate errors | `mise run mutations` |
