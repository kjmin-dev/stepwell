# Roadmap

None of these milestones have started yet. Each milestone builds on the previous ones and is complete when all of its exit criteria are met. The documents listed in each milestone are its specification.

## 1. Graph core

Specification: [core.md](docs/core.md), [protocol.md](docs/protocol.md), [testing.md](docs/testing.md#simulation)

1. Public protocol types in `stepwell-protocol`, with one example of every message in `fixtures/protocol/v1/`
2. Field encoding, hashes, and run tokens, checked against the test vectors
3. `Transaction` and the storage trait, with an in-memory implementation
4. Submission, `Resolve`, attempts, retries, timers, cancellation, deletion, and the event feed
5. The simulator with a pool that grants every request immediately

**Exit criteria**

- One million simulated runs with random faults complete without violations, and every fault and check is exercised.
- A failing run can be reproduced from its seed.
- Every row in the graph tables of core.md has a test.

## 2. Pools

Specification: [core.md](docs/core.md#pool)

1. Reports, grants, and `Gone`
2. Slot allocation with priority classes, owner turns, and reservations
3. Throttling, circuit breaker, stop, and resume

**Exit criteria**

- The number of working executors never exceeds pool capacity in one million runs.
- With 100 graphs across 10 owners in one pool, the owners receive equal shares while all of them are waiting.
- Every deliberate error in [testing.md](docs/testing.md#testing-the-tests) that concerns attempts or pools is caught.

## 3. Amendments

Specification: [core.md](docs/core.md#submit-and-amend)

1. Validation, repeated requests, and affected tasks
2. Result reuse and superseded attempts
3. `Recover`

**Exit criteria**

- Amended graphs match newly computed ones in one million runs.
- Changing one task in a 20,000-task graph runs only the affected tasks.
- All deliberate errors are caught.

## 4. SQLite storage

Specification: [storage.md](docs/storage.md), [storage-sqlite.md](docs/storage-sqlite.md)

1. Schemas for graphs, pools, and the catalog
2. Loading and writing rows for every `Load` and `Change`
3. Opening and migrating a database, tested with a synthetic second schema version

**Exit criteria**

- The same seeds produce the same rows in memory and in SQLite.
- A database with an incompatible newer schema is rejected without modification.

## 5. Cloudflare host and SDK

Specification: [cloudflare.md](docs/cloudflare.md), [sdk.md](docs/sdk.md)

1. A minimal Worker deployed to Cloudflare that stores a 20,000-task graph. This comes first because the prototype ran only locally
2. The three Durable Objects, alarms, the catalog, and the sweep
3. Tokens, configuration, routes, and sinks
4. The SDK with the `worker` and `http` features, including `Executor` and `EventBatch`
5. The [end-to-end test](docs/testing.md#end-to-end-tests)

**Exit criteria**

- The 20,000-task end-to-end test passes in a Cloudflare account while the engine and the application are redeployed.
- Measured rows and requests per task are within 20% of the table in cloudflare.md, or the table is corrected.

## 6. Standalone server

Specification: [server.md](docs/server.md)

1. Configuration, command line, tokens, and keys
2. Graphs and pools on SQLite files, timers, claims, and pushed events
3. Limits, health checks, and shutdown

**Exit criteria**

- The end-to-end test passes, including after the process is killed.
- A second server pointed at the same directory refuses to start.

## 7. PostgreSQL and MySQL

Specification: [storage-shared.md](docs/storage-shared.md)

1. Schemas, loading, and writing for both databases
2. Row locks, timers, and dispatch
3. The migration command

**Exit criteria**

- The storage tests pass on PostgreSQL 18 and 19 and on MySQL 9.7 and 26.10.
- The end-to-end test passes with three instances while instances are killed and upgraded.
- A migration interrupted after any step can be run again and completes.

## 8. Operations

Specification: [operations.md](docs/operations.md)

1. Logs and metrics on both hosts
2. `recover`, tested with real backups of every storage backend
3. Rotating tokens and keys without interruption
4. A tested example for each alert

**Exit criteria**

- Each condition in the alert table can be triggered deliberately and appears in the metrics.
- The restore procedure works as written when carried out by someone who did not write it.

## 9. Release 0.1

1. `CHANGELOG.md`, `SECURITY.md` with a private vulnerability reporting channel, and `CONTRIBUTING.md`
2. An example application with an executor for each host
3. Release automation: crates, container image, executables, and the Cloudflare archive
4. The first published [performance results](docs/testing.md#performance)

**Exit criteria**

- A new user gets the example running on Cloudflare and with the container image using only the README.
- All checks [before a release](docs/testing.md#before-a-release) pass.

From this release on, released migrations are never changed, and every release is tested against the previous one.

## 10. Release 1.0

Between 0.1 and 1.0, the engine is used for real workloads. A minor release may still break the protocol or the SDK if the changelog explains how to adapt. The compatibility rules in [protocol.md](docs/protocol.md#compatibility) are binding from 1.0 on.

1. Review of the protocol, configuration, and SDK for names and fields that would be regretted later
2. Security review of tokens, namespaces, sinks, and request limits
3. All performance goals met, or revised with a reason

**Exit criteria**

- At least one application has run in production on at least one host for 30 days without lost or repeated outcomes.
- Upgrades from every 0.x release from the last 60 days work without interruption, and so does rolling back by one release.
- The seven-day test run passes on Cloudflare, SQLite, PostgreSQL, and MySQL.
- No known bug can lose an accepted result, exceed a pool's capacity, or stall a graph forever.

## What 1.0 promises

Within 1.x, these stay compatible:

- The protocol `/v1`, according to its [compatibility rules](docs/protocol.md#compatibility)
- The public APIs of `stepwell` and `stepwell-protocol`, according to semantic versioning
- Server settings and commands, and Cloudflare host settings
- Metric names, types, and labels
- Stored data, which every 1.x release can migrate from every earlier 1.x release

The other crates are published because the server depends on them. Their Rust APIs can change in any release.

A minor release may drop a database version that its vendor no longer supports. Raising the minimum supported Rust version is not a breaking change either.

## Not planned for 1.0

- SDKs for languages other than Rust
- A web interface
- Schedules that start graphs at set times
- Migrating running graphs between storage backends
- Additional databases
- Graphs with more than 20,000 tasks
