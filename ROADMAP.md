# Roadmap

## Complete

Everything planned for 1.0 is implemented and part of 0.1.0. It is covered by the tests in [testing.md](docs/testing.md):

| Part | Specification |
|---|---|
| Graphs, pools, amendments, and the event feed | [core.md](docs/core.md) |
| The protocol `/v1` and its fixtures | [protocol.md](docs/protocol.md) |
| Storage on SQLite, PostgreSQL 18 and 19, and MySQL 9.7 and 26.10 | [storage.md](docs/storage.md) |
| The standalone server | [server.md](docs/server.md) |
| The Cloudflare host | [cloudflare.md](docs/cloudflare.md) |
| The SDK, including the engine for tests | [sdk.md](docs/sdk.md) |
| Logs, metrics, credentials, and recovery | [operations.md](docs/operations.md) |

## Before 1.0

These need time, a Cloudflare account, or other people, so they are not done yet:

1. **A test in a Cloudflare account.** The Cloudflare host has run only on the local Workers runtime. A graph with 20,000 tasks has to finish while the engine and the application are deployed again. The table of [costs](docs/cloudflare.md#costs) has to be compared with the measured usage and corrected. The test also has to show whether [pushes of events](docs/cloudflare.md#sinks) count toward the 32 invocations of a request.
2. **Seven days under load** on Cloudflare, SQLite, PostgreSQL, and MySQL, with one injected failure per hour.
3. **Ten million simulated runs** on at least three different days.
4. **Performance on the reference hardware.** The [published results](docs/testing.md#performance) come from a laptop.
5. **30 days in production** in at least one application, without lost or repeated outcomes.
6. **A security review** of tokens, namespaces, sinks, and request limits by someone who did not write them.
7. **A second look at the names** in the protocol, the configuration, and the SDK by the people who used them, because they cannot change afterwards.

If one of these finds a bug that can lose an accepted result, exceed the capacity of a pool, or stall a graph forever, the list starts again after the fix.

From 1.0 on, every release is tested against the previous one.

## Versions before 1.0

- A minor release, such as 0.2.0, can change the protocol, the SDK, settings, and stored data. The [changelog](CHANGELOG.md) lists these changes and says whether databases have to be created again.
- A patch release, such as 0.1.1, stays compatible with the other releases of its minor version.
- A changed schema always gets a new version number, so an engine never works on a database that it cannot read.

Use the same version for the engine and the SDK.

## What 1.0 promises

Within 1.x, these stay compatible:

- The protocol `/v1`, according to its [compatibility rules](docs/protocol.md#compatibility)
- The public APIs of `stepwell` and `stepwell-protocol`, according to semantic versioning. Requests in `stepwell-protocol` can get new optional fields in a minor release, so create them with the SDK or decode them from JSON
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
