# Changelog

This project follows [semantic versioning](https://semver.org). [ROADMAP.md](ROADMAP.md#what-10-promises) lists what the version number covers.

## Unreleased: 1.0.0

The first version.

- Graphs with dependencies, retries, leases, cancellation, amendments that run only affected tasks again, and a numbered event feed
- Pools with a shared limit, priority classes, reservations, fair sharing between owners, an optional limit per owner, throttling, and a circuit breaker
- `stepwell-server` for virtual machines and containers, on SQLite files, PostgreSQL 18 and 19, or MySQL 9.7 and 26.10
- `stepwell-cloudflare`, the engine as a Worker with Durable Objects and Queues
- `stepwell`, the Rust SDK for applications and executors, with an engine in memory for tests
- Checkpoints, with which a retry continues where the last attempt stopped
