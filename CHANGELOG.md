# Changelog

This project follows [semantic versioning](https://semver.org). [ROADMAP.md](ROADMAP.md#versions-before-10) describes what can change before 1.0.

## 0.1.0

The first release. It is tested, but has not been used in production yet. [ROADMAP.md](ROADMAP.md#before-10) lists what is left before 1.0.

- Graphs with dependencies, retries, leases, cancellation, amendments that run only affected tasks again, and a numbered event feed
- Results that an application has kept can start a new graph, so that only changed tasks run
- Pools with a shared limit, priority classes, reservations, fair sharing between owners, an optional limit per owner, throttling, and a circuit breaker
- `stepwell-server` for virtual machines and containers, on SQLite files, PostgreSQL 18 and 19, or MySQL 9.7 and 26.10
- `stepwell-cloudflare`, the engine as a Worker with Durable Objects and Queues
- `stepwell`, the Rust SDK for applications and executors, with an engine in memory for tests
- Tasks that wait for a job at another service without an executor, and go on when a webhook reports its end
- Checkpoints, with which a retry continues where the last attempt stopped
