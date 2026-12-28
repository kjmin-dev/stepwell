# Changelog

This project follows [semantic versioning](https://semver.org). [ROADMAP.md](ROADMAP.md#versions-before-10) describes what can change before 1.0.

## Unreleased

- A server with SQLite needs about 15% less memory while many graphs are active

## 0.2.0

The databases get a new version of the schema. The server and the Worker migrate SQLite on their own. With PostgreSQL or MySQL, run `stepwell-server migrate` before the new version starts. An engine of version 0.1.0 can still use the databases afterwards, but it ignores rates and delays, so use them only when all instances have the new version.

- Tasks can start some time after their dependencies have finished
- Pools can have a rate, a limit for the number of attempts that are granted in a period
- A graph whose database does not answer no longer collects the slots of a pool, and on a server with SQLite, a busy or damaged graph no longer delays the others
- Attempts and jobs at other services survive when the engine was away for longer than their lease
- After a failure of the database, events are pushed again within a second instead of a minute, and pools and graphs continue sooner as well
- The SDK keeps a finished result for an hour while the engine is away, and tries to start an attempt for 45 seconds
- Saving a checkpoint and reading inputs continue within seconds after a short outage. Before, a handler could wait up to 30 seconds longer and reach its time limit
- Large requests share 256 MiB of memory, so a burst of them cannot end the server
- `stepwell-server migrate` does not hold up running servers while it waits for a backup
- A server with many finished graphs needs less memory and fewer open files
- A slow sink gets events as fast as it accepts them. On a shared database, pushes that wait longer than 20 seconds are still repeated a minute later
- On Cloudflare, units that do not answer no longer keep the others from being checked
- A transaction on PostgreSQL or MySQL needs fewer round trips. If the database is a millisecond away, this gives 10% to 20% more tasks per second. If it runs on the same computer, the difference is small
- SQLite compiles each statement only once
- The compiler and tests with real databases check all SQL statements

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
