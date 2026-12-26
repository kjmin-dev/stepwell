# Design

This document explains what stepwell does, how it is divided, and why. [ROADMAP.md](../ROADMAP.md) tracks progress. Read this document first, then the specification for the part you work on:

| Document | Specifies |
|---|---|
| [core.md](core.md) | Every transition of graphs and pools, internal messages, hashes, and tokens |
| [protocol.md](protocol.md) | HTTP requests, events, errors, and compatibility |
| [storage.md](storage.md), [storage-sqlite.md](storage-sqlite.md), [storage-shared.md](storage-shared.md) | Transactions, encoding, schemas, and migrations |
| [cloudflare.md](cloudflare.md), [server.md](server.md) | The two hosts |
| [sdk.md](sdk.md) | The Rust SDK for applications and executors |
| [operations.md](operations.md) | Credentials, monitoring, sizing, upgrades, and backups |
| [testing.md](testing.md) | Simulation, storage tests, end-to-end tests, and performance goals |

If two documents disagree, the part's specification takes precedence and this overview is corrected. External platform behavior and limits cited below were checked on 2026-12-26.

## Purpose

stepwell is a standalone service that runs graphs of tasks against slow, rate-limited, or unreliable external services. It is deployed, upgraded, and scaled separately from the application that submits work to it, and drives each graph to completion across crashes, retries, and duplicate messages.

It is built for workloads where:

- One job fans out into hundreds or thousands of small tasks.
- Concurrent jobs share a bottleneck, such as an external API account with a cap on concurrent requests.
- An input changes after a run finishes, and only the affected tasks should run again.
- The application must record an outcome, such as metered usage, exactly once per finished task.

### Goals

- Task dependencies, parallel execution, retries, timeouts, cancellation, and partial re-runs
- Shared concurrency pools with priority classes and fair sharing across owners
- Pure state machines whose correctness can be tested without databases or network infrastructure
- Minimal operational overhead: no servers to manage on Cloudflare; elsewhere, a single binary backed by local SQLite files, or multiple instances sharing an existing PostgreSQL or MySQL database

### Non-goals

- Replaying execution history to run arbitrary code durably
- A workflow definition language or visual editor
- Dependencies across separate graphs
- Exactly-once side effects in external systems, which an engine cannot guarantee on its own
- Built-in cluster membership or replication; multiple server instances coordinate only through their shared database

## Terms

| Term | Meaning |
|---|---|
| Graph | A set of tasks and the dependencies between them, representing one job |
| Task | A unit of work with a key, a `kind`, and an opaque payload that the engine never inspects |
| Generation | The revision of the graph that last made the task run. It increases each time an amendment forces the task to run again |
| Incarnation | The time at which a graph was created. It tells apart graphs that used the same ID one after the other |
| Checkpoint | A small value that an attempt saves for the next attempt of the same generation |
| Attempt | One execution of a task, authorized by a secret run token; some failed or unstarted attempts do not count as a try |
| Lease | The deadline by which a started attempt must send a heartbeat or report its outcome |
| Pool | A shared resource with a concurrency limit |
| Slot | Permission from a pool to run one attempt |
| Owner | The account or principal used to measure fair sharing, such as a user account |
| Event | A sequence-numbered record emitted by a graph to tell the application what happened |
| Application | The program that submits and amends graphs and consumes events |
| Executor | The program that receives or claims attempts, runs task work, and reports outcomes |
| Host | The runtime layer that drives storage transactions, timers, and message delivery around the core |

## Services

```
┌─────────────┐  submit, amend   ┌──────────────────────┐   attempts   ┌─────────────┐
│ application │ ───────────────▶ │       stepwell       │ ───────────▶ │  executors  │
│             │ ◀─────────────── │   graphs and pools   │ ◀─────────── │             │
└─────────────┘      events      └──────────────────────┘   outcomes   └─────────────┘
```

| Service | Scales with | Deployed by |
|---|---|---|
| Application | User requests | The application's team |
| stepwell | Active graphs | Whoever operates the engine |
| Executors | Waiting work and pool capacity | The application's team |

Running these as three separate deployments addresses three operational constraints:

- Deploying the application must not disturb running graphs. On Cloudflare, graphs live in Durable Objects, and redeploying a Worker [resets its active Durable Objects](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/) within five minutes by default. Persisted state survives, but open connections and in-progress work inside the object do not, so the engine needs its own Worker deployment.
- An application outage must not stop its graphs. The engine keeps advancing active graphs while the application is down and retains emitted events until the application returns to acknowledge them.
- Executors have a different resource profile from the engine. Executors block on slow upstream services or do heavy work such as media processing, whereas the engine only commits small state transitions.

Because the application and the engine live in separate services, they cannot share a database transaction. The engine commits state transitions on its own, and the application learns about outcomes shortly afterward through events that it [processes idempotently](protocol.md#events).

### Scaling the engine

Each graph and each pool is an independent state machine. They coordinate only by passing messages, with no central scheduler holding global state.

Adding more concurrent graphs spreads load horizontally. On Cloudflare, each graph and each pool runs in its own Durable Object, which the platform places and starts on demand. On the standalone server with PostgreSQL or MySQL, any instance can lock and advance any graph or pool, so adding instances scales throughput until the database becomes the bottleneck.

A single large graph is not sharded across nodes. On Cloudflare, one Durable Object has a [soft limit of 1,000 requests per second](https://developers.cloudflare.com/durable-objects/platform/limits/); a 10,000-task graph finishing in 20 minutes generates roughly 35 requests per second at four messages per task, well below that ceiling. A busy pool stays in a single state machine for the same reason: it exchanges only a few messages per slot, and its traffic is bounded by the capacity of the resource it protects.

### Hosts

| | Cloudflare | Server with SQLite | Server with PostgreSQL or MySQL |
|---|---|---|---|
| Package | `stepwell-cloudflare`, deployed as its own Worker | `stepwell-server`, one executable | The same executable |
| Runs on | Cloudflare | A VM or container with a persistent local disk | VMs or containers without a persistent local disk |
| Instances | Managed by the platform | One | Any number |
| Single writer | One Durable Object per graph or pool | In-process owner per database file | A [row lock](storage-shared.md#one-writer-at-a-time) |
| Timer | The Durable Object alarm | In-process timer | [Due rows](storage-shared.md#timers) in the database |
| Attempts reach executors through | Queues | Long polling | Long polling and a [dispatch table](storage-shared.md#dispatch) |
| Events reach the application through | A service binding or HTTP | HTTP | HTTP |
| Fits | Applications on Cloudflare | Development, one machine | High availability, Kubernetes |

The standalone server selects its storage backend from a single connection setting (`sqlite:<directory>`, `postgres://…`, or `mysql://…`). There is no tool to migrate active graphs from one backend to another; to switch databases, bring up a new engine deployment for new graphs and let existing graphs drain on the old one.

## Structure

The core is a library of pure functions that performs no I/O, reads no clock, and generates no random numbers:

```
new(events, time, random number)
step(rows) → load { changes, rows to read }  or  commit { changes, commands, replies }
```

To process incoming messages or a timer, the host opens a transaction and creates a state machine with the events, the current time, and a random number. It then calls `step` repeatedly, writes the row changes that the core returns, and reads the rows that it asks for, until the core says that the transaction is complete. After the commit, the host sends the messages and sets the timer. [core.md](core.md#interface) defines the types, and [storage.md](storage.md#how-a-transition-is-stored) walks through a transaction.

| Crate | Contents | Depends on |
|---|---|---|
| `stepwell-core` | State machines for graphs and pools | Only libraries for SHA-256 and HMAC |
| `stepwell-protocol` | Public protocol message types and event signatures | Nothing |
| `stepwell-host` | What both hosts do in the same way: routing, tokens, checking requests, responses, logs | `core`, `protocol` |
| `stepwell-sqlite` | SQLite schemas, queries, and migrations | `core` |
| `stepwell-shared` | PostgreSQL and MySQL schemas, queries, and migrations | `core` |
| `stepwell-cloudflare` | Cloudflare Worker host | `host`, `sqlite` |
| `stepwell-server` | Standalone server host | `host`, `sqlite`, `shared` |
| `stepwell-sim` | Fault-injecting simulator that checks the [invariants](#invariants) | `core` |
| `stepwell` | SDK for applications and executors | `protocol`; `core` and `host` only for the feature `testing` |

The database crates also use `stepwell-sim` as a development dependency, so that each can run the simulator against its own storage.

## Tasks

```
blocked ──▶ ready ──▶ granted ──▶ running ──▶ succeeded
   │          ▲          │           │
   │          ├──────────┘           ├──────▶ failed
   │          ├──────────────────────┤
   │          └────── retry_wait ◀───┘
   └──▶ skipped
```

Canceling a graph moves every task that has not yet finished to `canceled`.

| State | Meaning | Leaves when |
|---|---|---|
| `blocked` | Waiting for dependencies | The last dependency finishes |
| `ready` | Waiting for a pool slot | The graph assigns it a slot |
| `granted` | Slot assigned and attempt dispatched to executors, or waiting for a [job outside](protocol.md#jobs-outside) | An executor starts, or five minutes pass without a start. For a job outside, only its time limit ends this state |
| `running` | An executor has started the attempt | The executor reports an outcome, or the lease expires |
| `retry_wait` | Waiting for its [delay](protocol.md#delays) before the first attempt, or for the backoff before the next one | The delay elapses |
| `succeeded` | A result was accepted | An amendment changes the task or something it depends on, or reruns it |
| `failed` | Tries or the 1,000 attempts were exhausted, or the error is permanent | An amendment changes the task or something it depends on, or reruns it |
| `skipped` | An upstream dependency did not succeed | An amendment changes the task or something it depends on, or reruns it |
| `canceled` | The graph was canceled | Never |

Each dependency edge specifies when it unblocks the downstream task:

- **`succeeded`:** the task runs only if the dependency succeeds; if the dependency fails or is skipped, this task is skipped as well.
- **`settled`:** the task unblocks once the dependency finishes (whether it succeeded, failed, or was skipped) and can inspect that outcome, so a failure in one branch does not have to fail the whole graph.

A graph becomes settled once all of its tasks have finished.

## Rules

1. **State transitions are atomic.** Accepting an outcome, unblocking dependent tasks, and recording events happen in a single database transaction, with no external calls inside it.
2. **Pending commands are recoverable from stored rows.** Every unsent or unacknowledged message is backed by a row whose `wake_at` timestamp schedules a resend. If a host crashes right after committing, the next timer tick regenerates and sends the message.
3. **Messages are idempotent.** Every message may arrive twice, and handling a duplicate leaves state unchanged.
4. **At most one executor is admitted per attempt.** An executor asks the engine to start an attempt before doing any work, and only the first caller is admitted.
5. **Late successes are accepted if still relevant.** As long as the task has not finished and the attempt belongs to its current generation, the engine accepts a success report even after the attempt's lease expired or a newer attempt started, which avoids paying twice for completed work.
6. **Late failures are ignored.** A failure report affects a task only when it comes from the current attempt.
7. **Lost started attempts consume a try; unstarted attempts do not.** Counting started attempts that vanish prevents an input that crashes executors from retrying forever. An attempt that expires before any executor starts it never read the input, so it does not count against the try limit. Neither does an attempt that ran out of time [while the engine itself was away](core.md#after-an-interruption).
8. **Executors stop working before their lease expires.** Pools rely on lease expiry to know when capacity is free; an executor that kept working past its lease could cause the pool to over-allocate a slot still in use.

## Partial re-runs

Each task is identified across the life of its graph by its key. Whether an existing result remains valid after an amendment is determined by `inputs_hash`, which covers the task's kind, payload, and dependency conditions together with the final state and result digest of each dependency.

When an amendment is applied:

1. Every task whose kind, payload, or dependencies changed, every task listed in `rerun`, and any task that depends on it directly or transitively, moves back to `blocked` at a new generation. In-flight attempts from the older generation are marked superseded, and their executors are told to stop on their next heartbeat.
2. Once an affected task's dependencies finish and it becomes ready, the engine computes its new `inputs_hash`. If that hash matches the one that produced the task's stored result, the task immediately succeeds with the stored result without running an attempt; otherwise the engine schedules it to run.

Checking `inputs_hash` when a task becomes ready keeps changes from propagating past tasks whose output did not change. If a re-run task produces the same result digest as before, downstream tasks match their previous hashes and reuse their stored results.

An amendment can also force a task to run again even when nothing about it changed. The engine then discards the hash of the stored result, so the result cannot be reused.

The same comparison works across graphs. An application that keeps the results of a graph can submit them [with the tasks of a new one](protocol.md#results-from-before), and only tasks whose inputs differ run. A graph can therefore be deleted and continued later.

## Pools

### Demand and grants

Graphs report aggregate demand to pools rather than queuing individual tasks there. Each report carries a sequence number and tells the pool how many tasks the graph currently has ready in each priority class, which slots it still holds, and which slots it has released. Because each report replaces the previous one, the pool ignores out-of-order sequence numbers and tolerates lost or repeated reports without extra recovery steps. Tracking counts rather than tasks also keeps pool state to a single demand row per priority class per graph, even when thousands of tasks are ready.

The pool responds by granting slots to the graph, and the graph decides which ready task uses a slot when the grant arrives. If an amendment removes the need for a slot in the meantime, the graph releases the unused slot back to the pool.

### Which graph gets the next slot

When a pool allocates capacity, it applies five rules:

1. **Priority class.** Demand in the most urgent priority class is served ahead of less urgent classes.
2. **Fair sharing.** Within a class, owners take turns, so one large graph cannot starve other owners. An owner goes to the end of the line after each grant, and a new owner starts there too. Among multiple graphs belonging to an owner, the oldest graph is served first. How long its tasks have waited does not matter: the last tasks of a graph may just come back from a retry, and must not wait until a newer graph has finished. For the same reason, an old graph that is amended goes before newer ones.
3. **Reserved slots.** A class can reserve slots. Less urgent classes cannot use them, while more urgent ones can, ensuring urgent work starts immediately even when bulk work saturates the rest of the pool.
4. **Limit per owner.** A pool can limit how many slots one owner has at the same time, in all classes and graphs together.
5. **Rate.** A pool can limit how many slots it grants in a period, such as 600 in any minute.

Fair sharing decides who gets the next free slot, but it cannot free a slot. An owner that is alone in a pool gets every slot, and if its tasks take 30 minutes, the next owner waits that long. `max_per_owner` prevents this. It is a hard limit, not a preference: while only owners that have reached it are waiting, the remaining slots stay free. The difference between `capacity` and `max_per_owner` is what a new owner finds free when another one keeps the pool busy.

Many services limit the number of requests per minute and not how many run at the same time. With `capacity` alone, short tasks exceed such a limit, the service answers with `throttled`, and the pool searches for a capacity that fits by failing again and again. With a `rate`, the pool hands out slots only as fast as the service accepts requests. Executors usually start an attempt within a second. If none are free, granted attempts wait for up to five minutes and can then start together, so `capacity` is still the limit for a burst. The limit holds for any period of this length, not only for full minutes, because services count in different ways. The pool counts in [parts of the period](core.md#rate) instead of storing every grant, which costs 5% of the rate and keeps its state small.

Within a graph, ready tasks of the same class receive slots in submission order.

### Slot lifetime

Each granted attempt is governed by two time limits:

- **Before start:** an executor has five minutes to pick up and start the attempt. If the initial dispatch message is lost, the engine resends it after 30 seconds and then at increasing intervals.
- **After start:** the attempt holds a lease extended by heartbeats, up to a hard cap of `max_attempt_ms` from the pool's configuration. The lease lasts 60 seconds, or three minutes if `max_attempt_ms` is above five minutes. A longer lease needs fewer heartbeats and survives longer outages, but the loss of an executor is noticed later, which matters less when the work itself takes long.

The graph releases the slot when the attempt reports an outcome, fails to start within five minutes, or lets its lease expire (because the executor must have stopped by then). If the graph never answers, the pool reclaims the slot two minutes after the sum of both limits. A graph that receives a grant too late to finish within this time returns the slot unused.

### Reaction to the resource

| Signal | Reaction |
|---|---|
| `throttled` | Working capacity drops by 30% (at most once every 5 seconds) and recovers by 5% of full capacity (at least one slot) every 30 seconds without throttling |
| 10 `unavailable` without a success in between | The circuit breaker trips, pausing grants for 30 seconds before [trying again](core.md#probing) with a single attempt. A failed trial trips it again and doubles the pause, capped at 5 minutes. The first sign that the service answers opens the pool. Until then, the number of trials doubles every minute, so long tasks do not hold up recovery |
| `operator` | The pool stops granting slots until an operator resumes it |

While a pool is paused or stopped, waiting tasks remain `ready` and consume no tries.

## Errors and retries

Executors classify every failed attempt, and the error class determines how the task and pool respond:

| Class | Example | Task | Counts as a try |
|---|---|---|---|
| `transient` | Broken connection, server error | Retry after a delay | Yes |
| `throttled` | Rate limit | Retry after a delay | No |
| `unavailable` | Outage of the upstream service | Retry after a delay | No |
| `permanent` | Invalid or rejected input | Fail | Yes |
| `operator` | Expired credentials, exhausted balance | Return to `ready` | No |
| `lost` | The executor disappeared. Assigned by the engine | Retry after a delay | Yes |
| `timeout` | The attempt has reached `max_attempt_ms` | Retry after a delay | Yes |
| `interrupted` | The executor is replaced or shuts down | Retry at once | No |

Retry delays are chosen randomly between zero and `min(60 s, 1 s × 2^n)`, where `n` is the number of attempts started earlier in this generation, whether or not they counted as a try. After `throttled` and `unavailable`, they grow up to 10 minutes. If the executor reports `retry_after_ms`, the delay is never shorter than that value.

Two limits end a task that never succeeds:

- `max_tries`, 5 by default, limits the attempts that count as a try.
- `max_attempts`, 50 by default, limits all started attempts of a generation. One request can make a healthy service answer with 503 again and again, and none of these attempts counts as a try. Without this limit, it would be repeated, and perhaps paid for, without end. A lower value suits expensive requests, and a higher one suits work that has to survive an outage of many hours.

## What is and is not guaranteed

| Guaranteed | Not guaranteed |
|---|---|
| Each generation of a task accepts at most one result | An external service is called at most once |
| An accepted result is never lost | Canceling a graph avoids the cost of attempts already running |
| Events match committed transitions and arrive in order within each graph | Events are delivered at most once |
| Pool capacity limits hold while executors meet their [obligations](protocol.md#obligations-of-an-executor) | Capacity limits hold for executors that violate those obligations |

If an external service finishes a request but the connection drops before the response arrives, the next attempt will repeat the call. If the service recognizes repeated requests by a key, executors should derive that key from the graph, its incarnation, the task, and the generation, which all attempts of a generation share. The SDK does this with [`idempotency_key`](sdk.md#executor). A service that reports the end of a job later does not need an executor that waits: the task [waits without one](protocol.md#jobs-outside) and keeps its slot. For a long job at an external service, an executor saves the job's number as a [checkpoint](protocol.md#attempt-requests), and the next attempt waits for the same job.

## Recovery

Each graph or pool needs only one timer, set to the earliest `wake_at` timestamp among its stored rows. On PostgreSQL and MySQL, that timestamp lives in an indexed column polled by every server instance, so timers cannot be lost independently of the database. On Cloudflare and the SQLite server, timers live outside the graph or pool database and need a fallback in case a timer never fires: both hosts keep a [catalog](storage-sqlite.md#catalog-database) of all graphs and pools, enter each new graph before confirming its submission, and wake every graph or pool whose timer should have fired more than five minutes ago. The catalog knows the timer from the last check, which is at most a day old, so the repair can take that long.

Three Cloudflare platform behaviors shape the Cloudflare host:

- A Durable Object supports [one alarm](https://developers.cloudflare.com/durable-objects/api/alarms/) at a time. Alarms run at least once and retry at most six times after an uncaught exception, so the alarm handler catches errors internally and always schedules the next alarm.
- Cloudflare Queues deliver messages [at least once](https://developers.cloudflare.com/queues/reference/delivery-guarantees/), which rules 3 and 4 already assume.
- A Queue consumer invocation has a [15-minute limit](https://developers.cloudflare.com/queues/platform/limits/) and can make [32 calls to other Workers](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/#limits). Heartbeats are rare enough for this, and the SDK shares the calls out between the messages of a batch. Longer tasks need [another kind of executor](cloudflare.md#long-tasks).

## Upgrades

A new engine release resumes active graphs directly from their stored rows because engine state lives in database columns and is never rebuilt by replaying history. Database schemas carry [versions](storage.md#versions) so two consecutive releases can run side by side during a rolling deployment and a release can be rolled back one step.

Applications and executors upgrade independently of the engine because the protocol only makes additive changes [within a major version](protocol.md#compatibility). Task `kind` names belong to the application: to ship an incompatible change to a task's payload or behavior, introduce a new name such as `render.v2` while existing executors finish tasks of the older kind.

## Invariants

The simulator checks six safety properties after every step:

1. A generation of a task accepts at most one result.
2. Unexpired slots never exceed a pool's capacity, and no owner is granted more than the pool's limit per owner.
3. Every task that has succeeded, failed, or been skipped has exactly one event for its generation, and event sequence numbers have no gaps.
4. Applying the same incoming event twice produces the same state as applying it once.
5. Every pending outbound message has a stored row that will regenerate it on timer expiry.
6. At most one executor is admitted per attempt.

Once fault injection stops and simulated time advances, the simulator checks four liveness and equivalence properties:

7. Every graph settles or is canceled.
8. Every ready task is eventually granted a slot.
9. Every emitted event is eventually acknowledged.
10. After an amendment, task results match those of a fresh graph run with the amended definition and deterministic executors.

The same seeded runs execute against [every supported database](storage.md#tests-for-every-database) and must end in the same state.

## Alternatives considered

- **[Temporal](https://temporal.io)** runs arbitrary workflow code durably by replaying execution history, which requires operating a Temporal cluster and its database. It fits organizations where many teams write varied, long-lived workflows in general-purpose code.
- **[Cloudflare Workflows](https://developers.cloudflare.com/workflows/)** is managed and simpler for linear multi-step jobs. However, a single run is capped at [10,000 steps by default and 25,000 at most](https://developers.cloudflare.com/workflows/reference/limits/), concurrency limits count workflow instances rather than individual outbound calls, and the Rust SDK [does not support it yet](https://github.com/cloudflare/workers-rs/issues/663).
- **A standalone job queue** handles independent jobs well but leaves dependency tracking, partial re-runs, and cross-job fairness to application code.
- **An embedded library** inside the application was the initial version of this design. Sharing the process allowed a single database transaction with application tables, but every application deployment interrupted active runs and neither side could scale independently.

## Decisions

| Question | Decision |
|---|---|
| Library or service? | Separate service; both hosts embed the shared core library |
| Who runs SQL? | Only the hosts, through one storage crate per database |
| Why no ORM? | The compiler and the databases [check plain SQL](storage.md#statements) without one, and no library covers all databases and hosts |
| Which databases? | SQLite, PostgreSQL, and MySQL. Supporting another database requires its own schema, migrations, and simulator tests, and further databases would add little |
| Where does execution history go for analysis? | To the application via the event feed; the application can forward it to an analytical store |
| How is state encoded? | Explicit columns with permanent integer codes, never serialized structs |
| How do graphs grow? | Only through amendments submitted by the application |
| How large may a graph be? | Up to [20,000 tasks](storage.md#limits); larger jobs split work across multiple graphs |
| How are results compared? | By content digest, either supplied by the executor or computed from the result |
| How is a repeated amendment recognized? | By a stored hash of the request for each revision, so callers need no extra key |
| Can a pool be deleted? | No. Checking whether a pool exists would otherwise race with deletion, and an unused pool costs almost nothing |
| Why no queue as a sink? | Queues do not preserve message order, which applications rely on. An application can forward events to a queue itself |
| Does the server terminate TLS? | No. A proxy in front of it does this better |
