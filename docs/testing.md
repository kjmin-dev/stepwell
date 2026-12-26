# Testing

This document specifies how stepwell is tested. A state machine that recovers from every failure can only be trusted if the failures are produced on purpose. Nothing here is implemented yet.

| Level | Question | Runs |
|---|---|---|
| [Unit and fixture tests](#unit-and-fixture-tests) | Does a single transition follow [core.md](core.md)? | For every change |
| [Simulation](#simulation) | Do the invariants hold under faults? | For every change, longer at night |
| [Storage tests](#storage-tests) | Does every database behave like the in-memory model? | For every change |
| [End-to-end tests](#end-to-end-tests) | Do the real hosts work, including during crashes and upgrades? | For every change to a host, and before a release |
| [Performance](#performance) | Is the engine fast enough? | Before a release |

## Unit and fixture tests

- Every row in the tables of [core.md](core.md) has a test named after it.
- Unit tests verify all [test vectors](core.md#test-vectors).
- `fixtures/protocol/v1/` holds an example of every request, response, event, and error. A test decodes and re-encodes each one and compares the output.
- Property tests check validation using random graphs with cycles, missing dependencies, and sizes near every limit.

## Simulation

`stepwell-sim` runs several graphs, several pools, an application, and executors in one process, with a simulated network and clock. Each run is completely determined by its seed.

### Faults

Each run picks a random probability for each fault, so some runs have almost no faults and others have many.

| Fault | Implementation |
|---|---|
| Message lost, repeated, delayed, or overtaken by another | Applies to reports, grants, dispatches, pushes, and all executor requests and responses. Delays reach up to 400 s, longer than every margin |
| Host crash | The transaction commits, but its commands are lost |
| Transaction failure | The transaction rolls back and the event is retried |
| Timer lost | The timer fires only on the next sweep |
| Executor crash | The executor stops without reporting an outcome |
| Slow executor | The executor runs until its lease or maximum duration expires, and possibly reports a success afterwards |
| Misbehaving service | Failures of every class |
| Restart from a backup | All units roll back to an earlier state at once, followed by `Recover` |

The application submits graphs with random dependencies, amends them at random times, cancels them, deletes them, and reuses the same IDs. An operator changes capacities and resumes stopped pools. `FOLLOW_UP_ROWS` is lowered to 4 in half of the runs, because a limit of 1,000 would rarely be reached.

### Checks

After each step, the simulator checks the [invariants](design.md#invariants) and row consistency:

- `open_tasks` and `deps_left` agree with the task states.
- A `granted` or `running` task has a current attempt in the same state, a slot in use, and a timer.
- A slot in use belongs to a current attempt or has a `wake_at`.
- A `blocked` task without open dependencies has a `wake_at`, as does any unconfirmed pool link.
- The number of executors actively working according to their own clocks never exceeds the highest capacity that the pool has had, because attempts that are already running may continue after a reduction. The simulator measures this directly on the simulated executors rather than deriving it from engine rows.

After some time, all faults stop. A simulated operator still resumes stopped pools. The run must then come to rest: all graphs settled or canceled, all events acknowledged, no slots in use, and no demand left. **A run that ends in any other way is a failure**, even if nothing remains scheduled. A passing run is worthless if its checks were never reached, so the simulator counts how often each kind of transition, fault, and comparison occurred, and CI fails if any of them never did.

In half of the runs, executors compute their results from the payload and inputs, and no error is final. At the end, each graph is compared against a fresh graph computed from the same definition. Results, digests, and states must be equal.

### Testing the tests

A set of deliberate errors is maintained as patches. Each patch must make the simulator or a unit test fail:

| Error | Found by |
|---|---|
| Ignore `last_slot` | Simulation |
| Release the slot of a superseded attempt at once | Simulation |
| Admit a second executor | Simulation |
| Store a follow-up without `wake_at` | Simulation |
| Apply a report with an old `seq` | Simulation |
| Reuse a result without comparing hashes | Simulation |
| Keep `result_hash` after a `rerun` | Simulation |
| Accept a result of an older generation | Simulation |
| Count generations from 1 for each task | Simulation |
| Accept a grant of any age | Unit test |
| Ignore the incarnation in the pool | Unit test |

### Reproducing a failure

A failed run prints its seed and the last 50 steps, and `cargo run -p stepwell-sim -- --seed <seed>` replays it. The simulator then shrinks the failure by removing graphs, tasks, and faults while the run still fails, and prints the minimal case. Every seed that finds an error is added to a regression list that runs on every change.

### Check of the design

Before the transitions in core.md were written down, they were tested with a small JavaScript model implementing the faults and checks above, except for transaction failures. On 2026-12-26, the final version of the model completed 114,500 runs without a violation and compared 97,818 graphs against freshly computed ones. The model caught two errors in earlier versions of the rules: removing and re-adding a task repeated a generation, and a pool with all slots reserved never served the other classes. The model is not part of this repository and does not replace the simulator.

## Storage tests

`stepwell-sim` accepts any implementation of this trait. Synchronous databases implement it without waiting.

```rust
pub trait Store {
    async fn transact<U: Unit>(&mut self, id: &UnitId, event: U::Event, context: Context)
        -> Result<Committed<U>, StoreError>;
    async fn dump(&mut self) -> Dump;
}
```

- The same seeds run in memory and against every database. After each run, `dump` returns all rows in a defined order, and the database dump must equal the in-memory dump.
- On the shared databases, eight concurrent workers operate on the same units over separate connections, and connections are dropped at random.
- Query plans for ready tasks, due tasks, dependents, timers, and claims are checked against the expected indexes.
- Every released schema is migrated and tested, as described in [storage.md](storage.md#tests-that-enforce-this).

| Database | In CI |
|---|---|
| SQLite | In-process |
| SQLite in Durable Objects | Local Cloudflare runtime |
| PostgreSQL 18 and 19, MySQL 9.7 and 26.10 | Service containers |

## End-to-end tests

A single test program runs against every host. It submits a graph of 2,000 tasks (20,000 before a release) across three pools, while test executors fail 5% of attempts. While the graph is running, the test:

1. Kills the engine or one of its instances. On Cloudflare, it redeploys the Worker.
2. Makes the application unavailable for one minute.
3. Amends the graph twice.
4. Replaces the engine with the previous release and then with the current one.

The graph must settle, the application must have recorded every finished generation of each task exactly once, and concurrent attempts must never exceed pool capacity.

Additional tests cover interrupting the migration command after each step, running `recover` after a backup restore, and the shutdown sequence.

## Performance

The targets below are goals for 1.0; none have been measured yet because the engine is not implemented. Each release publishes its results alongside the hardware used and the commands to reproduce them.

| Scenario | Goal |
|---|---|
| Submitting a graph with 20,000 tasks | Less than 5 s on every host |
| Amending one task in that graph | Less than 2 s |
| Tasks per second in one graph and one pool, with no-op executors | 100 on Cloudflare; 200 on SQLite, PostgreSQL, and MySQL |
| Tasks per second across 50 graphs and 10 pools, 3 instances | 1,000 on PostgreSQL and MySQL |
| Time from ready to dispatched when a slot is free, 99th percentile | 500 ms |
| 1,000 graphs waiting on a single pool | At least half the rate of a single graph |
| Standalone server memory with 1,000 active graphs | Less than 512 MB |

Reference hardware for the standalone server and for each database is 4 virtual CPUs, 8 GB of memory, and a local SSD.

## Before a release

- Ten million simulated runs in total, spread across at least three different days
- All storage and end-to-end tests on all supported versions
- The performance tests, compared against the previous release. Any result more than 10% worse requires an explanation in the changelog
- For 1.0, a seven-day run on each host under constant load with one injected failure per hour
