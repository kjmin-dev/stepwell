# Testing

This document specifies how stepwell is tested. A state machine that recovers from every failure can only be trusted if the failures are produced on purpose.

| Level | Question | Runs |
|---|---|---|
| [Unit and fixture tests](#unit-and-fixture-tests) | Does a single transition follow [core.md](core.md)? | For every change |
| [Simulation](#simulation) | Do the invariants hold under faults? | For every change, longer at night |
| [Storage tests](#storage-tests) | Does every database behave like the in-memory model? | For every change |
| [End-to-end tests](#end-to-end-tests) | Do the real hosts work, including during crashes and upgrades? | For every change to a host, and before a release |
| [Performance](#performance) | Is the engine fast enough? | Before a release |

## Unit and fixture tests

- Unit tests cover the transitions in [core.md](core.md). Their names state the rule that they check.
- Unit tests verify all [test vectors](core.md#test-vectors).
- `fixtures/protocol/v1/` holds an example of every request, response, event, and error. A test decodes and re-encodes each one and compares the output.
- Unit tests check validation with cycles, missing dependencies, and values at the limits.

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
| Database of one graph fails | For up to 30 minutes, the graph answers nobody, while its pools go on |
| Executor crash | The executor stops without reporting an outcome |
| Slow executor | The executor runs until its lease or maximum duration expires, and possibly reports a success afterwards |
| Misbehaving service | Failures of every class |
| Restart from a backup | All units roll back to an earlier state at once, followed by `Recover` |

Every second name differs from another one only in the case of a letter, and all contain the character `@`, because databases treat both in different ways. The application submits graphs with random dependencies, amends them at random times, cancels them, deletes them, and reuses the same IDs. An operator changes capacities, limits per owner, and rates, and resumes stopped pools. In some runs, attempts take many minutes in larger pools, and all services are down for a while, so that pools recover while their trials are still running. `FOLLOW_UP_ROWS` is lowered to 4 in half of the runs, because a limit of 1,000 would rarely be reached. `FOLLOW_UP_BYTES` is lowered to 30 in half of them, independently. For the same reason, a timer handles only one task in half of the runs, and `RESOLVE_BATCH` is lowered to a number from 1 to 5 in half of them. A timer also shares every fifth transaction with other events, although nothing may be due. In some runs, the application cancels a graph at the moment when its last task finishes.

### Checks

After each step, the simulator checks the [invariants](design.md#invariants) and row consistency:

- `open_tasks` and `deps_left` agree with the task states.
- A `granted` or `running` task has a current attempt in the same state, a slot in use, and a timer.
- A slot in use belongs to a current attempt or has a `wake_at`.
- A task with a delay becomes ready when it is over, and not before. A new delay counts from the same moment.
- `tries` and `attempts` of a task agree with its attempts and stay within `max_tries` and `max_attempts`.
- An executor that starts an attempt gets the newest checkpoint of its generation that the engine has confirmed.
- A `canceled` graph has at least one `canceled` task, because a graph without open tasks settles.
- A `blocked` task without open dependencies has a `wake_at`, as does any unconfirmed pool link.
- The number of executors actively working according to their own clocks never exceeds the highest capacity that the pool has had, because attempts that are already running may continue after a reduction. The simulator measures this directly on the simulated executors rather than deriving it from engine rows.
- A pool grants no slots beyond its current limit. A `probing` pool at most doubles its trials, and only after all of them were held and a minute has passed. If it could add trials, it does so or has a timer.
- No slot is granted to a graph while an older graph of the same owner waits in the same class.
- No slot is granted to an owner beyond `max_per_owner`, and an `open` pool without reservations leaves a slot free only if no other owner is waiting, or if its rate is used up.
- A pool grants no more slots in any period than its rate allows. The simulator remembers the time of every grant. A pool that holds tasks back has a timer.

After some time, all faults stop. A simulated operator still resumes stopped pools. The run must then come to rest: all graphs settled or canceled, all events acknowledged, no slots in use, and no demand left. **A run that ends in any other way is a failure**, even if nothing remains scheduled. A passing run is worthless if its checks were never reached, so the simulator counts how often each kind of transition, fault, and comparison occurred, and CI fails if any of them never did.

In half of the runs, executors compute their results from the payload and inputs, and no error is final. At the end, each graph is compared against a fresh graph computed from the same definition. Results, digests, and states must be equal.

### Testing the tests

`scripts/mutations.mjs` puts one deliberate error at a time into a copy of the core. Each one must make the simulator or a unit test fail, for example:

| Error | Found by |
|---|---|
| Ignore `last_slot` | Simulation |
| Release the slot of a superseded attempt at once | Simulation |
| Handle a due task without its attempt | Simulation |
| Cancel a graph after its last task has finished | Simulation |
| Admit a second executor | Simulation |
| Store a follow-up without `wake_at` | Simulation |
| Apply a report with an old `seq` | Simulation |
| Reuse a result without comparing hashes | Simulation |
| Keep `result_hash` after a `rerun` | Simulation |
| Accept a result of an older generation | Simulation |
| Extend a lease beyond the deadline of its attempt | Simulation |
| Let the timer of a running task come after its lease | Simulation |
| Resolve all tasks in one transaction | Unit test |
| Resolve a task before its dependency is stored | Simulation |
| Count generations from 1 for each task | Simulation |
| Ignore the limit of an owner | Simulation |
| Let an owner at its limit block the others | Simulation |
| Serve the newest graph of an owner first | Simulation |
| Grant more slots than the rate | Simulation |
| Forget the slots of a rate too early | Simulation |
| Forget the slots of a rate when its period gets shorter | Simulation |
| Hold tasks back without a timer | Simulation |
| Add trials before the wait is over | Simulation |
| Accept a grant of any age | Simulation |
| Run a task again if its result is beyond `FOLLOW_UP_BYTES` | Unit test |
| Ignore the incarnation in the pool | Simulation |
| Ignore the delay of a task | Simulation |
| Start the delay of a task again when it changes | Simulation |
| Ignore `max_attempts` | Simulation |
| Bring back an older checkpoint | Simulation |
| Use the checkpoint of an earlier generation | Simulation |
| Count an interruption as a try | Simulation |

### Reproducing a failure

A failed run prints its seed and the last 50 steps, and `cargo run -p stepwell-sim -- --seed <seed>` replays it. The simulator then shrinks the failure by removing graphs, tasks, and faults while the run still fails, and prints the minimal case. An error that a seed has found gets a unit test for the rule that was broken, because the meaning of a seed changes with the simulator.

### Check of the design

Before the transitions in core.md were written down, they were tested with a small JavaScript model implementing the faults and checks above, except for transaction failures. On 2026-12-26, the final version of the model completed 114,500 runs without a violation and compared 97,818 graphs against freshly computed ones. The model caught two errors in earlier versions of the rules: removing and re-adding a task repeated a generation, and a pool with all slots reserved never served the other classes. The model is not part of this repository and does not replace the simulator.

## Storage tests

`stepwell-sim` accepts any implementation of its trait `Database`, which runs the events of one transaction and returns all rows of a graph or pool.

- The same seeds run in memory and against every database at the same time. Every transaction must have the same outcome, and all rows are compared for every tenth transaction and at the end of a run. Some transactions are rolled back first and then repeated. A page of every list is compared as well.
- A graph with several megabytes of results is read page by page. Every page must be the same as in memory, and the tests count the bytes that the database returns for it.
- On the shared databases, two instances change the same pool at the same time, and a migration is interrupted at different moments and started twice at once.
- Every [statement](storage.md#statements) is prepared on every database, also those that the simulator rarely reaches. The database tells which table and column each part of the result comes from, and the test compares that and the types with what the code reads. Statements in the wrong place, swapped columns, and columns that do not exist have to be found.
- The columns that the core knows are compared with every schema: names, types, keys, and whether they can be `NULL`.
- On SQLite and PostgreSQL, the plan of every statement is checked. A statement with parameters has to find its rows through an index, except in tables that have only a few rows. MySQL plans depend on the number of rows, so only the performance test covers them.
- Each statement for SQLite runs several times with different values and must not be compiled again.
- Every released schema is migrated and tested, as described in [storage.md](storage.md#tests-that-enforce-this).

| Database | In CI |
|---|---|
| SQLite | In-process |
| SQLite in Durable Objects | Only through the end-to-end test on the local Workers runtime |
| PostgreSQL 18 and 19, MySQL 9.7 and 26.10 | Service containers |

## End-to-end tests

### On the standalone server

The tests in `crates/stepwell-server/tests` start the real executable and use it through the SDK. They run on SQLite, and with `STEPWELL_TEST_STORAGE` on a shared database. One of them, `interruptions.rs`, runs a graph of 600 tasks (`STEPWELL_TEST_TASKS` sets another number) across three pools while attempts fail 5% of the time. During the run, the test:

1. Kills the server three times. With a shared database, a second instance stays alive.
2. Closes all connections to a shared database, again and again.
3. Lets the application refuse events for a while.
4. Amends the graph twice.

The graph must settle, the application must have received every finished generation of each task as one event, and concurrent attempts must never exceed the capacity of a pool.

Unit tests of the server cover events that arrive before their unit is restored. Other tests cover restoring a backup with `recover`, changing the configuration while the server runs, an attempt that its executor loses, and the shutdown sequence.

### On Cloudflare

`scripts/cloudflare.mjs` runs the engine and the example application on the local Workers runtime. It first starts the engine without its sink, as in the [first deployment](cloudflare.md#first-deployment). Then it submits, amends, and deletes a graph, lets a task fail once, runs the sweep, and checks that the application has stored every outcome once and refuses events with a wrong signature. A graph with a long backlog of events shows that no request makes too many pushes, which the traces of the runtime tell. With `--batch 16 --tasks 300`, the script also checks the calls of a batch.

This does not replace a test in a Cloudflare account, which also covers deployments during a run, real queues, and limits. That test is part of the [work before 1.0](../ROADMAP.md#before-10).

## Performance

These are the goals for 1.0. Each release publishes its results together with the hardware and the commands to reproduce them.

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

### Results

These results do not come from the reference hardware. Version 0.2.0 was measured on 2026-12-27 on a laptop with an Apple M1 (8 cores), where one server, the database, and the benchmark ran next to other programs. Every value is the median of three runs, and of nine for the last two lines with MySQL. Expect differences of up to a factor of two between runs. On macOS, SQLite and PostgreSQL do not wait until the drive has emptied its own cache, so commits are faster than on a server with the same settings.

| Scenario | SQLite | PostgreSQL 19 | MySQL 9.7 |
|---|---|---|---|
| Submitting a graph with 20,000 tasks | 0.12 s | 0.26 s | 0.50 s |
| Amending one task in that graph | 0.04 s | 0.06 s | 0.06 s |
| Tasks per second, one graph and one pool | 17,848 | 5,097 | 2,496 |
| Tasks per second, 50 graphs and 10 pools | 9,201 | 4,239 | 2,323 |
| Tasks per second, 1,000 graphs and one pool | 9,215 | 3,559 | 1,614 |
| From the end of a task to the start of the next one, median | 0.5 ms | 4.0 ms | 6.3 ms |
| The same, 99th percentile | 0.9 ms | 6.4 ms | 17.4 ms |

Each scenario ran 10,000 tasks. With 1,000 graphs, the rate stays above half of that of a single graph. After all of them, the server used about 540 MB of memory with SQLite, most of it for 1,000 open databases, which is slightly more than the goal. It gave this back within 25 seconds, except for 27 MB, because the graphs had settled. With a shared database, it used less than 150 MB.

After 0.2.0, new databases began to [free the statements that created them](server.md#with-sqlite). On 2026-12-28, the server needed 446 MB after the same scenarios with this change, which is less than the goal, and 529 MB without it. Both are the median of three runs and include memory that macOS had compressed. The number of tasks per second did not change measurably.

Version 0.1.0 reached about the same numbers on the same day. The differences between the versions were smaller than those between the runs. The higher numbers of this table compared with the one of 0.1.0 come from a benchmark that no longer waits between its questions, and from a computer that was less busy.

On the local Workers runtime, one graph reached 67 to 150 tasks per second. Results from a Cloudflare account do not exist yet.

To repeat the measurement, start a server and run:

```sh
. ./stepwell.env
cargo run --release -p stepwell-bench -- --tasks 10000
```

## Before a release

- For 1.0, ten million simulated runs in total, spread across at least three different days
- All storage and end-to-end tests on all supported versions
- The performance tests, compared against the previous release. Any result more than 10% worse requires an explanation in the changelog
- For 1.0, a seven-day run on each host under constant load with one injected failure per hour
