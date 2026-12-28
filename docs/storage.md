# Storage

This document covers how the host loads and writes state for the core, how values are encoded on disk, and how schemas change across releases. See [design.md](design.md) for terms and state machines. The SQL schemas live in two companion documents:

- [storage-sqlite.md](storage-sqlite.md): one SQLite database per graph and per pool
- [storage-shared.md](storage-shared.md): one shared PostgreSQL or MySQL database for all graphs and pools

## Supported databases

| Database | Versions | Hosts | Engine instances |
|---|---|---|---|
| SQLite in Durable Objects | Provided by Cloudflare | Cloudflare | Managed by Cloudflare |
| SQLite files | Bundled with the server | Server | One |
| PostgreSQL | 18 and 19 | Server | Several |
| MySQL | 9.7 LTS and 26.10 | Server | Several |

**Version policy:** stepwell supports the two latest major versions of PostgreSQL, plus the latest LTS and latest Innovation releases of MySQL, and runs the full CI suite on all of them. Support for a database version is dropped only in a minor or major stepwell release, never in a patch.

Managed services running unmodified builds of these versions are supported. Wire-compatible databases such as MariaDB, TiDB, and CockroachDB are not supported because their locking behavior differs.

## Approach

The core never runs SQL, which keeps the state machines testable in memory without a database. Before a transition runs, the core declares which rows it needs so a host talking to a networked database can fetch them in a few round trips instead of one query per row. Running the transition then returns explicit row changes. The same data has the same table and column names in SQLite, PostgreSQL, and MySQL, so one change description works across all three. The shared databases differ only in the keys that separate individual graphs and pools, such as `graph_no`, and in a few tables for coordinating multiple instances. Each graph or pool has a single writer at a time, enforced by ownership on SQLite and by a row lock on the shared databases, so transitions need no conflict handling.

Every piece of engine state has its own column and is never stored as a serialized struct, which lets new releases read and migrate existing data with SQL. Payloads and results stay opaque bytes that the engine never interprets or migrates.

### How a transition is stored

The core also decides the order of reads and writes, so every host runs a transaction the same way. For one or more events, the host creates a [state machine](core.md#interface) and does what each step says:

1. Open a transaction and acquire exclusive write access to the graph or pool.
2. On `Load`, store the changes, then read the requested rows and pass them in. This repeats while the core needs more rows.
3. On `Commit`, store the last changes, read the rows that the last messages need, commit the transaction, and send the replies to the callers.
4. Carry out the commands: send messages and set the timer to the earliest `wake_at`.

If the host crashes after committing, the commands are lost, but the state is not. Every pending message has a row with a future `wake_at`, and the timer re-creates the message.

If the database connection drops during the commit, the host cannot tell whether it succeeded. The caller gets a retryable error and repeats the request, which is safe because every event can be repeated.

### What each event loads

Every load includes the graph or pool row itself. For a graph, it also includes all pool links, of which there are few.

| Graph event | Rows |
|---|---|
| `Submit`, `Amend` | Every row of `task`, `edge`, and `pool_link`, the attempts and slots in use, and the `revision` row after `base_revision`. No payloads or results |
| `Cancel` | All unfinished tasks, their current attempts, and all slots in use |
| `Delete` | All pool links |
| `Start`, `Heartbeat` | The task, the attempt, the current attempt if different, and their slots. For `Start`, also the payload and the number of dependencies |
| `Complete` | The same as for `Heartbeat`. For a success, also the direct dependents with their `deps_left`. Other reports rarely finish the task, so the dependents are read only if they do |
| Resolve | The task, and the key, condition, state, and result digest of each dependency. Then the stored results of the tasks that can reuse them, up to [4 MiB](core.md#resolve) in one transaction |
| `Grant` | The pool link, the released slots of this pool, and the first ready tasks in each offered class, one per offer |
| Report | The pool link, the slots of this pool, and the number of ready tasks in each class |
| Settle | The number of tasks in each state if the graph has just settled. While deleting, the pool links and the slots in use |
| `Timer` | Up to 1,000 due tasks with their current attempts and slots, due slots, and due pool links |
| Pushing events, after any event that makes the feed due | The first 100 unacknowledged events or 1 MiB |

| Pool event | Rows |
|---|---|
| `Report`, `Gone` | All slots, all demand, all owner turns, the reservations, the counts of the rate, and the `pool_graph` rows of the sender and of every graph with demand or slots |
| `Configure`, `Resume`, `Stop`, `Timer` | The same, without the row of a sender |
| `Recover` | All rows |

A pool loads all of its rows because deciding who gets a slot depends on all of them. There are at most 1,000 slots and one demand row per graph and class.

A list of results, errors, or events ends at a number of bytes, for example 1 MiB for a page or a batch. The storage reads no more than one large value beyond that limit, because 500 results can have 32 MiB. It finds the length of each value first and then reads the values that fit, with one statement, so that both see the same state. The core decides where the list ends, so pages are the same on every database.

An update of a task leaves out `wake_at` if it has not changed, because writing an indexed column also writes the index, even with the same value. On Cloudflare, each written index entry costs as much as a row.

Finishing a task with many dependents updates one row per dependent. A task may have thousands of dependents, so a host that reaches its database over a network reads and writes them in batches.

### Statements

The storage crates contain plain SQL and no ORM. The queries need window functions, recursive queries, and hints for the planner, the server sends many statements in one round trip, and Durable Objects have an interface of their own, which no library covers. Two mechanisms check the SQL instead:

1. **The compiler checks what a statement takes and returns.** `stepwell_core::columns::tables` lists every column once, with its name, its Rust type, and whether it can be `NULL`. The rows of the core, the parameters, and the results of statements are made from these entries. A field that is missing, a misspelled column, a value of another type, or a wrong number of parameters does not compile.
2. **The databases check the text.** All statements are known at compile time and are entered into a list. A test [prepares each of them](testing.md#storage-tests) on every supported database.

A statement is defined together with its types. The words in braces stand for lists of columns, which the compiler writes into the text:

```rust
statements! { ALL;
    TASK: task::task_key => TaskRow = "SELECT {columns} FROM task t WHERE t.task_key = ?1";
    UPDATE_DEPS_LEFT: (task::task_no, task::deps_left) => () =
        "UPDATE task SET {set} WHERE task_no = ?1";
}
```

Rules for changes:

- **Every statement is constant.** Only the macro `statements!` creates one, so no text is put together at run time. If a condition is optional, there are two statements. Text for MySQL is the exception: the server writes values into it, because MySQL [accepts several statements only as text](storage-shared.md#round-trips).
- **A column is entered in `tables` once**, in the same change as the schemas. A test compares the entries with every database.
- **A value of another type is an error.** Reading never treats it as `NULL`, and writing has no such case, because the types of a column and of its values are the same entry.
- **SQLite compiles a statement once for each connection,** or again after the server has [freed it](server.md#with-sqlite). It would also compile it again for every new value of `LIMIT ?1`, and of some comparisons with integers. A `+` before the parameter, as in `LIMIT +?1`, prevents that. A test finds statements that need it.
- Migrations and the checks at the start of the server run once and are not in the list.

### Tests for every database

`stepwell-sim` runs against any implementation of the storage interface. Every database backend must pass the same seeded runs and finish in the same state as the in-memory implementation.

## Encoding

| Value | SQLite | PostgreSQL | MySQL | In the protocol |
|---|---|---|---|---|
| Time, milliseconds since the Unix epoch | `INTEGER` | `bigint` | `bigint` | Integer |
| Identifier | `TEXT` | `text COLLATE "C"` | `varchar(128)`, `ascii_bin` | String |
| State, condition, or outcome code | `INTEGER` | `smallint` | `smallint` | `snake_case` string |
| Payload, result: the exact JSON bytes | `BLOB` | `bytea` | `mediumblob` | JSON value |
| Hash: one version byte and the digest | `BLOB` | `bytea` | `varbinary(33)` | `"sha256:<hex>"` |

- Identifiers are [restricted to ASCII](protocol.md#identifiers) and compared byte-for-byte so equality agrees across all three databases; MySQL's default collation would otherwise treat `Line-1` and `line-1` as the same key.
- Run tokens are not stored in the database. The engine [computes them](core.md#run-tokens) from the attempt's identity and a secret, so it can resend an attempt message without storing a credential. `attempt.token_key` records the secret's key number.

The integer codes below are permanent, and retired codes are never reused.

| Code | Task | Attempt | Graph | Pool |
|---|---|---|---|---|
| 0 | `blocked` | `granted` | `active` | `open` |
| 1 | `ready` | `running` | `settled` | `tripped`: the circuit breaker is open |
| 2 | `granted` | `succeeded` | `canceled` | `probing`: a few attempts test the service |
| 3 | `running` | `failed` | `deleting` | `stopped`: waits for an operator |
| 4 | `retry_wait` | `lost` | | |
| 5 | `succeeded` | `superseded` | | |
| 6 | `failed` | `waited`: goes on with the next attempt | | |
| 7 | `skipped` | | | |
| 8 | `canceled` | | | |

| Code | `edge.satisfied_by` | `graph_slot.outcome` |
|---|---|---|
| 0 | `succeeded` | `succeeded` |
| 1 | `settled` | `transient` |
| 2 | | `throttled` |
| 3 | | `unavailable` |
| 4 | | `permanent` |
| 5 | | `operator` |
| 6 | | `lost`: the executor disappeared |
| 7 | | `unused`: no executor started |
| 8 | | `interrupted` |
| 9 | | `timeout` |

`attempt.error_class` uses the outcome codes from the table above except 0 and 7. `offered` is a flag with values 0 and 1. `class` is the priority class number from the protocol. Event types are stored under their protocol names, and `event.body` contains the event JSON without `seq`, `at`, and `type`. `task_body.error` contains the protocol's `error` JSON object.

### Hashes

[core.md](core.md#hashes) defines the exact bytes of every hash and provides test vectors.

- The first byte of a stored hash is the version of its definition (`1` for all current definitions).
- Pool, class, `max_tries`, and `max_attempts` are not part of `spec_hash`. They change how a task is scheduled, not what it produces.
- Keys are sorted by the engine and never by the database, because databases sort differently.
- Changing a field list needs a new purpose string and a new version. To compare against a stored hash, the engine computes the hash using the stored version, so an upgrade never causes finished work to run again.

### Columns that need an explanation

- `task_body.checkpoint` holds what an attempt has saved for the next one. It is valid only if `checkpoint_generation` equals `task.generation`, so an amendment does not have to touch it. `checkpoint_no` orders the checkpoints of a generation.
- `task` holds only scheduling columns, while payloads, results, and errors live in `task_body` so reading tasks for scheduling never touches large blobs.
- `task.delay_ms` is null if the task has no [delay](protocol.md#delays). While a task waits for it, its state is `retry_wait` and `ready_at` is null.
- `task.result_hash` records the `inputs_hash` that produced the stored result. When a later generation becomes ready with a matching `inputs_hash`, the engine reuses that result immediately without granting an attempt. A forced rerun sets this column to null, preventing reuse.
- `graph.incarnation` distinguishes graphs that reuse the same ID. See [Identity](core.md#identity).
- `graph.next_task` and `graph.next_attempt` are counters; their values are never reused within a graph.
- `revision` has one row per submission or amendment, allowing the engine to [recognize a repeated request](core.md#submit-and-amend).
- `task.tries` and `task.attempts` count within the current generation. `task.last_attempt` is the number of the current attempt.
- `pool_link.last_slot` is the highest slot number that the graph has seen from this pool, which makes repeated grants harmless.
- `graph_slot.released_seq` is null while the slot is in use. Once released, it holds the sequence number of the first report containing that release, and the row is deleted when the pool confirms that report.
- `graph_slot.wake_at` is set only for a slot whose attempt was superseded while running.
- `pool.working` is the current limit, which drops below `capacity` after throttling. `pool.epoch_slot` separates attempts from before and after the last change to `pool.state`, except that the [trials](core.md#probing) of a `probing` pool still count once it is `open`.
- `pool.max_per_owner` is null if owners have no limit.
- `pool.rate_slots` and `pool.rate_ms` are null if the pool has no [rate](core.md#rate). `pool_rate` counts the slots of each recent part of the period. `pool.rate_until` is set while the rate holds tasks back.
- `pool.state_until` is the end of the pause while a pool is `tripped`, and the earliest time for more trials while it is `probing`.
- `task.ready_at` records when the current generation first became ready and is the baseline for queue wait times reported in events.
- `attempt.woken` is 1 if news of a [job outside](core.md#wait-and-wake) came while the attempt was running.
- `attempt` rows of started attempts remain until the graph is deleted, providing a record of the run and letting the engine verify late success reports from earlier attempts.
- Before an executor starts work, `attempt.lease_until` holds the time limit to start the attempt, while `started_at` and `deadline` remain null. Once an executor starts, `started_at` and `deadline` are set and `attempt.lease_until` tracks the heartbeat lease.

## Versions

Protocol messages, database schemas, hash definitions, and scheduling logic evolve independently:

| What | Version | Rule |
|---|---|---|
| Protocol | `/v1` in the path | See [protocol.md](protocol.md#compatibility) |
| Database schema | `meta.schema_version` | See below |
| Hash definition | Version byte before the digest | Compared using the definition that produced the hash |
| Scheduling logic | None | State is stored directly in columns rather than replayed from history, so a new binary continues from existing rows |

SQLite, PostgreSQL, and MySQL maintain separate migration lists, but a given schema version number represents the same logical schema across all three.

### Opening a database

Each engine release targets a schema version (`SCHEMA`). When opening a database, the host inspects `meta`:

| Found | Action |
|---|---|
| No `meta` table | SQLite: create the schema at `SCHEMA`. Shared database: refuse to start until the [migration command](storage-shared.md#migrations) has run |
| `schema_version` < `SCHEMA` | SQLite: apply pending migrations now. Shared database: refuse to start until the [migration command](storage-shared.md#migrations) has run |
| `schema_version` = `SCHEMA` | Continue |
| `schema_version` > `SCHEMA` and `compatible_from` ≤ `SCHEMA` | Continue without migrating |
| `compatible_from` > `SCHEMA` | Refuse with `engine_outdated` and change nothing |

Together, `schema_version` and `compatible_from` support rolling back one release: an older binary either runs safely against the newer schema or exits without modifying any data. SQLite databases migrate lazily on open, one migration per transaction, so idle graphs and pools incur no migration work until accessed.

### Rules for migrations

Rules 1 to 3 apply from 1.0 on. [Until then](../ROADMAP.md#versions-before-10), a minor release can require new databases.

1. **Expand first, contract later.** A release may add tables, nullable columns, and indexes without changing `compatible_from`. Dropping or reinterpreting existing columns or tables happens in a subsequent release that increments `compatible_from`.
2. **One release of rollback.** Every release must run on a database migrated by the immediately following release. On a shared database, this also lets old and new instances run concurrently during a rolling upgrade.
3. **Every released schema stays migratable** forward until the next major version.
4. **Migrations are bounded.** Instead of rewriting existing rows in bulk, a migration adds a nullable column and lets the engine populate it lazily as rows are updated.
5. **Released migrations are never edited.** Defects are fixed by adding a follow-up migration.

### Tests that enforce this

These tests start with the first release after 1.0.

CI checks schema compatibility against `fixtures/schema/<database>/<version>/`, which holds dumps of every released schema with graphs paused across every state. Each CI run loads every dump, migrates it to the current schema, drives all graphs to completion in the simulator, and runs the previous engine release against a database written by the current build.

## Retention

Events are deleted once acknowledged. After a graph settles or is canceled, `settled_at` records the time. Once all of its events have been acknowledged as well, the engine retains the graph for `retain_ms` (seven days by default) from when it settled or was canceled before deleting it; a graph with unacknowledged events is never deleted automatically. Amending a settled graph before deletion makes it active again and cancels the scheduled cleanup.

## Limits

[protocol.md](protocol.md#limits) lists all limits; the ones below keep the storage layer predictable:

| Limit | Reason |
|---|---|
| 20,000 tasks and 100,000 dependencies in a graph | An amendment loads all of them and writes its changes in one transaction |
| 64 KiB for a payload or result | Reading and copying them stays cheap, and an event fits into every message |
| 8 MiB for a request | A Cloudflare isolate has 128 MB of memory for all objects it hosts |
| 1,000 slots in a pool | A pool loads all of its slots for every report |
| 128 bytes for a name | Index entries stay small |
