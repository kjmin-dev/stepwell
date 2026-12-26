# SQLite storage

This document defines the SQLite schemas used by the Cloudflare host and the single-instance standalone server. See [storage.md](storage.md) for the storage interface, column encodings, and migration rules.

Each graph and each pool lives in its own SQLite database. On Cloudflare, each database is the private storage of a Durable Object. On the standalone server, each database is an individual file in the data directory alongside `catalog.db`, which lists all graphs and pools and when to check each of them.

Write access is serialized by ownership: either the Durable Object or the single in-process server task managing that file. On the standalone server, database files use write-ahead logging with `synchronous = FULL` and must reside on a local disk, because SQLite write-ahead logging does not work on network file systems.

## Graph database

```sql
CREATE TABLE meta (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version  INTEGER NOT NULL,
  compatible_from INTEGER NOT NULL
) STRICT;

CREATE TABLE graph (
  id           INTEGER PRIMARY KEY CHECK (id = 1),
  namespace    TEXT    NOT NULL,
  graph_id     TEXT    NOT NULL,
  incarnation  INTEGER NOT NULL,
  owner        TEXT    NOT NULL,
  sink         TEXT,
  state        INTEGER NOT NULL,
  revision     INTEGER NOT NULL,
  open_tasks   INTEGER NOT NULL,
  next_task    INTEGER NOT NULL,
  next_attempt INTEGER NOT NULL,
  next_seq     INTEGER NOT NULL,
  acked_seq    INTEGER NOT NULL,
  feed_tries   INTEGER NOT NULL,
  feed_wake_at INTEGER,
  created_at   INTEGER NOT NULL,
  settled_at   INTEGER,
  retain_ms    INTEGER NOT NULL
) STRICT;

CREATE TABLE revision (
  revision     INTEGER PRIMARY KEY,
  request_hash BLOB    NOT NULL,
  applied_at   INTEGER NOT NULL
) STRICT;

CREATE TABLE task (
  task_no       INTEGER PRIMARY KEY,
  task_key      TEXT    NOT NULL UNIQUE,
  kind          TEXT    NOT NULL,
  pool_id       TEXT    NOT NULL,
  class         INTEGER NOT NULL,
  max_tries     INTEGER NOT NULL,
  max_attempts  INTEGER NOT NULL,
  spec_hash     BLOB    NOT NULL,
  generation    INTEGER NOT NULL,
  state         INTEGER NOT NULL,
  deps_left     INTEGER NOT NULL,
  tries         INTEGER NOT NULL,
  attempts      INTEGER NOT NULL,
  last_attempt  INTEGER,
  ready_at      INTEGER,
  wake_at       INTEGER,
  inputs_hash   BLOB,
  result_hash   BLOB,
  result_digest BLOB,
  delay_ms      INTEGER
) STRICT;

CREATE INDEX task_ready ON task (pool_id, class, task_no) WHERE state = 1;
CREATE INDEX task_wake ON task (wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE task_body (
  task_no               INTEGER PRIMARY KEY,
  payload               BLOB    NOT NULL,
  result                BLOB,
  error                 TEXT,
  checkpoint            BLOB,
  checkpoint_generation INTEGER,
  checkpoint_no         INTEGER
) STRICT;

CREATE TABLE edge (
  child        INTEGER NOT NULL,
  parent       INTEGER NOT NULL,
  satisfied_by INTEGER NOT NULL,
  PRIMARY KEY (child, parent)
) STRICT, WITHOUT ROWID;

CREATE INDEX edge_parent ON edge (parent);

CREATE TABLE attempt (
  task_no     INTEGER NOT NULL,
  attempt     INTEGER NOT NULL,
  generation  INTEGER NOT NULL,
  state       INTEGER NOT NULL,
  token_key   INTEGER NOT NULL,
  pool_id     TEXT    NOT NULL,
  slot_no     INTEGER NOT NULL,
  executor    TEXT,
  granted_at  INTEGER NOT NULL,
  started_at  INTEGER,
  lease_until INTEGER NOT NULL,
  deadline    INTEGER,
  ended_at    INTEGER,
  error_class INTEGER,
  woken       INTEGER NOT NULL,
  PRIMARY KEY (task_no, attempt)
) STRICT, WITHOUT ROWID;

CREATE TABLE graph_slot (
  pool_id        TEXT    NOT NULL,
  slot_no        INTEGER NOT NULL,
  task_no        INTEGER,
  attempt        INTEGER,
  route          TEXT    NOT NULL,
  max_attempt_ms INTEGER NOT NULL,
  wake_at        INTEGER,
  outcome        INTEGER,
  released_seq   INTEGER,
  PRIMARY KEY (pool_id, slot_no)
) STRICT, WITHOUT ROWID;

CREATE TABLE pool_link (
  pool_id   TEXT    PRIMARY KEY,
  seq       INTEGER NOT NULL,
  acked_seq INTEGER NOT NULL,
  last_slot INTEGER NOT NULL,
  wake_at   INTEGER
) STRICT, WITHOUT ROWID;

CREATE TABLE event (
  seq         INTEGER PRIMARY KEY,
  recorded_at INTEGER NOT NULL,
  type        TEXT    NOT NULL,
  task_key    TEXT,
  generation  INTEGER,
  body        BLOB    NOT NULL
) STRICT;
```

The host sets the graph's timer to the earliest of `task.wake_at`, `pool_link.wake_at`, `graph_slot.wake_at`, and `graph.feed_wake_at`. Once the graph is settled or canceled and all events are acknowledged, `settled_at + retain_ms` is included as well.

## Pool database

```sql
CREATE TABLE meta (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version  INTEGER NOT NULL,
  compatible_from INTEGER NOT NULL
) STRICT;

CREATE TABLE pool (
  id             INTEGER PRIMARY KEY CHECK (id = 1),
  namespace      TEXT    NOT NULL,
  pool_id        TEXT    NOT NULL,
  route          TEXT    NOT NULL,
  capacity       INTEGER NOT NULL,
  working        INTEGER NOT NULL,
  max_attempt_ms INTEGER NOT NULL,
  max_per_owner  INTEGER,
  state          INTEGER NOT NULL,
  state_until    INTEGER,
  failures       INTEGER NOT NULL,
  throttled_at   INTEGER,
  recover_at     INTEGER,
  epoch_slot     INTEGER NOT NULL,
  next_slot      INTEGER NOT NULL,
  next_turn      INTEGER NOT NULL,
  rate_slots     INTEGER,
  rate_ms        INTEGER,
  rate_until     INTEGER
) STRICT;

CREATE TABLE pool_rate (
  began_at INTEGER PRIMARY KEY,
  slots    INTEGER NOT NULL
) STRICT;

CREATE TABLE pool_class (
  class    INTEGER PRIMARY KEY,
  reserved INTEGER NOT NULL
) STRICT;

CREATE TABLE demand (
  graph_id TEXT    NOT NULL,
  class    INTEGER NOT NULL,
  owner    TEXT    NOT NULL,
  waiting  INTEGER NOT NULL,
  PRIMARY KEY (graph_id, class)
) STRICT, WITHOUT ROWID;

CREATE TABLE pool_graph (
  graph_id    TEXT    PRIMARY KEY,
  incarnation INTEGER NOT NULL,
  seq         INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE owner_turn (
  owner TEXT    PRIMARY KEY,
  turn  INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE pool_slot (
  slot_no    INTEGER PRIMARY KEY,
  graph_id   TEXT    NOT NULL,
  class      INTEGER NOT NULL,
  owner      TEXT    NOT NULL,
  offered    INTEGER NOT NULL,
  granted_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  wake_at    INTEGER
) STRICT;
```

A pool stores how many tasks each graph has waiting, not which ones, so its size depends on the number of active graphs and the pool's capacity. The pool's timer is the earliest of `pool_slot.wake_at`, `pool_slot.expires_at`, `pool.state_until`, `pool.recover_at`, and `pool.rate_until`.

The columns that begin with `rate`, the table `pool_rate`, and the column `task.delay_ms` came with schema version 2. The catalog did not change in this version, so it stays at 1.

## Catalog database

The catalog lists all graphs and pools and repairs lost timers. On Cloudflare it is divided into 16 [catalog objects](cloudflare.md#catalog); the standalone server has one file, `catalog.db`.

```sql
CREATE TABLE meta (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version  INTEGER NOT NULL,
  compatible_from INTEGER NOT NULL
) STRICT;

CREATE TABLE graph_entry (
  namespace    TEXT    NOT NULL,
  graph_id     TEXT    NOT NULL,
  incarnation  INTEGER NOT NULL,
  owner        TEXT    NOT NULL,
  announced_at INTEGER NOT NULL,
  check_at     INTEGER NOT NULL,
  PRIMARY KEY (namespace, graph_id)
) STRICT, WITHOUT ROWID;

CREATE INDEX graph_entry_check ON graph_entry (check_at);

CREATE TABLE pool_entry (
  namespace TEXT    NOT NULL,
  pool_id   TEXT    NOT NULL,
  check_at  INTEGER NOT NULL,
  PRIMARY KEY (namespace, pool_id)
) STRICT, WITHOUT ROWID;

CREATE INDEX pool_entry_check ON pool_entry (check_at);
```

- A graph is announced with `announced_at = now` and `check_at = now + 5 min` before its submission is stored. Afterwards, the entry gets the `incarnation`, and `announced_at` becomes 0 unless another submission was announced in the meantime. An amendment also moves `check_at` to five minutes from now or earlier, because it can make a settled graph active again.
- A sweep runs once per minute and wakes every unit whose `check_at` has passed. Each woken unit handles whatever is due and replies with its next `wake_at` and, for a graph that is not `deleting`, with its `incarnation`, which is stored in case the host stopped before it did so; `check_at` is then set to five minutes after that time, and at least five minutes from now. A unit without a next `wake_at`, or with one that is far away, is checked again after one day, because its timer can move forward without the catalog. A unit that does not answer is checked again after five minutes, so that it does not take the place of others in every sweep.
- When the deletion of a graph begins, the `incarnation` of its entry becomes 0. The entry itself stays, because the sweep and a restart still need it. If the host stopped before this change, the next wake-up of the graph makes it.
- A graph removes its entry after its rows are deleted, but only up to its own `incarnation`. If the sweep finds a graph without rows, it removes the entry. If the entry was announced in the last five minutes, both only set its `incarnation` to 0, because a new graph with the same ID may be on its way.
- An entry with the `incarnation` 0 belongs to a submission that may still be refused, or to a graph that is being deleted, so `GET /v1/graphs` does not list it.

In normal operation, the sweep wakes only units that have nothing to do. It matters when a timer is lost.

## Measurements

On 2026-12-26, the schemas were run in a local Durable Object runtime (workerd 1.20260730.1) on an Apple M1 that was busy with other work. This was before the engine existed, so a script executed the transition SQL. The graphs had 300-byte payloads and consisted of chains of four tasks, with one final task that depended on every chain.

| Graph | Submit | All transitions | Rows written per task | Size at the end |
|---|---|---|---|---|
| 10,000 tasks | 0.5 s | 9.1 s for 30,200 transactions | 25 | 7.5 MB |
| 20,000 tasks | 1.0 s | 9.3 s for 60,400 transactions | 25 | 14.9 MB |

The two graphs ran concurrently alongside other tests, so only the order of magnitude of the times is meaningful. Rows written per task stayed the same at both sizes because every frequent query uses an index. [cloudflare.md](cloudflare.md#costs) has the current numbers of the engine, including alarms, events, and the deletion of the graph.

An amendment resetting all 20,000 tasks took 0.2 s. A pool with 15 slots and 20 waiting graphs writes 7 rows per task.
