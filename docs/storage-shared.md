# Shared database storage

This document describes how the standalone server stores all graphs and pools in a single PostgreSQL or MySQL database. See [storage.md](storage.md) for the storage interface, column encodings, and schema versioning rules.

In this mode, server instances keep no state on local disk and coordinate solely through the database without tracking peers. Any number of instances can run concurrently against the same database, and individual instances can be added, replaced, or lost at any time.

## Requirements

| | PostgreSQL | MySQL |
|---|---|---|
| Versions | 18, 19 | 9.7 LTS, 26.10 |
| Isolation level | `READ COMMITTED` | `READ COMMITTED`, set by the server on every connection |
| Durability | `fsync = on`, `full_page_writes = on`; the server sets `synchronous_commit = on` on every connection | `innodb_flush_log_at_trx_commit = 1`, `sync_binlog = 1` |
| Endpoint | The primary | The primary; Group Replication only in single-primary mode |

On startup, the server verifies the version, the durability settings, and that the endpoint is a primary, and refuses to run otherwise.

**Failover:** the guarantees in [design.md](design.md#what-is-and-is-not-guaranteed) hold only for commits that survive. Failing over to an asynchronous replica can drop recent commits along with accepted results and emitted events, so deployments that cannot tolerate losing committed transitions need a synchronous replica.

## One writer at a time

Every transition transaction begins by locking the parent row for the target graph or pool, making that server instance the sole writer for the duration of the transaction:

```
SELECT … FROM graph WHERE graph_no = ? FOR UPDATE
SELECT … FROM pool  WHERE pool_no  = ? FOR UPDATE
```

1. **One parent row lock per transaction.** Graphs and pools communicate asynchronously across separate transactions and never share one, which prevents lock cycles between instances.
2. **Separate statements for locking and loading.** Under `READ COMMITTED`, each statement takes its snapshot when it starts executing. A single query that waits on the row lock while joining child tables can pair the newly committed parent row with child rows from before the wait, a behavior reproduced on PostgreSQL 18 and 19 during testing. Issuing the lock statement on its own ensures subsequent load queries read a post-lock snapshot.
3. **Database clock.** A statement after the lock reads the clock of the database, and the host passes it to the core as `now`. Clock skew across server instances never affects leases or timers.
4. **Transaction retries on deadlocks.** Index-level locks can still produce deadlocks, and two instances can insert a graph with the same ID at the same time. Because messages are sent only after the commit, the server safely rolls back and runs the transaction again, up to eight times.

## Round trips

A transaction over a network is slow if every statement waits for the answer to the previous one, so the server sends statements together:

| Round trip | Contents |
|---|---|
| 1 | `BEGIN`, the lock, the clock, and the queries of the first load |
| One for each further load | The changes so far and the queries |
| Last | The last changes, rows of `dispatch`, the new `wake_at`, the queries for the last messages, and `COMMIT` |

A start, a heartbeat, a grant, and a report take two round trips. A completed task also takes two, or three if it is the last one of its graph or has dependents that wait for nothing else. The row lock is held from the first one to the last one. A claim takes one round trip on PostgreSQL and two on MySQL.

If a statement fails, the ones after it have no effect, even if they were sent with it. This is also true for `COMMIT`. PostgreSQL refuses every further statement of a failed transaction and answers `COMMIT` with a rollback, and MySQL stops at the first error in a text. If the changes need several texts, the server sends the next one only after the previous one has succeeded. The server always reports the first error, and then rolls back or closes the connection. If the connection is lost during the last round trip, it is unknown whether the transaction was committed, as described in [storage.md](storage.md#how-a-transition-is-stored).

The lock needs `graph_no` or `pool_no`, so each instance remembers the numbers of the graphs and pools that it has used. A number is never used again. If the lock finds no row, the instance looks the number up by name.

- **PostgreSQL** receives prepared statements in a pipeline. A connection prepares the statements that it has not used yet together, with one more round trip. There are fewer than 150, because their texts do not depend on values or on the number of rows. Rows are written with one statement for each table and kind of change, whose parameters are arrays with one entry for each row (`unnest`). Every query has an index that fits, but the planner does not know that while the statistics of a table are old, for example right after a large graph was submitted. The server therefore turns off sequential scans, hash joins, and merge joins on its connections, lets PostgreSQL plan each statement once, and writes statements so that the planner cannot start with all rows of a graph.
- **MySQL** runs prepared statements only one at a time, so the server sends several statements in one text. Values in the text are integers, hexadecimal literals, or names that consist of letters, digits, and `-_.:/~@+`. Nothing from a request can end a literal. Names are compared in the character set of their columns, where upper and lower case are different.

Events that arrive during a transaction of the same graph or pool share the next one, as described in [core.md](core.md#several-events-in-one-transaction).

### Lost connections

After a failover, the old host may be gone without closing its connections, or it may still answer but refuse to write.

- PostgreSQL cancels a statement after 30 seconds, and both databases stop waiting for a lock after 10 seconds. If a statement has no answer after 40 seconds, the server therefore gives up the connection. Each statement has this time for itself, so a large submission can take longer. A rollback has 5 seconds. Only migrations wait without a limit.
- An error that says that the database is read-only counts as a lost connection (`25006` on PostgreSQL; `1290`, `1836`, and `3100` on MySQL).
- When a connection is lost, the server closes the idle ones too, and does not use those again that are busy at that moment. The next transactions open new connections, which lead to the new primary. Requests get the error `overloaded` in the meantime.
- A connection that was not used for three minutes is closed. Databases, proxies, and firewalls also close idle connections, and MySQL reports this only when the next statement fails. On MySQL, the server also sets `wait_timeout` to ten minutes for its connections, in case the default of the database is shorter than three.
- TCP keepalive checks a connection after 30 seconds without traffic, unless the address of the database contains another value.

## Timers

`graph.wake_at` and `pool.wake_at` store the earliest timestamp at which each graph or pool has work due, and every transition transaction keeps them updated. Twice per second, each instance polls for due rows:

```
SELECT graph_no FROM graph
WHERE wake_at <= ?
ORDER BY wake_at
LIMIT 100
FOR UPDATE SKIP LOCKED
```

Within that polling transaction, the instance pushes `wake_at` 60 seconds into the future on the selected rows and commits. It then runs a separate transition transaction for each selected row, computing and storing the real next `wake_at`. If the instance crashes mid-batch, another instance picks up the remaining rows once the 60-second window expires.

Because the main tables already track every graph and pool, shared-database deployments do not need the separate catalog or recovery sweep used by the SQLite hosts.

## Dispatch

An executor may wait on one server instance while a different instance grants an attempt, so granted attempts are routed through the `dispatch` table:

1. When a transaction assigns a slot to a task, it inserts a `dispatch` row in the same transaction. The row holds everything that the attempt message needs, so a claim reads no other table. When the core repeats the dispatch of an attempt, the existing row stays as it is, so an attempt that was claimed a moment ago is not offered to another executor.
2. When an executor claims work on a route, the serving instance selects eligible rows with `FOR UPDATE SKIP LOCKED`, ordered by priority class and then by age, and advances `available_at` by 30 seconds on the first claim, doubling that interval on each subsequent claim. PostgreSQL does both with one `UPDATE … RETURNING`, and the commit does not wait for the disk (`synchronous_commit = off`). If the database fails right after a claim, the row can be claimed again at once, which is harmless, because only one executor can start the attempt.
3. The transaction that admits an executor, ends an unstarted attempt, or supersedes it also deletes the `dispatch` row.
4. If no executor starts the attempt before `available_at` arrives, the row can be claimed again.

While executors are waiting, an instance polls for claimable rows every 200 milliseconds, slowing to once per second after ten consecutive seconds with no work. An attempt that this instance grants itself wakes a waiting executor at once. PostgreSQL could wake waiting instances via `NOTIFY`, whereas MySQL has no equivalent; polling keeps behavior identical across both databases, and `NOTIFY` can be added later without a schema change.

## Migrations

Because one schema serves all graphs and multiple server instances may be running at once, schema migrations run through a dedicated CLI command:

```sh
stepwell-server migrate --config stepwell.toml
```

1. Acquire a session-level lock so only one migration process runs at a time (an advisory lock on PostgreSQL, `GET_LOCK` on MySQL). Session locks require a direct database connection rather than a pooler running in transaction mode.
2. Run any unapplied migrations step by step, recording each completed step in the `migration` table.
3. Update `meta` after the final step of each schema version completes.

| | PostgreSQL | MySQL |
|---|---|---|
| Schema changes in a transaction | Yes, except `CREATE INDEX CONCURRENTLY` | No; each schema statement commits implicitly |
| After an interruption | Leaves no partial change behind, aside from an invalid concurrent index that the retried step drops first | The step may have completed without being recorded |

Because MySQL commits DDL implicitly, each migration step performs a single schema change and checks whether that change is already present before executing. A step that adds several columns to a table adds all of them at once, so the first one tells whether it ran. Re-running the command after an interruption resumes cleanly from the unfinished step.

Migration steps must not block the running engine: indexes are built with `CONCURRENTLY` on PostgreSQL and `ALGORITHM = INPLACE, LOCK = NONE` on MySQL, and new columns are always nullable. A change of a table still has to wait until no transaction uses the table, and all later statements on it wait behind the change. If a backup runs at that time, this could stop the engine for hours. A change therefore gives up after two seconds, lets the running servers go on for five, and tries again. After ten minutes, the command ends with an error and can be repeated.

**Rolling upgrade:** run the migration command first, then replace server instances one by one. Under the [migration rules](storage.md#rules-for-migrations), the outgoing release continues operating on the migrated schema while instances roll.

## Deleting graphs

Once the [core](core.md#settle) decides that a deleted graph is no longer needed, the server deletes its rows from every table in one transaction, together with the change that led to the decision. Nothing can be left behind, and the lock on the `graph` row affects no other graph.

## Differences between the databases

| Topic | PostgreSQL | MySQL |
|---|---|---|
| Index for ready tasks | Partial index covering only ready tasks | Composite index placing `state` ahead of scheduling columns, since MySQL lacks partial indexes |
| Insert or update | `ON CONFLICT … DO UPDATE` | `ON DUPLICATE KEY UPDATE` |
| Insert unless the row exists | `ON CONFLICT … DO NOTHING` | `ON DUPLICATE KEY UPDATE` that changes nothing |
| Returning changed rows | `RETURNING` only for claims, where it saves a round trip | Clause not supported |
| Writing many rows | Arrays with `unnest` | Lists of rows in statements of about 1 MiB, up to 5 MiB in one text; `max_allowed_packet` has to be at least 16 MiB |
| Reading large values up to a limit | A running sum of the lengths, which are known without reading the values | A recursive query that stops at the limit, because MySQL reads a value to find its length |
| Free space for updates | `fillfactor = 80` on frequently updated tables | Not needed |

Neither schema uses foreign keys: each graph or pool has a single writer that maintains references in its own transactions, and foreign-key checks would add extra lock overhead on every insert.

## PostgreSQL schema

```sql
CREATE TABLE meta (
  id              smallint NOT NULL PRIMARY KEY CHECK (id = 1),
  schema_version  integer  NOT NULL,
  compatible_from integer  NOT NULL
);

CREATE TABLE migration (
  version     integer NOT NULL,
  step        integer NOT NULL,
  finished_at bigint  NOT NULL,
  PRIMARY KEY (version, step)
);

CREATE TABLE graph (
  graph_no     bigint           GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  namespace    text COLLATE "C" NOT NULL,
  graph_id     text COLLATE "C" NOT NULL,
  incarnation  bigint           NOT NULL,
  owner        text COLLATE "C" NOT NULL,
  sink         text COLLATE "C",
  state        smallint         NOT NULL,
  revision     integer          NOT NULL,
  open_tasks   integer          NOT NULL,
  next_task    integer          NOT NULL,
  next_attempt integer          NOT NULL,
  next_seq     bigint           NOT NULL,
  acked_seq    bigint           NOT NULL,
  feed_tries   integer          NOT NULL,
  feed_wake_at bigint,
  wake_at      bigint,
  created_at   bigint           NOT NULL,
  settled_at   bigint,
  retain_ms    bigint           NOT NULL,
  CONSTRAINT graph_name UNIQUE (namespace, graph_id)
) WITH (fillfactor = 80);

CREATE INDEX graph_wake ON graph (wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE revision (
  graph_no     bigint  NOT NULL,
  revision     integer NOT NULL,
  request_hash bytea   NOT NULL,
  applied_at   bigint  NOT NULL,
  PRIMARY KEY (graph_no, revision)
);

CREATE TABLE task (
  graph_no      bigint           NOT NULL,
  task_no       integer          NOT NULL,
  task_key      text COLLATE "C" NOT NULL,
  kind          text COLLATE "C" NOT NULL,
  pool_id       text COLLATE "C" NOT NULL,
  class         smallint         NOT NULL,
  max_tries     smallint         NOT NULL,
  max_attempts  smallint         NOT NULL,
  spec_hash     bytea            NOT NULL,
  generation    integer          NOT NULL,
  state         smallint         NOT NULL,
  deps_left     integer          NOT NULL,
  tries         smallint         NOT NULL,
  attempts      integer          NOT NULL,
  last_attempt  integer,
  ready_at      bigint,
  wake_at       bigint,
  inputs_hash   bytea,
  result_hash   bytea,
  result_digest bytea,
  delay_ms      bigint,
  PRIMARY KEY (graph_no, task_no),
  CONSTRAINT task_name UNIQUE (graph_no, task_key)
) WITH (fillfactor = 80);

CREATE INDEX task_ready ON task (graph_no, pool_id, class, task_no) WHERE state = 1;
CREATE INDEX task_wake ON task (graph_no, wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE task_body (
  graph_no              bigint  NOT NULL,
  task_no               integer NOT NULL,
  payload               bytea   NOT NULL,
  result                bytea,
  error                 text,
  checkpoint            bytea,
  checkpoint_generation integer,
  checkpoint_no         integer,
  PRIMARY KEY (graph_no, task_no)
);

CREATE TABLE edge (
  graph_no     bigint   NOT NULL,
  child        integer  NOT NULL,
  parent       integer  NOT NULL,
  satisfied_by smallint NOT NULL,
  PRIMARY KEY (graph_no, child, parent)
);

CREATE INDEX edge_parent ON edge (graph_no, parent);

CREATE TABLE attempt (
  graph_no    bigint           NOT NULL,
  task_no     integer          NOT NULL,
  attempt     integer          NOT NULL,
  generation  integer          NOT NULL,
  state       smallint         NOT NULL,
  token_key   integer          NOT NULL,
  pool_id     text COLLATE "C" NOT NULL,
  slot_no     bigint           NOT NULL,
  executor    text COLLATE "C",
  granted_at  bigint           NOT NULL,
  started_at  bigint,
  lease_until bigint           NOT NULL,
  deadline    bigint,
  ended_at    bigint,
  error_class smallint,
  woken       smallint         NOT NULL,
  PRIMARY KEY (graph_no, task_no, attempt)
) WITH (fillfactor = 80);

CREATE TABLE graph_slot (
  graph_no       bigint           NOT NULL,
  pool_id        text COLLATE "C" NOT NULL,
  slot_no        bigint           NOT NULL,
  task_no        integer,
  attempt        integer,
  route          text COLLATE "C" NOT NULL,
  max_attempt_ms bigint           NOT NULL,
  wake_at        bigint,
  outcome        smallint,
  released_seq   bigint,
  PRIMARY KEY (graph_no, pool_id, slot_no)
);

CREATE TABLE pool_link (
  graph_no  bigint           NOT NULL,
  pool_id   text COLLATE "C" NOT NULL,
  seq       bigint           NOT NULL,
  acked_seq bigint           NOT NULL,
  last_slot bigint           NOT NULL,
  wake_at   bigint,
  PRIMARY KEY (graph_no, pool_id)
);

CREATE TABLE event (
  graph_no    bigint           NOT NULL,
  seq         bigint           NOT NULL,
  recorded_at bigint           NOT NULL,
  type        text COLLATE "C" NOT NULL,
  task_key    text COLLATE "C",
  generation  integer,
  body        bytea            NOT NULL,
  PRIMARY KEY (graph_no, seq)
);

CREATE TABLE pool (
  pool_no        bigint           GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  namespace      text COLLATE "C" NOT NULL,
  pool_id        text COLLATE "C" NOT NULL,
  route          text COLLATE "C" NOT NULL,
  capacity       integer          NOT NULL,
  working        integer          NOT NULL,
  max_attempt_ms bigint           NOT NULL,
  max_per_owner  integer,
  state          smallint         NOT NULL,
  state_until    bigint,
  failures       integer          NOT NULL,
  throttled_at   bigint,
  recover_at     bigint,
  epoch_slot     bigint           NOT NULL,
  next_slot      bigint           NOT NULL,
  next_turn      bigint           NOT NULL,
  wake_at        bigint,
  rate_slots     integer,
  rate_ms        bigint,
  rate_until     bigint,
  CONSTRAINT pool_name UNIQUE (namespace, pool_id)
) WITH (fillfactor = 80);

CREATE INDEX pool_wake ON pool (wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE pool_rate (
  pool_no  bigint  NOT NULL,
  began_at bigint  NOT NULL,
  slots    integer NOT NULL,
  PRIMARY KEY (pool_no, began_at)
);

CREATE TABLE pool_class (
  pool_no  bigint   NOT NULL,
  class    smallint NOT NULL,
  reserved integer  NOT NULL,
  PRIMARY KEY (pool_no, class)
);

CREATE TABLE demand (
  pool_no  bigint           NOT NULL,
  graph_id text COLLATE "C" NOT NULL,
  class    smallint         NOT NULL,
  owner    text COLLATE "C" NOT NULL,
  waiting  integer          NOT NULL,
  PRIMARY KEY (pool_no, graph_id, class)
);

CREATE TABLE pool_graph (
  pool_no     bigint           NOT NULL,
  graph_id    text COLLATE "C" NOT NULL,
  incarnation bigint           NOT NULL,
  seq         bigint           NOT NULL,
  PRIMARY KEY (pool_no, graph_id)
);

CREATE TABLE owner_turn (
  pool_no bigint           NOT NULL,
  owner   text COLLATE "C" NOT NULL,
  turn    bigint           NOT NULL,
  PRIMARY KEY (pool_no, owner)
);

CREATE TABLE pool_slot (
  pool_no    bigint           NOT NULL,
  slot_no    bigint           NOT NULL,
  graph_id   text COLLATE "C" NOT NULL,
  class      smallint         NOT NULL,
  owner      text COLLATE "C" NOT NULL,
  offered    smallint         NOT NULL,
  granted_at bigint           NOT NULL,
  expires_at bigint           NOT NULL,
  wake_at    bigint,
  PRIMARY KEY (pool_no, slot_no)
);

CREATE TABLE dispatch (
  dispatch_no  bigint           GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  namespace    text COLLATE "C" NOT NULL,
  route        text COLLATE "C" NOT NULL,
  class        smallint         NOT NULL,
  graph_no     bigint           NOT NULL,
  graph_id     text COLLATE "C" NOT NULL,
  incarnation  bigint           NOT NULL,
  task_key     text COLLATE "C" NOT NULL,
  kind         text COLLATE "C" NOT NULL,
  attempt      integer          NOT NULL,
  token_key    integer          NOT NULL,
  sends        integer          NOT NULL,
  available_at bigint           NOT NULL,
  CONSTRAINT dispatch_attempt UNIQUE (graph_no, attempt)
);

CREATE INDEX dispatch_claim ON dispatch (namespace, route, class, dispatch_no);
```

## MySQL schema

```sql
CREATE TABLE meta (
  id              smallint NOT NULL PRIMARY KEY CHECK (id = 1),
  schema_version  int      NOT NULL,
  compatible_from int      NOT NULL
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE migration (
  version     int    NOT NULL,
  step        int    NOT NULL,
  finished_at bigint NOT NULL,
  PRIMARY KEY (version, step)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE graph (
  graph_no     bigint       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  namespace    varchar(128) NOT NULL,
  graph_id     varchar(128) NOT NULL,
  incarnation  bigint       NOT NULL,
  owner        varchar(128) NOT NULL,
  sink         varchar(128),
  state        smallint     NOT NULL,
  revision     int          NOT NULL,
  open_tasks   int          NOT NULL,
  next_task    int          NOT NULL,
  next_attempt int          NOT NULL,
  next_seq     bigint       NOT NULL,
  acked_seq    bigint       NOT NULL,
  feed_tries   int          NOT NULL,
  feed_wake_at bigint,
  wake_at      bigint,
  created_at   bigint       NOT NULL,
  settled_at   bigint,
  retain_ms    bigint       NOT NULL,
  UNIQUE KEY graph_name (namespace, graph_id),
  KEY graph_wake (wake_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE revision (
  graph_no     bigint        NOT NULL,
  revision     int           NOT NULL,
  request_hash varbinary(33) NOT NULL,
  applied_at   bigint        NOT NULL,
  PRIMARY KEY (graph_no, revision)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE task (
  graph_no      bigint        NOT NULL,
  task_no       int           NOT NULL,
  task_key      varchar(128)  NOT NULL,
  kind          varchar(128)  NOT NULL,
  pool_id       varchar(128)  NOT NULL,
  class         smallint      NOT NULL,
  max_tries     smallint      NOT NULL,
  max_attempts  smallint      NOT NULL,
  spec_hash     varbinary(33) NOT NULL,
  generation    int           NOT NULL,
  state         smallint      NOT NULL,
  deps_left     int           NOT NULL,
  tries         smallint      NOT NULL,
  attempts      int           NOT NULL,
  last_attempt  int,
  ready_at      bigint,
  wake_at       bigint,
  inputs_hash   varbinary(33),
  result_hash   varbinary(33),
  result_digest varbinary(33),
  delay_ms      bigint,
  PRIMARY KEY (graph_no, task_no),
  UNIQUE KEY task_name (graph_no, task_key),
  KEY task_ready (graph_no, state, pool_id, class, task_no),
  KEY task_wake (graph_no, wake_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE task_body (
  graph_no              bigint     NOT NULL,
  task_no               int        NOT NULL,
  payload               mediumblob NOT NULL,
  result                mediumblob,
  error                 text CHARACTER SET utf8mb4,
  checkpoint            blob,
  checkpoint_generation int,
  checkpoint_no         int,
  PRIMARY KEY (graph_no, task_no)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE edge (
  graph_no     bigint   NOT NULL,
  child        int      NOT NULL,
  parent       int      NOT NULL,
  satisfied_by smallint NOT NULL,
  PRIMARY KEY (graph_no, child, parent),
  KEY edge_parent (graph_no, parent)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE attempt (
  graph_no    bigint        NOT NULL,
  task_no     int           NOT NULL,
  attempt     int           NOT NULL,
  generation  int           NOT NULL,
  state       smallint      NOT NULL,
  token_key   int           NOT NULL,
  pool_id     varchar(128)  NOT NULL,
  slot_no     bigint        NOT NULL,
  executor    varchar(128),
  granted_at  bigint        NOT NULL,
  started_at  bigint,
  lease_until bigint        NOT NULL,
  deadline    bigint,
  ended_at    bigint,
  error_class smallint,
  woken       smallint     NOT NULL,
  PRIMARY KEY (graph_no, task_no, attempt)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE graph_slot (
  graph_no       bigint       NOT NULL,
  pool_id        varchar(128) NOT NULL,
  slot_no        bigint       NOT NULL,
  task_no        int,
  attempt        int,
  route          varchar(128) NOT NULL,
  max_attempt_ms bigint       NOT NULL,
  wake_at        bigint,
  outcome        smallint,
  released_seq   bigint,
  PRIMARY KEY (graph_no, pool_id, slot_no)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE pool_link (
  graph_no  bigint       NOT NULL,
  pool_id   varchar(128) NOT NULL,
  seq       bigint       NOT NULL,
  acked_seq bigint       NOT NULL,
  last_slot bigint       NOT NULL,
  wake_at   bigint,
  PRIMARY KEY (graph_no, pool_id)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE event (
  graph_no    bigint       NOT NULL,
  seq         bigint       NOT NULL,
  recorded_at bigint       NOT NULL,
  type        varchar(128) NOT NULL,
  task_key    varchar(128),
  generation  int,
  body        mediumblob   NOT NULL,
  PRIMARY KEY (graph_no, seq)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE pool (
  pool_no        bigint       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  namespace      varchar(128) NOT NULL,
  pool_id        varchar(128) NOT NULL,
  route          varchar(128) NOT NULL,
  capacity       int          NOT NULL,
  working        int          NOT NULL,
  max_attempt_ms bigint       NOT NULL,
  max_per_owner  int,
  state          smallint     NOT NULL,
  state_until    bigint,
  failures       int          NOT NULL,
  throttled_at   bigint,
  recover_at     bigint,
  epoch_slot     bigint       NOT NULL,
  next_slot      bigint       NOT NULL,
  next_turn      bigint       NOT NULL,
  wake_at        bigint,
  rate_slots     int,
  rate_ms        bigint,
  rate_until     bigint,
  UNIQUE KEY pool_name (namespace, pool_id),
  KEY pool_wake (wake_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE pool_rate (
  pool_no  bigint NOT NULL,
  began_at bigint NOT NULL,
  slots    int    NOT NULL,
  PRIMARY KEY (pool_no, began_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE pool_class (
  pool_no  bigint   NOT NULL,
  class    smallint NOT NULL,
  reserved int      NOT NULL,
  PRIMARY KEY (pool_no, class)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE demand (
  pool_no  bigint       NOT NULL,
  graph_id varchar(128) NOT NULL,
  class    smallint     NOT NULL,
  owner    varchar(128) NOT NULL,
  waiting  int          NOT NULL,
  PRIMARY KEY (pool_no, graph_id, class)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE pool_graph (
  pool_no     bigint       NOT NULL,
  graph_id    varchar(128) NOT NULL,
  incarnation bigint       NOT NULL,
  seq         bigint       NOT NULL,
  PRIMARY KEY (pool_no, graph_id)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE owner_turn (
  pool_no bigint       NOT NULL,
  owner   varchar(128) NOT NULL,
  turn    bigint       NOT NULL,
  PRIMARY KEY (pool_no, owner)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE pool_slot (
  pool_no    bigint       NOT NULL,
  slot_no    bigint       NOT NULL,
  graph_id   varchar(128) NOT NULL,
  class      smallint     NOT NULL,
  owner      varchar(128) NOT NULL,
  offered    smallint     NOT NULL,
  granted_at bigint       NOT NULL,
  expires_at bigint       NOT NULL,
  wake_at    bigint,
  PRIMARY KEY (pool_no, slot_no)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE dispatch (
  dispatch_no  bigint       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  namespace    varchar(128) NOT NULL,
  route        varchar(128) NOT NULL,
  class        smallint     NOT NULL,
  graph_no     bigint       NOT NULL,
  graph_id     varchar(128) NOT NULL,
  incarnation  bigint       NOT NULL,
  task_key     varchar(128) NOT NULL,
  kind         varchar(128) NOT NULL,
  attempt      int          NOT NULL,
  token_key    int          NOT NULL,
  sends        int          NOT NULL,
  available_at bigint       NOT NULL,
  UNIQUE KEY dispatch_attempt (graph_no, attempt),
  KEY dispatch_claim (namespace, route, class, dispatch_no)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;
```

## Measurements

On 2026-12-26, the schemas were tested on PostgreSQL 18.7 and 19.0 and on MySQL 9.7.4 and 26.10.0. All four databases ran on an Apple M1 that was busy with other work. This was before the engine existed, so a script executed the transition SQL. [testing.md](testing.md#performance) has the results of the engine itself.

On all four versions:

- Every schema statement was accepted, and names differing only in case stayed distinct.
- Queries for ready tasks, due tasks, dependents, timers, and claims used the intended index.
- Eight connections updated the same graph 200 times without a lost update and claimed 400 attempts without claiming one twice.

| | PostgreSQL 19 | MySQL 9.7 |
|---|---|---|
| Submitting a graph with 20,000 tasks | 0.5 s | 1.0 s |
| Loading 20,000 tasks and 15,000 dependencies for an amendment | 0.04 s | 0.03 s |
| Tasks per second, 8 graphs in one pool, 8 connections | 793 | 428 |

A task takes three transactions in its graph and one in the pool. The script sent each statement separately to a database on the same machine, and macOS does not force every commit to disk. The numbers show that the schemas and locks work; they say little about a database reached over a network.
