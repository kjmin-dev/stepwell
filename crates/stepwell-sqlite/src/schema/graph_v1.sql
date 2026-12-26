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
  result_digest BLOB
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
