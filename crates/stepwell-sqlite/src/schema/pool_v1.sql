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
  next_turn      INTEGER NOT NULL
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
  since    INTEGER NOT NULL,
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
