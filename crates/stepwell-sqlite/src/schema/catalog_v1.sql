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
