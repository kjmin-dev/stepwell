-- The primary key makes sure that each outcome is processed once.
CREATE TABLE outcome (
  graph      TEXT    NOT NULL,
  task       TEXT    NOT NULL,
  generation INTEGER NOT NULL,
  type       TEXT    NOT NULL,
  result     TEXT,
  PRIMARY KEY (graph, task, generation)
);
