-- Each statement is one step of the migration. docs/storage-shared.md describes the tables.

CREATE TABLE IF NOT EXISTS meta (
  id              smallint NOT NULL PRIMARY KEY CHECK (id = 1),
  schema_version  int      NOT NULL,
  compatible_from int      NOT NULL
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS migration (
  version     int    NOT NULL,
  step        int    NOT NULL,
  finished_at bigint NOT NULL,
  PRIMARY KEY (version, step)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS graph (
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

CREATE TABLE IF NOT EXISTS revision (
  graph_no     bigint        NOT NULL,
  revision     int           NOT NULL,
  request_hash varbinary(33) NOT NULL,
  applied_at   bigint        NOT NULL,
  PRIMARY KEY (graph_no, revision)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS task (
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
  PRIMARY KEY (graph_no, task_no),
  UNIQUE KEY task_name (graph_no, task_key),
  KEY task_ready (graph_no, state, pool_id, class, task_no),
  KEY task_wake (graph_no, wake_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS task_body (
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

CREATE TABLE IF NOT EXISTS edge (
  graph_no     bigint   NOT NULL,
  child        int      NOT NULL,
  parent       int      NOT NULL,
  satisfied_by smallint NOT NULL,
  PRIMARY KEY (graph_no, child, parent),
  KEY edge_parent (graph_no, parent)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS attempt (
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

CREATE TABLE IF NOT EXISTS graph_slot (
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

CREATE TABLE IF NOT EXISTS pool_link (
  graph_no  bigint       NOT NULL,
  pool_id   varchar(128) NOT NULL,
  seq       bigint       NOT NULL,
  acked_seq bigint       NOT NULL,
  last_slot bigint       NOT NULL,
  wake_at   bigint,
  PRIMARY KEY (graph_no, pool_id)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS event (
  graph_no    bigint       NOT NULL,
  seq         bigint       NOT NULL,
  recorded_at bigint       NOT NULL,
  type        varchar(128) NOT NULL,
  task_key    varchar(128),
  generation  int,
  body        mediumblob   NOT NULL,
  PRIMARY KEY (graph_no, seq)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS pool (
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
  UNIQUE KEY pool_name (namespace, pool_id),
  KEY pool_wake (wake_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS pool_class (
  pool_no  bigint   NOT NULL,
  class    smallint NOT NULL,
  reserved int      NOT NULL,
  PRIMARY KEY (pool_no, class)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS demand (
  pool_no  bigint       NOT NULL,
  graph_id varchar(128) NOT NULL,
  class    smallint     NOT NULL,
  owner    varchar(128) NOT NULL,
  waiting  int          NOT NULL,
  since    bigint       NOT NULL,
  PRIMARY KEY (pool_no, graph_id, class)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS pool_graph (
  pool_no     bigint       NOT NULL,
  graph_id    varchar(128) NOT NULL,
  incarnation bigint       NOT NULL,
  seq         bigint       NOT NULL,
  PRIMARY KEY (pool_no, graph_id)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS owner_turn (
  pool_no bigint       NOT NULL,
  owner   varchar(128) NOT NULL,
  turn    bigint       NOT NULL,
  PRIMARY KEY (pool_no, owner)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;

CREATE TABLE IF NOT EXISTS pool_slot (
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

CREATE TABLE IF NOT EXISTS dispatch (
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
