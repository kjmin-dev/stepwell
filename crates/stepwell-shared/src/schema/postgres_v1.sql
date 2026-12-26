-- Each statement is one step of the migration. docs/storage-shared.md describes the tables.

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
  CONSTRAINT pool_name UNIQUE (namespace, pool_id)
) WITH (fillfactor = 80);

CREATE INDEX pool_wake ON pool (wake_at) WHERE wake_at IS NOT NULL;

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
  since    bigint           NOT NULL,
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
