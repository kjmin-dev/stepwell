//! The tables that rows are written to.

/// Type of a column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Type {
    Int,
    Text,
    Blob,
}

/// How rows are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Insert,
    /// Does nothing if a row with the same key exists.
    InsertNew,
    /// Replaces all columns of a row with the same key.
    Upsert,
    Update,
    Delete,
}

/// A table. The number of the graph or pool is the first column of the primary key and is not
/// listed.
#[derive(Debug)]
pub(crate) struct Table {
    pub name: &'static str,
    /// The column with the number of the graph or pool.
    pub parent: &'static str,
    /// The rest of the primary key.
    pub key: &'static [&'static str],
    /// How many columns of the key identify rows whose writes keep their order. It is less than
    /// the whole key if rows are deleted by a part of it.
    pub order: usize,
    /// All columns, beginning with the key.
    pub all: &'static [&'static str],
}

const GRAPH: &str = "graph_no";
const POOL: &str = "pool_no";

macro_rules! table {
    ($id:ident, $name:literal, $parent:expr, [$($key:literal),*], $order:literal, [$($column:literal),*]) => {
        pub(crate) static $id: Table = Table {
            name: $name,
            parent: $parent,
            key: &[$($key),*],
            order: $order,
            all: &[$($key,)* $($column),*],
        };
    };
}

table!(
    GRAPHS,
    "graph",
    GRAPH,
    [],
    0,
    [
        "namespace",
        "graph_id",
        "incarnation",
        "owner",
        "sink",
        "state",
        "revision",
        "open_tasks",
        "next_task",
        "next_attempt",
        "next_seq",
        "acked_seq",
        "feed_tries",
        "feed_wake_at",
        "created_at",
        "settled_at",
        "retain_ms"
    ]
);
table!(
    REVISIONS,
    "revision",
    GRAPH,
    ["revision"],
    1,
    ["request_hash", "applied_at"]
);
table!(
    TASKS,
    "task",
    GRAPH,
    ["task_no"],
    1,
    [
        "task_key",
        "kind",
        "pool_id",
        "class",
        "max_tries",
        "max_attempts",
        "spec_hash",
        "generation",
        "state",
        "deps_left",
        "tries",
        "attempts",
        "last_attempt",
        "ready_at",
        "wake_at",
        "inputs_hash",
        "result_hash",
        "result_digest"
    ]
);
table!(BODIES, "task_body", GRAPH, ["task_no"], 1, ["payload"]);
table!(
    EDGES,
    "edge",
    GRAPH,
    ["child", "parent"],
    1,
    ["satisfied_by"]
);
table!(
    ATTEMPTS,
    "attempt",
    GRAPH,
    ["task_no", "attempt"],
    1,
    [
        "generation",
        "state",
        "token_key",
        "pool_id",
        "slot_no",
        "executor",
        "granted_at",
        "started_at",
        "lease_until",
        "deadline",
        "ended_at",
        "error_class",
        "woken"
    ]
);
table!(
    SLOTS,
    "graph_slot",
    GRAPH,
    ["pool_id", "slot_no"],
    2,
    [
        "task_no",
        "attempt",
        "route",
        "max_attempt_ms",
        "wake_at",
        "outcome",
        "released_seq"
    ]
);
table!(
    LINKS,
    "pool_link",
    GRAPH,
    ["pool_id"],
    1,
    ["seq", "acked_seq", "last_slot", "wake_at"]
);
table!(
    EVENTS,
    "event",
    GRAPH,
    ["seq"],
    1,
    ["recorded_at", "type", "task_key", "generation", "body"]
);
table!(
    DISPATCHES,
    "dispatch",
    GRAPH,
    ["attempt"],
    1,
    [
        "namespace",
        "route",
        "class",
        "graph_id",
        "incarnation",
        "task_key",
        "kind",
        "token_key",
        "sends",
        "available_at"
    ]
);
table!(
    POOLS,
    "pool",
    POOL,
    [],
    0,
    [
        "namespace",
        "pool_id",
        "route",
        "capacity",
        "working",
        "max_attempt_ms",
        "max_per_owner",
        "state",
        "state_until",
        "failures",
        "throttled_at",
        "recover_at",
        "epoch_slot",
        "next_slot",
        "next_turn"
    ]
);
table!(CLASSES, "pool_class", POOL, ["class"], 1, ["reserved"]);
table!(
    DEMANDS,
    "demand",
    POOL,
    ["graph_id", "class"],
    2,
    ["owner", "waiting"]
);
table!(
    POOL_GRAPHS,
    "pool_graph",
    POOL,
    ["graph_id"],
    1,
    ["incarnation", "seq"]
);
table!(TURNS, "owner_turn", POOL, ["owner"], 1, ["turn"]);
table!(
    POOL_SLOTS,
    "pool_slot",
    POOL,
    ["slot_no"],
    1,
    [
        "graph_id",
        "class",
        "owner",
        "offered",
        "granted_at",
        "expires_at",
        "wake_at"
    ]
);

/// The type of a column. A name has the same type in every table.
pub(crate) fn type_of(column: &str) -> Type {
    match column {
        "namespace" | "graph_id" | "pool_id" | "route" | "owner" | "sink" | "task_key" | "kind"
        | "executor" | "type" | "error" => Type::Text,
        "request_hash" | "spec_hash" | "inputs_hash" | "result_hash" | "result_digest"
        | "payload" | "result" | "checkpoint" | "body" => Type::Blob,
        _ => Type::Int,
    }
}
