//! How rows are written.

use std::marker::PhantomData;

use stepwell_core::columns::tables::{
    attempt, demand, dispatch, edge, event, graph, graph_slot, owner_turn, pool, pool_class,
    pool_graph, pool_link, pool_rate, pool_slot, revision, task, task_body,
};
use stepwell_core::columns::{
    AttemptProgress, Column, Encode, Finished, GraphProgress, PoolProgress, SlotUse,
    TaskDefinition, TaskProgress, Value, belong_to,
};
use stepwell_core::graph::Dispatch;
use stepwell_core::model::{
    AttemptRow, Checkpoint, DemandRow, EdgeRow, EventRow, GraphRow, GraphSlotRow, LinkRow,
    PoolGraphRow, PoolRow, PoolSlotRow, TaskRow,
};

use crate::batch::Write;

/// What happens to a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Inserts it.
    Insert,
    /// Inserts a graph or a pool and returns the number that the database has given it.
    InsertParent,
    /// Inserts it, or does nothing if a row with the same key exists.
    InsertNew,
    /// Inserts it, or replaces all columns of a row with the same key.
    Upsert,
    /// Changes the columns that are not in the key.
    Update,
    /// Deletes all rows with these values in the key.
    Delete,
}

/// A table that rows are written to.
#[derive(Debug)]
pub struct Table {
    /// The name.
    pub name: &'static str,
    /// The column with the number of the graph or pool. It is the first one of the primary key.
    pub parent: &'static str,
    /// How many columns of the key identify rows whose writes keep their order. It is less than
    /// the whole key if rows are deleted by a part of it.
    pub(crate) order: usize,
}

const fn table(name: &'static str, parent: &'static str, order: usize) -> Table {
    Table {
        name,
        parent,
        order,
    }
}

const GRAPH: &str = "graph_no";
const POOL: &str = "pool_no";

pub(crate) static GRAPHS: Table = table(graph::TABLE.name, GRAPH, 0);
pub(crate) static REVISIONS: Table = table(revision::TABLE.name, GRAPH, 1);
pub(crate) static TASKS: Table = table(task::TABLE.name, GRAPH, 1);
pub(crate) static BODIES: Table = table(task_body::TABLE.name, GRAPH, 1);
pub(crate) static EDGES: Table = table(edge::TABLE.name, GRAPH, 1);
pub(crate) static ATTEMPTS: Table = table(attempt::TABLE.name, GRAPH, 1);
pub(crate) static SLOTS: Table = table(graph_slot::TABLE.name, GRAPH, 2);
pub(crate) static LINKS: Table = table(pool_link::TABLE.name, GRAPH, 1);
pub(crate) static EVENTS: Table = table(event::TABLE.name, GRAPH, 1);
pub(crate) static DISPATCHES: Table = table(dispatch::TABLE.name, GRAPH, 1);
pub(crate) static POOLS: Table = table(pool::TABLE.name, POOL, 0);
pub(crate) static CLASSES: Table = table(pool_class::TABLE.name, POOL, 1);
pub(crate) static DEMANDS: Table = table(demand::TABLE.name, POOL, 2);
pub(crate) static POOL_GRAPHS: Table = table(pool_graph::TABLE.name, POOL, 1);
pub(crate) static TURNS: Table = table(owner_turn::TABLE.name, POOL, 1);
pub(crate) static POOL_SLOTS: Table = table(pool_slot::TABLE.name, POOL, 1);
pub(crate) static RATES: Table = table(pool_rate::TABLE.name, POOL, 1);

/// One way to write rows of a table. Many rows can share a statement.
#[derive(Debug)]
pub struct Shape {
    /// Its name in this crate.
    pub name: &'static str,
    /// The table.
    pub table: &'static Table,
    /// What happens to the rows.
    pub kind: Kind,
    /// The columns of the values, without the number of the graph or pool.
    pub columns: &'static [Column],
}

/// A way to write the columns `C`.
pub(crate) struct Stored<C> {
    pub shape: Shape,
    pub types: PhantomData<fn(C)>,
}

/// Defines ways to write rows, and a list of all of them.
macro_rules! writes {
    ($(#[$doc:meta])* $list:ident; $($name:ident: $kind:ident $table:ident ($columns:ty);)*) => {
        $(
            pub(crate) static $name: Stored<$columns> = {
                const COLUMNS: &[Column] = stepwell_core::columns!($columns);
                const { assert!(belong_to(COLUMNS, $table.name), "wrong table") };
                Stored {
                    shape: Shape {
                        name: stringify!($name),
                        table: &$table,
                        kind: Kind::$kind,
                        columns: COLUMNS,
                    },
                    types: PhantomData,
                }
            };
        )*

        $(#[$doc])*
        pub static $list: &[&Shape] = &[$(&$name.shape),*];
    };
}

writes! {
    /// All ways to write rows.
    SHAPES;

    INSERT_GRAPH: InsertParent GRAPHS (GraphRow);
    UPDATE_GRAPH: Update GRAPHS (GraphProgress);

    INSERT_REVISION: Insert REVISIONS
        ((revision::revision, revision::request_hash, revision::applied_at));

    INSERT_TASK: Insert TASKS (TaskRow);
    UPDATE_TASK_DEFINITION: Update TASKS (TaskDefinition);
    UPDATE_TASK: Update TASKS (TaskProgress);
    UPDATE_TASK_AND_TIMER: Update TASKS ((TaskProgress, task::wake_at));
    UPDATE_DEPS_LEFT: Update TASKS ((task::task_no, task::deps_left));
    DELETE_TASK: Delete TASKS (task::task_no);

    INSERT_BODY: Insert BODIES ((task_body::task_no, task_body::payload));
    UPDATE_PAYLOAD: Update BODIES ((task_body::task_no, task_body::payload));
    UPDATE_RESULT: Update BODIES (Finished<task_body::result>);
    UPDATE_ERROR: Update BODIES (Finished<task_body::error>);
    UPDATE_CHECKPOINT: Update BODIES ((task_body::task_no, Checkpoint));
    DELETE_BODY: Delete BODIES (task_body::task_no);

    INSERT_EDGE: Insert EDGES (EdgeRow);
    DELETE_EDGES_OF: Delete EDGES (edge::child);

    INSERT_ATTEMPT: Insert ATTEMPTS (AttemptRow);
    UPDATE_ATTEMPT: Update ATTEMPTS (AttemptProgress);
    DELETE_ATTEMPT: Delete ATTEMPTS ((attempt::task_no, attempt::attempt));
    DELETE_ATTEMPTS_OF: Delete ATTEMPTS (attempt::task_no);

    INSERT_SLOT: Insert SLOTS (GraphSlotRow);
    UPDATE_SLOT: Update SLOTS (SlotUse);
    DELETE_SLOT: Delete SLOTS ((graph_slot::pool_id, graph_slot::slot_no));

    PUT_LINK: Upsert LINKS (LinkRow);

    INSERT_EVENT: Insert EVENTS (EventRow);

    INSERT_DISPATCH: InsertNew DISPATCHES ((Dispatch, dispatch::sends, dispatch::available_at));
    DELETE_DISPATCH: Delete DISPATCHES (dispatch::attempt);

    INSERT_POOL: InsertParent POOLS (PoolRow);
    UPDATE_POOL: Update POOLS (PoolProgress);

    PUT_CLASS: Upsert CLASSES ((pool_class::class, pool_class::reserved));
    DELETE_CLASS: Delete CLASSES (pool_class::class);

    PUT_DEMAND: Upsert DEMANDS (((demand::graph_id, demand::class), DemandRow));
    DELETE_DEMAND: Delete DEMANDS ((demand::graph_id, demand::class));

    PUT_POOL_GRAPH: Upsert POOL_GRAPHS ((pool_graph::graph_id, PoolGraphRow));
    DELETE_POOL_GRAPH: Delete POOL_GRAPHS (pool_graph::graph_id);

    PUT_TURN: Upsert TURNS ((owner_turn::owner, owner_turn::turn));
    DELETE_TURN: Delete TURNS (owner_turn::owner);

    PUT_POOL_SLOT: Upsert POOL_SLOTS ((pool_slot::slot_no, PoolSlotRow));
    DELETE_POOL_SLOT: Delete POOL_SLOTS (pool_slot::slot_no);

    PUT_RATE: Upsert RATES ((pool_rate::began_at, pool_rate::slots));
    DELETE_RATE: Delete RATES (pool_rate::began_at);
}

impl<C: Encode> Stored<C> {
    /// Writes one row.
    pub fn write<'a>(&'static self, from: C::Ref<'a>) -> Write<'a> {
        let mut row = vec![Value::Null; C::WIDTH];
        C::encode(from, &mut row);
        Write {
            shape: &self.shape,
            rows: vec![row],
        }
    }
}
