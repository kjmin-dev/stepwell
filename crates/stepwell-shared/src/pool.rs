//! Reading and writing the rows of a pool.

use stepwell_core::Name;
use stepwell_core::columns::tables::{demand, owner_turn, pool_class, pool_graph, pool_slot};
use stepwell_core::model::{DemandRow, PoolGraphRow, PoolRow, PoolSlotRow};
use stepwell_core::pool::{Change, Command, Load, Pool, Rows};

use crate::batch::{Query, Write, Writes};
use crate::database::{Machine, Parent, pools};
use crate::statement::{Int, Select, Texts, statements};
use crate::tables::{
    DELETE_CLASS, DELETE_DEMAND, DELETE_POOL_GRAPH, DELETE_POOL_SLOT, DELETE_TURN, INSERT_POOL,
    PUT_CLASS, PUT_DEMAND, PUT_POOL_GRAPH, PUT_POOL_SLOT, PUT_TURN, UPDATE_POOL,
};

type Graph = (pool_graph::graph_id, PoolGraphRow);

statements! { ALL;
    POOL: Int => PoolRow = "SELECT {columns} FROM pool WHERE pool_no = $1";
    /// Stores the time of the next timer, together with `WAKE_SELF`.
    WAKE: Int => () =
        "UPDATE pool SET wake_at = (SELECT min(at) FROM ( \
         SELECT min(wake_at) AS at FROM pool_slot WHERE pool_no = $1 \
         UNION ALL SELECT min(expires_at) FROM pool_slot WHERE pool_no = $1) w) \
         WHERE pool_no = $1";
    WAKE_SELF: Int => () =
        "UPDATE pool SET wake_at = nullif(least( \
         coalesce(wake_at, 9223372036854775807), coalesce(state_until, 9223372036854775807), \
         coalesce(recover_at, 9223372036854775807)), 9223372036854775807) WHERE pool_no = $1";
    CLASSES: Int => (pool_class::class, pool_class::reserved) =
        "SELECT {columns} FROM pool_class WHERE pool_no = $1";
    DEMAND: Int => ((demand::graph_id, demand::class), DemandRow) =
        "SELECT {columns} FROM demand WHERE pool_no = $1";
    TURNS: Int => (owner_turn::owner, owner_turn::turn) =
        "SELECT {columns} FROM owner_turn WHERE pool_no = $1";
    SLOTS: Int => (pool_slot::slot_no, PoolSlotRow) =
        "SELECT {columns} FROM pool_slot WHERE pool_no = $1";
    GRAPHS: Int => Graph = "SELECT {columns} FROM pool_graph WHERE pool_no = $1";
    /// The graphs in the list, and those with demand or slots.
    ACTIVE_GRAPHS: (Int, Texts) => Graph =
        "SELECT {columns} FROM pool_graph WHERE pool_no = $1 \
         AND (graph_id = ANY($2) \
         OR graph_id IN (SELECT graph_id FROM demand WHERE pool_no = $1) \
         OR graph_id IN (SELECT graph_id FROM pool_slot WHERE pool_no = $1))";
}

/// The queries for all rows. With `graphs`, rows of `pool_graph` are left out unless the graph is
/// in the list or has demand or slots.
pub(crate) fn queries(no: i64, graphs: Option<&[Name]>) -> Vec<Query<'_, Rows>> {
    let add_graph = |(graph, row), rows: &mut Rows| {
        rows.graphs.insert(graph, row);
    };
    vec![
        POOL.each(no, |row, rows: &mut Rows| rows.pool = Some(row)),
        CLASSES.each(no, |row, rows: &mut Rows| rows.classes.extend([row])),
        DEMAND.each(no, |row, rows: &mut Rows| rows.demand.extend([row])),
        TURNS.each(no, |row, rows: &mut Rows| rows.turns.extend([row])),
        SLOTS.each(no, |row, rows: &mut Rows| rows.slots.extend([row])),
        match graphs {
            None => GRAPHS.each(no, add_graph),
            Some(graphs) => {
                let names = graphs.iter().map(Name::as_str).collect();
                ACTIVE_GRAPHS.each((no, names), add_graph)
            }
        },
    ]
}

impl Machine for Pool {
    const PARENT: &'static Parent = &pools::PARENT;
    const WAKE: [&'static Select<Int, ()>; 2] = [&WAKE, &WAKE_SELF];

    fn queries(no: i64, loads: &[Load]) -> Vec<Query<'_, Rows>> {
        loads
            .iter()
            .flat_map(|Load::Everything { graphs }| queries(no, graphs.as_deref()))
            .collect()
    }

    fn inserted(change: &Change) -> Option<Write<'_>> {
        let Change::InsertPool(row) = change else {
            return None;
        };
        Some(INSERT_POOL.write(row))
    }

    fn is_erase(_: &Change) -> bool {
        false
    }

    fn write<'a>(change: &'a Change, writes: &mut Writes<'a>) {
        match change {
            // The caller handles it because it creates the number of the pool.
            Change::InsertPool(_) => {}
            Change::UpdatePool(row) => writes.add(&UPDATE_POOL, row),
            Change::PutClass(class, reserved) => writes.add(&PUT_CLASS, (class, reserved)),
            Change::DeleteClass(class) => writes.add(&DELETE_CLASS, class),
            Change::PutDemand(graph, class, row) => writes.add(&PUT_DEMAND, ((graph, class), row)),
            Change::DeleteDemand(graph, class) => writes.add(&DELETE_DEMAND, (graph, class)),
            Change::PutGraph(graph, row) => writes.add(&PUT_POOL_GRAPH, (graph, row)),
            Change::DeleteGraph(graph) => writes.add(&DELETE_POOL_GRAPH, graph),
            Change::PutTurn(owner, turn) => writes.add(&PUT_TURN, (owner, turn)),
            Change::DeleteTurn(owner) => writes.add(&DELETE_TURN, owner),
            Change::PutSlot(no, row) => writes.add(&PUT_POOL_SLOT, (no, row)),
            Change::DeleteSlot(no) => writes.add(&DELETE_POOL_SLOT, no),
        }
    }

    fn write_command<'a>(_: &'a Command, _: &'a i64, _: &mut Writes<'a>) {}
}
