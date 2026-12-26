//! Loading and writing the rows of a pool.

use stepwell_core::columns::tables::{
    demand, owner_turn, pool, pool_class, pool_graph, pool_rate, pool_slot,
};
use stepwell_core::columns::{Computed, PoolProgress};
use stepwell_core::model::{DemandRow, PoolGraphRow, PoolRow, PoolSlotRow};
use stepwell_core::pool::{Change, Rows};
use stepwell_core::{Millis, Name};

use crate::statement::statements;
use crate::{Connection, Error};

type Class = (pool_class::class, pool_class::reserved);
type Demand = ((demand::graph_id, demand::class), DemandRow);
type Graph = (pool_graph::graph_id, PoolGraphRow);
type Turn = (owner_turn::owner, owner_turn::turn);
type Slot = (pool_slot::slot_no, PoolSlotRow);
type Rate = (pool_rate::began_at, pool_rate::slots);

statements! { ALL;
    POOL: () => PoolRow = "SELECT {columns} FROM pool";
    IDENTITY: () => (pool::namespace, pool::pool_id) = "SELECT {columns} FROM pool";
    INSERT_POOL: PoolRow => () = "INSERT INTO pool (id, {names}) VALUES (1, {values})";
    UPDATE_POOL: PoolProgress => () = "UPDATE pool SET {set}";
    WAKE_AT: () => Computed<Option<Millis>> =
        "SELECT min(at) FROM (SELECT min(wake_at) AS at FROM pool_slot \
         UNION ALL SELECT min(expires_at) FROM pool_slot \
         UNION ALL SELECT state_until FROM pool \
         UNION ALL SELECT recover_at FROM pool \
         UNION ALL SELECT rate_until FROM pool)";

    CLASSES: () => Class = "SELECT {columns} FROM pool_class";
    PUT_CLASS: Class => () =
        "INSERT INTO pool_class ({names}) VALUES ({values}) ON CONFLICT (class) DO UPDATE SET {set}";
    DELETE_CLASS: pool_class::class => () = "DELETE FROM pool_class WHERE class = ?1";

    DEMAND: () => Demand = "SELECT {columns} FROM demand";
    PUT_DEMAND: Demand => () =
        "INSERT INTO demand ({names}) VALUES ({values}) \
         ON CONFLICT (graph_id, class) DO UPDATE SET {set}";
    DELETE_DEMAND: (demand::graph_id, demand::class) => () =
        "DELETE FROM demand WHERE graph_id = ?1 AND class = ?2";

    GRAPHS: () => Graph = "SELECT {columns} FROM pool_graph";
    /// Graphs with demand or slots.
    ACTIVE_GRAPHS: () => Graph =
        "SELECT {columns} FROM pool_graph WHERE graph_id IN \
         (SELECT graph_id FROM demand UNION SELECT graph_id FROM pool_slot)";
    GRAPH: pool_graph::graph_id => Graph = "SELECT {columns} FROM pool_graph WHERE graph_id = ?1";
    PUT_GRAPH: Graph => () =
        "INSERT INTO pool_graph ({names}) VALUES ({values}) \
         ON CONFLICT (graph_id) DO UPDATE SET {set}";
    DELETE_GRAPH: pool_graph::graph_id => () = "DELETE FROM pool_graph WHERE graph_id = ?1";

    TURNS: () => Turn = "SELECT {columns} FROM owner_turn";
    PUT_TURN: Turn => () =
        "INSERT INTO owner_turn ({names}) VALUES ({values}) ON CONFLICT (owner) DO UPDATE SET {set}";
    DELETE_TURN: owner_turn::owner => () = "DELETE FROM owner_turn WHERE owner = ?1";

    SLOTS: () => Slot = "SELECT {columns} FROM pool_slot";
    PUT_SLOT: Slot => () =
        "INSERT INTO pool_slot ({names}) VALUES ({values}) \
         ON CONFLICT (slot_no) DO UPDATE SET {set}";
    DELETE_SLOT: pool_slot::slot_no => () = "DELETE FROM pool_slot WHERE slot_no = ?1";

    RATES: () => Rate = "SELECT {columns} FROM pool_rate";
    PUT_RATE: Rate => () =
        "INSERT INTO pool_rate ({names}) VALUES ({values}) ON CONFLICT (began_at) DO UPDATE SET {set}";
    DELETE_RATE: pool_rate::began_at => () = "DELETE FROM pool_rate WHERE began_at = ?1";
}

/// Reads the rows of a pool. With `graphs`, rows of `pool_graph` are left out unless the graph is
/// in the list or has demand or slots.
pub(crate) fn load<C: Connection>(
    db: &C,
    graphs: Option<&[Name]>,
) -> Result<Rows, Error<C::Error>> {
    let Some(pool) = POOL.first(db, ())? else {
        return Ok(Rows::default());
    };
    let found = match graphs {
        Some(_) => ACTIVE_GRAPHS.read(db, ()),
        None => GRAPHS.read(db, ()),
    };
    let mut rows = Rows {
        pool: Some(pool),
        classes: CLASSES.read(db, ())?.into_iter().collect(),
        demand: DEMAND.read(db, ())?.into_iter().collect(),
        graphs: found?.into_iter().collect(),
        turns: TURNS.read(db, ())?.into_iter().collect(),
        slots: SLOTS.read(db, ())?.into_iter().collect(),
        rates: RATES.read(db, ())?.into_iter().collect(),
    };
    for graph in graphs.unwrap_or_default() {
        if !rows.graphs.contains_key(graph) {
            rows.graphs.extend(GRAPH.first(db, graph)?);
        }
    }
    Ok(rows)
}

pub(crate) fn write<C: Connection>(db: &C, change: &Change) -> Result<(), Error<C::Error>> {
    match change {
        Change::InsertPool(row) => INSERT_POOL.run(db, row),
        Change::UpdatePool(row) => UPDATE_POOL.run(db, row),
        Change::PutClass(class, reserved) => PUT_CLASS.run(db, (class, reserved)),
        Change::DeleteClass(class) => DELETE_CLASS.run(db, class),
        Change::PutDemand(graph, class, row) => PUT_DEMAND.run(db, ((graph, class), row)),
        Change::DeleteDemand(graph, class) => DELETE_DEMAND.run(db, (graph, class)),
        Change::PutGraph(graph, row) => PUT_GRAPH.run(db, (graph, row)),
        Change::DeleteGraph(graph) => DELETE_GRAPH.run(db, graph),
        Change::PutTurn(owner, turn) => PUT_TURN.run(db, (owner, turn)),
        Change::DeleteTurn(owner) => DELETE_TURN.run(db, owner),
        Change::PutSlot(no, row) => PUT_SLOT.run(db, (no, row)),
        Change::DeleteSlot(no) => DELETE_SLOT.run(db, no),
        Change::PutRate(at, slots) => PUT_RATE.run(db, (at, slots)),
        Change::DeleteRate(at) => DELETE_RATE.run(db, at),
    }
}

pub(crate) fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    Ok(WAKE_AT.first(db, ())?.flatten())
}
