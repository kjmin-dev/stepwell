//! Loading and writing the rows of a pool.

use stepwell_core::model::{DemandRow, PoolGraphRow, PoolSlotRow};
use stepwell_core::pool::{Change, Rows};
use stepwell_core::{Millis, Name};

use crate::rows::{POOL, class, int, name, number, pool, read, read_int};
use crate::{Connection, Error, Value};

/// Reads the rows of a pool. With `graphs`, rows of `pool_graph` are left out unless the graph is
/// in the list or has demand or slots.
pub(crate) fn load<C: Connection>(
    db: &C,
    graphs: Option<&[Name]>,
) -> Result<Rows, Error<C::Error>> {
    let mut rows = Rows {
        pool: read(db, &format!("SELECT {POOL} FROM pool"), &[], pool)?.pop(),
        ..Rows::default()
    };
    if rows.pool.is_none() {
        return Ok(rows);
    }
    rows.classes = read(db, "SELECT class, reserved FROM pool_class", &[], |row| {
        Ok((class(row, 0)?, number(row, 1, "pool_class.reserved")?))
    })?
    .into_iter()
    .collect();
    let sql = "SELECT graph_id, class, owner, waiting, since FROM demand";
    rows.demand = read(db, sql, &[], |row| {
        let value = DemandRow {
            owner: name(row, 2, "demand.owner")?,
            waiting: number(row, 3, "demand.waiting")?,
            since: int(row, 4, "demand.since")?,
        };
        Ok(((name(row, 0, "demand.graph_id")?, class(row, 1)?), value))
    })?
    .into_iter()
    .collect();
    rows.turns = read(db, "SELECT owner, turn FROM owner_turn", &[], |row| {
        Ok((
            name(row, 0, "owner_turn.owner")?,
            int(row, 1, "owner_turn.turn")?,
        ))
    })?
    .into_iter()
    .collect();
    let sql = "SELECT slot_no, graph_id, class, owner, offered, granted_at, expires_at, wake_at \
               FROM pool_slot";
    rows.slots = read(db, sql, &[], |row| {
        let value = PoolSlotRow {
            graph_id: name(row, 1, "pool_slot.graph_id")?,
            class: class(row, 2)?,
            owner: name(row, 3, "pool_slot.owner")?,
            offered: int(row, 4, "pool_slot.offered")? != 0,
            granted_at: int(row, 5, "pool_slot.granted_at")?,
            expires_at: int(row, 6, "pool_slot.expires_at")?,
            wake_at: row.int(7),
        };
        Ok((int(row, 0, "pool_slot.slot_no")?, value))
    })?
    .into_iter()
    .collect();
    let convert = |row: &dyn crate::Row| {
        let value = PoolGraphRow {
            incarnation: int(row, 1, "pool_graph.incarnation")?,
            seq: int(row, 2, "pool_graph.seq")?,
        };
        Ok((name(row, 0, "pool_graph.graph_id")?, value))
    };
    let Some(graphs) = graphs else {
        let sql = "SELECT graph_id, incarnation, seq FROM pool_graph";
        rows.graphs = read(db, sql, &[], convert)?.into_iter().collect();
        return Ok(rows);
    };
    let sql = "SELECT graph_id, incarnation, seq FROM pool_graph WHERE graph_id IN \
               (SELECT graph_id FROM demand UNION SELECT graph_id FROM pool_slot)";
    rows.graphs = read(db, sql, &[], convert)?.into_iter().collect();
    for graph in graphs
        .iter()
        .filter(|graph| !rows.graphs.contains_key(*graph))
        .collect::<Vec<_>>()
    {
        let sql = "SELECT graph_id, incarnation, seq FROM pool_graph WHERE graph_id = ?1";
        rows.graphs
            .extend(read(db, sql, &[graph.as_str().into()], convert)?);
    }
    Ok(rows)
}

pub(crate) fn write<C: Connection>(db: &C, change: &Change) -> Result<(), Error<C::Error>> {
    let run = |sql: &str, params: &[Value<'_>]| Ok(db.execute(sql, params)?);
    match change {
        Change::InsertPool(row) | Change::UpdatePool(row) => run(
            "INSERT INTO pool (id, namespace, pool_id, route, capacity, working, max_attempt_ms, \
             max_per_owner, state, state_until, failures, throttled_at, recover_at, epoch_slot, \
             next_slot, next_turn) \
             VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15) \
             ON CONFLICT (id) DO UPDATE SET route = ?3, capacity = ?4, working = ?5, \
             max_attempt_ms = ?6, max_per_owner = ?7, state = ?8, state_until = ?9, \
             failures = ?10, throttled_at = ?11, recover_at = ?12, epoch_slot = ?13, \
             next_slot = ?14, next_turn = ?15",
            &[
                row.namespace.as_str().into(),
                row.pool_id.as_str().into(),
                row.route.as_str().into(),
                row.capacity.into(),
                row.working.into(),
                row.max_attempt_ms.into(),
                row.max_per_owner.into(),
                row.state.code().into(),
                row.state_until.into(),
                row.failures.into(),
                row.throttled_at.into(),
                row.recover_at.into(),
                row.epoch_slot.into(),
                row.next_slot.into(),
                row.next_turn.into(),
            ],
        ),
        Change::PutClass(class, reserved) => run(
            "INSERT INTO pool_class (class, reserved) VALUES (?1, ?2) \
             ON CONFLICT (class) DO UPDATE SET reserved = ?2",
            &[(*class).into(), (*reserved).into()],
        ),
        Change::DeleteClass(class) => run(
            "DELETE FROM pool_class WHERE class = ?1",
            &[(*class).into()],
        ),
        Change::PutDemand(graph, class, row) => run(
            "INSERT INTO demand (graph_id, class, owner, waiting, since) \
             VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT (graph_id, class) DO UPDATE SET owner = ?3, waiting = ?4, since = ?5",
            &[
                graph.as_str().into(),
                (*class).into(),
                row.owner.as_str().into(),
                row.waiting.into(),
                row.since.into(),
            ],
        ),
        Change::DeleteDemand(graph, class) => run(
            "DELETE FROM demand WHERE graph_id = ?1 AND class = ?2",
            &[graph.as_str().into(), (*class).into()],
        ),
        Change::PutGraph(graph, row) => run(
            "INSERT INTO pool_graph (graph_id, incarnation, seq) VALUES (?1, ?2, ?3) \
             ON CONFLICT (graph_id) DO UPDATE SET incarnation = ?2, seq = ?3",
            &[
                graph.as_str().into(),
                row.incarnation.into(),
                row.seq.into(),
            ],
        ),
        Change::DeleteGraph(graph) => run(
            "DELETE FROM pool_graph WHERE graph_id = ?1",
            &[graph.as_str().into()],
        ),
        Change::PutTurn(owner, turn) => run(
            "INSERT INTO owner_turn (owner, turn) VALUES (?1, ?2) \
             ON CONFLICT (owner) DO UPDATE SET turn = ?2",
            &[owner.as_str().into(), (*turn).into()],
        ),
        Change::DeleteTurn(owner) => run(
            "DELETE FROM owner_turn WHERE owner = ?1",
            &[owner.as_str().into()],
        ),
        Change::PutSlot(no, row) => run(
            "INSERT INTO pool_slot (slot_no, graph_id, class, owner, offered, granted_at, \
             expires_at, wake_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
             ON CONFLICT (slot_no) DO UPDATE SET offered = ?5, wake_at = ?8",
            &[
                (*no).into(),
                row.graph_id.as_str().into(),
                row.class.into(),
                row.owner.as_str().into(),
                i64::from(row.offered).into(),
                row.granted_at.into(),
                row.expires_at.into(),
                row.wake_at.into(),
            ],
        ),
        Change::DeleteSlot(no) => run("DELETE FROM pool_slot WHERE slot_no = ?1", &[(*no).into()]),
    }
}

pub(crate) fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
    read_int(
        db,
        "SELECT min(at) FROM (SELECT min(wake_at) AS at FROM pool_slot \
         UNION ALL SELECT min(expires_at) FROM pool_slot \
         UNION ALL SELECT state_until FROM pool \
         UNION ALL SELECT recover_at FROM pool)",
        &[],
    )
}
