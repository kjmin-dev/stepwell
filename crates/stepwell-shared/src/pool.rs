//! Reading and writing the rows of a pool.

use stepwell_core::Name;
use stepwell_core::columns::{POOL, Row as _, Value, class, int, name, number, pool};
use stepwell_core::model::{DemandRow, PoolGraphRow, PoolRow, PoolSlotRow};
use stepwell_core::pool::{Change, Command, Load, Pool, Rows};

use crate::batch::{Param, Query, Writes};
use crate::database::Machine;
use crate::tables::{CLASSES, DEMANDS, POOL_GRAPHS, POOL_SLOTS, POOLS, TURNS, Table};

fn add_graph(row: &crate::Row, rows: &mut Rows) -> stepwell_core::columns::Read<()> {
    let value = PoolGraphRow {
        incarnation: int(row, 1, "pool_graph.incarnation")?,
        seq: int(row, 2, "pool_graph.seq")?,
    };
    rows.graphs
        .insert(name(row, 0, "pool_graph.graph_id")?, value);
    Ok(())
}

/// The queries for all rows. With `graphs`, rows of `pool_graph` are left out unless the graph is
/// in the list or has demand or slots.
pub(crate) fn queries(no: i64, graphs: Option<&[Name]>) -> Vec<Query<'_, Rows>> {
    let all = vec![
        Query::new(
            format!("SELECT {POOL} FROM pool WHERE pool_no = $1"),
            vec![no.into()],
            |row, rows: &mut Rows| {
                rows.pool = Some(pool(row)?);
                Ok(())
            },
        ),
        Query::new(
            "SELECT class, reserved FROM pool_class WHERE pool_no = $1",
            vec![no.into()],
            |row, rows| {
                rows.classes
                    .insert(class(row, 0)?, number(row, 1, "pool_class.reserved")?);
                Ok(())
            },
        ),
        Query::new(
            "SELECT graph_id, class, owner, waiting, since FROM demand WHERE pool_no = $1",
            vec![no.into()],
            |row, rows| {
                let value = DemandRow {
                    owner: name(row, 2, "demand.owner")?,
                    waiting: number(row, 3, "demand.waiting")?,
                    since: int(row, 4, "demand.since")?,
                };
                rows.demand
                    .insert((name(row, 0, "demand.graph_id")?, class(row, 1)?), value);
                Ok(())
            },
        ),
        Query::new(
            "SELECT owner, turn FROM owner_turn WHERE pool_no = $1",
            vec![no.into()],
            |row, rows| {
                let turn = int(row, 1, "owner_turn.turn")?;
                rows.turns.insert(name(row, 0, "owner_turn.owner")?, turn);
                Ok(())
            },
        ),
        Query::new(
            "SELECT slot_no, graph_id, class, owner, offered, granted_at, expires_at, wake_at \
             FROM pool_slot WHERE pool_no = $1",
            vec![no.into()],
            |row, rows| {
                let value = PoolSlotRow {
                    graph_id: name(row, 1, "pool_slot.graph_id")?,
                    class: class(row, 2)?,
                    owner: name(row, 3, "pool_slot.owner")?,
                    offered: int(row, 4, "pool_slot.offered")? != 0,
                    granted_at: int(row, 5, "pool_slot.granted_at")?,
                    expires_at: int(row, 6, "pool_slot.expires_at")?,
                    wake_at: row.int(7),
                };
                rows.slots.insert(int(row, 0, "pool_slot.slot_no")?, value);
                Ok(())
            },
        ),
        match graphs {
            None => Query::new(
                "SELECT graph_id, incarnation, seq FROM pool_graph WHERE pool_no = $1",
                vec![no.into()],
                add_graph,
            ),
            Some(graphs) => Query::new(
                "SELECT graph_id, incarnation, seq FROM pool_graph WHERE pool_no = $1 \
                 AND (graph_id = ANY($2) \
                 OR graph_id IN (SELECT graph_id FROM demand WHERE pool_no = $1) \
                 OR graph_id IN (SELECT graph_id FROM pool_slot WHERE pool_no = $1))",
                vec![
                    no.into(),
                    Param::Texts(graphs.iter().map(Name::as_str).collect()),
                ],
                add_graph,
            ),
        },
    ];
    all
}

fn all_columns(row: &PoolRow) -> Vec<Value<'_>> {
    let names = [row.namespace.as_str(), row.pool_id.as_str()];
    names
        .into_iter()
        .map(Value::from)
        .chain(changing_columns(row))
        .collect()
}

fn changing_columns(row: &PoolRow) -> Vec<Value<'_>> {
    vec![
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
    ]
}

impl Machine for Pool {
    const PARENT: &'static Table = &POOLS;

    const WAKE: &'static str = "UPDATE pool SET wake_at = (SELECT min(at) FROM ( \
        SELECT min(wake_at) AS at FROM pool_slot WHERE pool_no = $1 \
        UNION ALL SELECT min(expires_at) FROM pool_slot WHERE pool_no = $1) w) \
        WHERE pool_no = $1";

    const WAKE_SELF: &'static str = "UPDATE pool SET wake_at = nullif(least( \
        coalesce(wake_at, 9223372036854775807), coalesce(state_until, 9223372036854775807), \
        coalesce(recover_at, 9223372036854775807)), 9223372036854775807) WHERE pool_no = $1";

    fn queries(no: i64, loads: &[Load]) -> Vec<Query<'_, Rows>> {
        loads
            .iter()
            .flat_map(|Load::Everything { graphs }| queries(no, Some(graphs)))
            .collect()
    }

    fn inserted(change: &Change) -> Option<Vec<Value<'_>>> {
        let Change::InsertPool(row) = change else {
            return None;
        };
        Some(all_columns(row))
    }

    fn is_erase(_: &Change) -> bool {
        false
    }

    fn write<'a>(change: &'a Change, writes: &mut Writes<'a>) {
        match change {
            // The caller handles it because it creates the number of the pool.
            Change::InsertPool(_) => {}
            Change::UpdatePool(row) => {
                writes.update(&POOLS, &POOLS.all[2..], changing_columns(row));
            }
            Change::PutClass(class, reserved) => {
                writes.upsert(&CLASSES, vec![(*class).into(), (*reserved).into()]);
            }
            Change::DeleteClass(class) => writes.delete(&CLASSES, vec![(*class).into()]),
            Change::PutDemand(graph, class, row) => writes.upsert(
                &DEMANDS,
                vec![
                    graph.as_str().into(),
                    (*class).into(),
                    row.owner.as_str().into(),
                    row.waiting.into(),
                    row.since.into(),
                ],
            ),
            Change::DeleteDemand(graph, class) => {
                writes.delete(&DEMANDS, vec![graph.as_str().into(), (*class).into()]);
            }
            Change::PutGraph(graph, row) => writes.upsert(
                &POOL_GRAPHS,
                vec![
                    graph.as_str().into(),
                    row.incarnation.into(),
                    row.seq.into(),
                ],
            ),
            Change::DeleteGraph(graph) => {
                writes.delete(&POOL_GRAPHS, vec![graph.as_str().into()]);
            }
            Change::PutTurn(owner, turn) => {
                writes.upsert(&TURNS, vec![owner.as_str().into(), (*turn).into()]);
            }
            Change::DeleteTurn(owner) => writes.delete(&TURNS, vec![owner.as_str().into()]),
            Change::PutSlot(no, row) => writes.upsert(
                &POOL_SLOTS,
                vec![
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
            Change::DeleteSlot(no) => writes.delete(&POOL_SLOTS, vec![(*no).into()]),
        }
    }

    fn write_command<'a>(_: &'a Command, _: i64, _: &mut Writes<'a>) {}
}
