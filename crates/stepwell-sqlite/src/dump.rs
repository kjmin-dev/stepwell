//! Reading all rows, for tests that compare databases.

use stepwell_core::columns::tables::{revision, task_body};
use stepwell_core::memory::{GraphData, PoolData};
use stepwell_core::model::{AttemptRow, BodyRow, EventRow, GraphSlotRow};

use crate::graph::{EDGES, GRAPH, LINKS, TASKS};
use crate::statement::statements;
use crate::{Connection, Error, pool_rows};

statements! { ALL;
    DUMP_REVISIONS: () => (revision::revision, (revision::request_hash, revision::applied_at)) =
        "SELECT {columns} FROM revision";
    DUMP_BODIES: () => (task_body::task_no, BodyRow) = "SELECT {columns} FROM task_body b";
    DUMP_ATTEMPTS: () => AttemptRow = "SELECT {columns} FROM attempt a";
    DUMP_SLOTS: () => GraphSlotRow = "SELECT {columns} FROM graph_slot s";
    DUMP_EVENTS: () => EventRow = "SELECT {columns} FROM event";
}

/// All rows of a graph.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn dump_graph<C: Connection>(db: &C) -> Result<GraphData, Error<C::Error>> {
    let tasks = TASKS.read(db, ())?.into_iter();
    let edges = EDGES.read(db, ())?.into_iter();
    let attempts = DUMP_ATTEMPTS.read(db, ())?.into_iter();
    let slots = DUMP_SLOTS.read(db, ())?.into_iter();
    let links = LINKS.read(db, ())?.into_iter();
    let events = DUMP_EVENTS.read(db, ())?.into_iter();
    Ok(GraphData {
        graph: GRAPH.first(db, ())?,
        revisions: DUMP_REVISIONS.read(db, ())?.into_iter().collect(),
        tasks: tasks.map(|row| (row.task_no, row)).collect(),
        bodies: DUMP_BODIES.read(db, ())?.into_iter().collect(),
        edges: edges.map(|row| ((row.child, row.parent), row.on)).collect(),
        attempts: attempts
            .map(|row| ((row.task_no, row.attempt), row))
            .collect(),
        slots: slots
            .map(|row| ((row.pool_id.clone(), row.slot_no), row))
            .collect(),
        links: links.map(|row| (row.pool_id.clone(), row)).collect(),
        events: events.map(|row| (row.seq, row)).collect(),
    })
}

/// All rows of a pool.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn dump_pool<C: Connection>(db: &C) -> Result<PoolData, Error<C::Error>> {
    pool_rows::load(db, None)
}
