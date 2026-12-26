//! Reading all rows, for tests that compare databases.

use stepwell_core::memory::{GraphData, PoolData};
use stepwell_core::model::BodyRow;

use crate::rows::{
    ATTEMPT, EVENT, GRAPH, LINK, SLOT, TASK, attempt, bytes, checkpoint, edge, event, graph, hash,
    int, link, number, read, slot, task,
};
use crate::{Connection, Error, pool_rows};

/// All rows of a graph.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn dump_graph<C: Connection>(db: &C) -> Result<GraphData, Error<C::Error>> {
    let sql = "SELECT revision, request_hash, applied_at FROM revision";
    let revisions = read(db, sql, &[], |row| {
        let value = (
            hash(row, 1, "revision.request_hash")?,
            int(row, 2, "revision.applied_at")?,
        );
        Ok((number(row, 0, "revision.revision")?, value))
    })?;
    let bodies = read(
        db,
        "SELECT task_no, payload, result, error, checkpoint, checkpoint_generation, checkpoint_no \
         FROM task_body",
        &[],
        |row| {
            let value = BodyRow {
                payload: bytes(row, 1, "task_body.payload")?,
                result: row.blob(2),
                error: row.text(3).map(Into::into),
                checkpoint: checkpoint(row, 4)?,
            };
            Ok((number(row, 0, "task_body.task_no")?, value))
        },
    )?;
    let tasks = read(db, &format!("SELECT {TASK} FROM task t"), &[], task)?;
    let edges = read(
        db,
        "SELECT child, parent, satisfied_by FROM edge",
        &[],
        edge,
    )?;
    let attempts = read(
        db,
        &format!("SELECT {ATTEMPT} FROM attempt a"),
        &[],
        attempt,
    )?;
    let slots = read(db, &format!("SELECT {SLOT} FROM graph_slot s"), &[], slot)?;
    let links = read(db, &format!("SELECT {LINK} FROM pool_link"), &[], link)?;
    let events = read(db, &format!("SELECT {EVENT} FROM event"), &[], event)?;
    Ok(GraphData {
        graph: read(db, &format!("SELECT {GRAPH} FROM graph"), &[], graph)?.pop(),
        revisions: revisions.into_iter().collect(),
        tasks: tasks.into_iter().map(|row| (row.task_no, row)).collect(),
        bodies: bodies.into_iter().collect(),
        edges: edges
            .into_iter()
            .map(|row| ((row.child, row.parent), row.on))
            .collect(),
        attempts: attempts
            .into_iter()
            .map(|row| ((row.task_no, row.attempt), row))
            .collect(),
        slots: slots
            .into_iter()
            .map(|row| ((row.pool_id.clone(), row.slot_no), row))
            .collect(),
        links: links
            .into_iter()
            .map(|row| (row.pool_id.clone(), row))
            .collect(),
        events: events.into_iter().map(|row| (row.seq, row)).collect(),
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
