//! The list of all graphs and pools, which repairs lost timers.

use stepwell_core::{Millis, Name, UnitId, UnitKind};

use crate::graph::trusted;
use crate::rows::{int, read};
use crate::{Connection, Error, Row};

/// A unit whose timer runs without problems is checked this long after its next `wake_at`.
pub const GRACE: Millis = 5 * 60_000;
/// A unit without a next `wake_at` is checked after this time.
pub const IDLE: Millis = 86_400_000;

/// A graph in the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// ID of the graph.
    pub graph: Name,
    /// Incarnation of the graph, or 0 if its submission has not been stored yet or if it is being
    /// deleted.
    pub incarnation: Millis,
    /// Account for fair sharing.
    pub owner: Name,
}

/// When a unit has to be checked next.
pub fn next_check(now: Millis, wake_at: Option<Millis>) -> Millis {
    wake_at.map_or(now + IDLE, |at| at.max(now) + GRACE)
}

/// Announces a graph before its submission is stored. If the host stops right after the submission,
/// the sweep still finds the graph.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn announce_graph<C: Connection>(
    db: &C,
    unit: &UnitId,
    owner: &str,
    announced_at: Millis,
) -> Result<(), Error<C::Error>> {
    db.execute(
        "INSERT INTO graph_entry (namespace, graph_id, incarnation, owner, announced_at, check_at) \
         VALUES (?1, ?2, 0, ?3, ?4, ?5) ON CONFLICT (namespace, graph_id) DO UPDATE SET \
         announced_at = ?4, check_at = min(check_at, ?5)",
        &[
            unit.namespace.as_str().into(),
            unit.name.as_str().into(),
            owner.into(),
            announced_at.into(),
            (announced_at + GRACE).into(),
        ],
    )?;
    Ok(())
}

/// Enters a graph whose submission was stored. Another submission that was announced in the
/// meantime stays announced.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn put_graph<C: Connection>(
    db: &C,
    namespace: &str,
    entry: &Entry,
    announced_at: Millis,
) -> Result<(), Error<C::Error>> {
    db.execute(
        "INSERT INTO graph_entry (namespace, graph_id, incarnation, owner, announced_at, check_at) \
         VALUES (?1, ?2, ?3, ?4, 0, ?6) ON CONFLICT (namespace, graph_id) DO UPDATE SET \
         owner = CASE WHEN ?3 > incarnation THEN ?4 ELSE owner END, \
         incarnation = max(incarnation, ?3), \
         announced_at = CASE WHEN announced_at = ?5 THEN 0 ELSE announced_at END, \
         check_at = min(check_at, ?6)",
        &[
            namespace.into(),
            entry.graph.as_str().into(),
            entry.incarnation.into(),
            entry.owner.as_str().into(),
            announced_at.into(),
            (announced_at + GRACE).into(),
        ],
    )?;
    Ok(())
}

/// Enters a pool, or makes sure that it is checked soon.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn put_pool<C: Connection>(
    db: &C,
    namespace: &str,
    pool: &str,
    now: Millis,
) -> Result<(), Error<C::Error>> {
    db.execute(
        "INSERT INTO pool_entry (namespace, pool_id, check_at) VALUES (?1, ?2, ?3) \
         ON CONFLICT (namespace, pool_id) DO UPDATE SET check_at = min(check_at, ?3)",
        &[namespace.into(), pool.into(), (now + GRACE).into()],
    )?;
    Ok(())
}

/// Removes a graph up to an incarnation. If it is being submitted again, only the announcement
/// stays.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn remove_graph<C: Connection>(
    db: &C,
    namespace: &str,
    graph: &str,
    up_to: Millis,
    now: Millis,
) -> Result<(), Error<C::Error>> {
    db.execute(
        "DELETE FROM graph_entry WHERE namespace = ?1 AND graph_id = ?2 AND incarnation <= ?3 \
         AND (announced_at = 0 OR announced_at <= ?4)",
        &[
            namespace.into(),
            graph.into(),
            up_to.into(),
            (now - GRACE).into(),
        ],
    )?;
    hide_graph(db, namespace, graph, up_to)
}

/// Leaves a graph up to an incarnation out of the list, because its deletion has begun. The sweep
/// still checks it until its rows are deleted.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn hide_graph<C: Connection>(
    db: &C,
    namespace: &str,
    graph: &str,
    up_to: Millis,
) -> Result<(), Error<C::Error>> {
    db.execute(
        "UPDATE graph_entry SET incarnation = 0 \
         WHERE namespace = ?1 AND graph_id = ?2 AND incarnation <= ?3",
        &[namespace.into(), graph.into(), up_to.into()],
    )?;
    Ok(())
}

fn unit(kind: UnitKind) -> impl Fn(&dyn Row) -> Result<(UnitId, Millis), &'static str> {
    move |row| {
        let (namespace, name) = (trusted(row, 0)?, trusted(row, 1)?);
        Ok((
            UnitId {
                kind,
                namespace,
                name,
            },
            int(row, 2, "check_at")?,
        ))
    }
}

/// Units that have to be checked now, the longest overdue first.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn due<C: Connection>(
    db: &C,
    now: Millis,
    limit: u32,
) -> Result<Vec<(UnitId, Millis)>, Error<C::Error>> {
    let mut units = read(
        db,
        "SELECT namespace, graph_id, check_at FROM graph_entry WHERE check_at <= ?1 \
         ORDER BY check_at LIMIT ?2",
        &[now.into(), limit.into()],
        unit(UnitKind::Graph),
    )?;
    units.extend(read(
        db,
        "SELECT namespace, pool_id, check_at FROM pool_entry WHERE check_at <= ?1 \
         ORDER BY check_at LIMIT ?2",
        &[now.into(), limit.into()],
        unit(UnitKind::Pool),
    )?);
    units.sort_by_key(|(_, check_at)| *check_at);
    units.truncate(limit as usize);
    Ok(units)
}

/// Stores when a unit that exists has to be checked next. The host may have stopped after it stored
/// a submission and before it entered the graph, so this also stores the incarnation of a graph.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn set_check<C: Connection>(
    db: &C,
    unit: &UnitId,
    incarnation: Option<Millis>,
    check_at: Millis,
) -> Result<(), Error<C::Error>> {
    let (namespace, name) = (unit.namespace.as_str().into(), unit.name.as_str().into());
    match unit.kind {
        UnitKind::Graph => db.execute(
            "UPDATE graph_entry SET check_at = ?3, incarnation = max(incarnation, ?4) \
             WHERE namespace = ?1 AND graph_id = ?2",
            &[
                namespace,
                name,
                check_at.into(),
                incarnation.unwrap_or(0).into(),
            ],
        )?,
        UnitKind::Pool => db.execute(
            "UPDATE pool_entry SET check_at = ?3 WHERE namespace = ?1 AND pool_id = ?2",
            &[namespace, name, check_at.into()],
        )?,
    }
    Ok(())
}

/// Every unit, in the order of their next check. Those that have something to do come early,
/// because a unit without a timer is checked much later.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn all<C: Connection>(db: &C) -> Result<Vec<UnitId>, Error<C::Error>> {
    let pools = "SELECT namespace, pool_id, check_at FROM pool_entry";
    let graphs = "SELECT namespace, graph_id, check_at FROM graph_entry";
    let mut units = read(db, pools, &[], unit(UnitKind::Pool))?;
    units.extend(read(db, graphs, &[], unit(UnitKind::Graph))?);
    units.sort_by_key(|(_, check_at)| *check_at);
    Ok(units.into_iter().map(|(unit, _)| unit).collect())
}

/// Every graph, from the oldest to the newest. Submissions that were only announced come first.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn by_age<C: Connection>(db: &C) -> Result<Vec<UnitId>, Error<C::Error>> {
    let sql = "SELECT namespace, graph_id, check_at FROM graph_entry \
               ORDER BY incarnation, namespace, graph_id";
    let units = read(db, sql, &[], unit(UnitKind::Graph))?;
    Ok(units.into_iter().map(|(unit, _)| unit).collect())
}

/// Graphs of a namespace after the given ID, in the order of their IDs. Submissions that are only
/// announced are not among them, because they may be refused, nor are graphs whose deletion has
/// begun.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn graphs<C: Connection>(
    db: &C,
    namespace: &str,
    after: &str,
    limit: u32,
) -> Result<Vec<Entry>, Error<C::Error>> {
    let sql = "SELECT graph_id, incarnation, owner FROM graph_entry \
               WHERE namespace = ?1 AND graph_id > ?2 AND incarnation > 0 \
               ORDER BY graph_id LIMIT ?3";
    read(
        db,
        sql,
        &[namespace.into(), after.into(), limit.into()],
        |row| {
            let incarnation = int(row, 1, "graph_entry.incarnation")?;
            Ok(Entry {
                graph: trusted(row, 0)?,
                incarnation,
                owner: trusted(row, 2)?,
            })
        },
    )
}

/// Names of the pools of a namespace after the given name, in order.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn pools<C: Connection>(
    db: &C,
    namespace: &str,
    after: &str,
    limit: u32,
) -> Result<Vec<Name>, Error<C::Error>> {
    let sql = "SELECT pool_id FROM pool_entry WHERE namespace = ?1 AND pool_id > ?2 \
               ORDER BY pool_id LIMIT ?3";
    read(
        db,
        sql,
        &[namespace.into(), after.into(), limit.into()],
        |row| trusted(row, 0),
    )
}

/// Makes sure that a unit is checked soon.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn check_soon<C: Connection>(
    db: &C,
    unit: &UnitId,
    now: Millis,
) -> Result<(), Error<C::Error>> {
    let sql = match unit.kind {
        UnitKind::Graph => {
            "UPDATE graph_entry SET check_at = min(check_at, ?3) \
             WHERE namespace = ?1 AND graph_id = ?2"
        }
        UnitKind::Pool => {
            "UPDATE pool_entry SET check_at = min(check_at, ?3) \
             WHERE namespace = ?1 AND pool_id = ?2"
        }
    };
    db.execute(
        sql,
        &[
            unit.namespace.as_str().into(),
            unit.name.as_str().into(),
            (now + GRACE).into(),
        ],
    )?;
    Ok(())
}
