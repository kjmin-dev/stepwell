//! The list of all graphs and pools, which repairs lost timers.

use stepwell_core::columns::tables::{graph_entry, pool_entry};
use stepwell_core::columns::{Computed, Text};
use stepwell_core::{Millis, Name, UnitId, UnitKind};

use crate::statement::statements;
use crate::{Connection, Error};

type Time = Computed<Millis>;
type GraphCheck = (
    graph_entry::namespace,
    graph_entry::graph_id,
    graph_entry::check_at,
);
type PoolCheck = (
    pool_entry::namespace,
    pool_entry::pool_id,
    pool_entry::check_at,
);
type Listed = (
    graph_entry::graph_id,
    graph_entry::incarnation,
    graph_entry::owner,
);

statements! { ALL;
    /// The parameters are the names, the owner, the time of the announcement, and the next check.
    ANNOUNCE_GRAPH: (Text, Text, Text, Time, Time) => () =
        "INSERT INTO graph_entry (namespace, graph_id, incarnation, owner, announced_at, check_at) \
         VALUES (?1, ?2, 0, ?3, ?4, ?5) ON CONFLICT (namespace, graph_id) DO UPDATE SET \
         announced_at = ?4, check_at = min(check_at, ?5)";
    /// The parameters are the names, the incarnation, the owner, the time of the announcement, and
    /// the next check.
    PUT_GRAPH: (Text, Text, Time, Text, Time, Time) => () =
        "INSERT INTO graph_entry (namespace, graph_id, incarnation, owner, announced_at, check_at) \
         VALUES (?1, ?2, ?3, ?4, 0, ?6) ON CONFLICT (namespace, graph_id) DO UPDATE SET \
         owner = CASE WHEN ?3 > incarnation THEN ?4 ELSE owner END, \
         incarnation = max(incarnation, ?3), \
         announced_at = CASE WHEN announced_at = ?5 THEN 0 ELSE announced_at END, \
         check_at = min(check_at, ?6)";
    /// The last parameter is the time up to which an announcement is too old.
    REMOVE_GRAPH: (Text, Text, Time, Time) => () =
        "DELETE FROM graph_entry WHERE namespace = ?1 AND graph_id = ?2 AND incarnation <= ?3 \
         AND (announced_at = 0 OR announced_at <= ?4)";
    HIDE_GRAPH: (Text, Text, Time) => () =
        "UPDATE graph_entry SET incarnation = 0 \
         WHERE namespace = ?1 AND graph_id = ?2 AND incarnation <= ?3";
    SET_GRAPH_CHECK: (Text, Text, Time, Time) => () =
        "UPDATE graph_entry SET check_at = ?3, incarnation = max(incarnation, ?4) \
         WHERE namespace = ?1 AND graph_id = ?2";
    CHECK_GRAPH_SOON: (Text, Text, Time) => () =
        "UPDATE graph_entry SET check_at = min(check_at, ?3) \
         WHERE namespace = ?1 AND graph_id = ?2";
    DUE_GRAPHS: (Time, Computed<u32>) => GraphCheck =
        "SELECT {columns} FROM graph_entry WHERE check_at <= ?1 ORDER BY check_at LIMIT +?2";
    GRAPHS: () => GraphCheck = "SELECT {columns} FROM graph_entry";
    GRAPHS_BY_AGE: () => GraphCheck =
        "SELECT {columns} FROM graph_entry ORDER BY incarnation, namespace, graph_id";
    LIST_GRAPHS: (Text, Text, Computed<u32>) => Listed =
        "SELECT {columns} FROM graph_entry \
         WHERE namespace = ?1 AND graph_id > ?2 AND incarnation > 0 ORDER BY graph_id LIMIT +?3";

    PUT_POOL: (Text, Text, Time) => () =
        "INSERT INTO pool_entry (namespace, pool_id, check_at) VALUES (?1, ?2, ?3) \
         ON CONFLICT (namespace, pool_id) DO UPDATE SET check_at = min(check_at, ?3)";
    SET_POOL_CHECK: (Text, Text, Time) => () =
        "UPDATE pool_entry SET check_at = ?3 WHERE namespace = ?1 AND pool_id = ?2";
    CHECK_POOL_SOON: (Text, Text, Time) => () =
        "UPDATE pool_entry SET check_at = min(check_at, ?3) \
         WHERE namespace = ?1 AND pool_id = ?2";
    DUE_POOLS: (Time, Computed<u32>) => PoolCheck =
        "SELECT {columns} FROM pool_entry WHERE check_at <= ?1 ORDER BY check_at LIMIT +?2";
    POOLS: () => PoolCheck = "SELECT {columns} FROM pool_entry";
    LIST_POOLS: (Text, Text, Computed<u32>) => pool_entry::pool_id =
        "SELECT {columns} FROM pool_entry WHERE namespace = ?1 AND pool_id > ?2 \
         ORDER BY pool_id LIMIT +?3";
}

/// A unit whose timer runs without problems is checked this long after its next `wake_at`.
pub const GRACE: Millis = 5 * 60_000;
/// Every unit is checked after this time, even if its next `wake_at` is much later. Its timer can
/// have moved forward since then.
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
    let latest = now + IDLE;
    wake_at.map_or(latest, |at| latest.min(at.max(now) + GRACE))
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
    let (namespace, name) = (unit.namespace.as_str(), unit.name.as_str());
    let check_at = announced_at + GRACE;
    ANNOUNCE_GRAPH.run(db, (namespace, name, owner, &announced_at, &check_at))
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
    let (graph, owner) = (entry.graph.as_str(), entry.owner.as_str());
    let check_at = announced_at + GRACE;
    let params = (
        namespace,
        graph,
        &entry.incarnation,
        owner,
        &announced_at,
        &check_at,
    );
    PUT_GRAPH.run(db, params)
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
    PUT_POOL.run(db, (namespace, pool, &(now + GRACE)))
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
    REMOVE_GRAPH.run(db, (namespace, graph, &up_to, &(now - GRACE)))?;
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
    HIDE_GRAPH.run(db, (namespace, graph, &up_to))
}

fn units(
    kind: UnitKind,
    found: Vec<(Name, Name, Millis)>,
) -> impl Iterator<Item = (UnitId, Millis)> {
    found.into_iter().map(move |(namespace, name, check_at)| {
        let unit = UnitId {
            kind,
            namespace,
            name,
        };
        (unit, check_at)
    })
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
    let graphs = DUE_GRAPHS.read(db, (&now, &limit))?;
    let pools = DUE_POOLS.read(db, (&now, &limit))?;
    let mut due: Vec<_> = units(UnitKind::Graph, graphs)
        .chain(units(UnitKind::Pool, pools))
        .collect();
    due.sort_by_key(|(_, check_at)| *check_at);
    due.truncate(limit as usize);
    Ok(due)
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
    let (namespace, name) = (unit.namespace.as_str(), unit.name.as_str());
    match unit.kind {
        UnitKind::Graph => {
            let incarnation = incarnation.unwrap_or(0);
            SET_GRAPH_CHECK.run(db, (namespace, name, &check_at, &incarnation))
        }
        UnitKind::Pool => SET_POOL_CHECK.run(db, (namespace, name, &check_at)),
    }
}

/// Every unit, in the order of their next check. Those that have something to do come early,
/// because a unit without a timer is checked much later.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn all<C: Connection>(db: &C) -> Result<Vec<UnitId>, Error<C::Error>> {
    let pools = units(UnitKind::Pool, POOLS.read(db, ())?);
    let graphs = units(UnitKind::Graph, GRAPHS.read(db, ())?);
    let mut all: Vec<_> = pools.chain(graphs).collect();
    all.sort_by_key(|(_, check_at)| *check_at);
    Ok(all.into_iter().map(|(unit, _)| unit).collect())
}

/// Every graph, from the oldest to the newest. Submissions that were only announced come first.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn by_age<C: Connection>(db: &C) -> Result<Vec<UnitId>, Error<C::Error>> {
    let graphs = units(UnitKind::Graph, GRAPHS_BY_AGE.read(db, ())?);
    Ok(graphs.map(|(unit, _)| unit).collect())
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
    let found = LIST_GRAPHS
        .read(db, (namespace, after, &limit))?
        .into_iter();
    Ok(found
        .map(|(graph, incarnation, owner)| Entry {
            graph,
            incarnation,
            owner,
        })
        .collect())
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
    LIST_POOLS.read(db, (namespace, after, &limit))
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
    let check = match unit.kind {
        UnitKind::Graph => &CHECK_GRAPH_SOON,
        UnitKind::Pool => &CHECK_POOL_SOON,
    };
    let (namespace, name) = (unit.namespace.as_str(), unit.name.as_str());
    check.run(db, (namespace, name, &(now + GRACE)))
}
