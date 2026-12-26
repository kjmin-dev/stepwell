//! SQLite schema, queries and migrations for stepwell hosts.
//!
//! Each graph and each pool has a database of its own. The queries work on every
//! [`Connection`], so the standalone server and Durable Objects share them. Hosts open a
//! transaction, call [`transact`], and commit.
//!
//! `docs/storage-sqlite.md` in the repository is the specification.

pub mod catalog;
mod connection;
mod dump;
mod graph;
#[path = "pool.rs"]
mod pool_rows;
pub mod schema;
pub mod statement;
mod until;
mod view;

pub use connection::{Connection, Error, Mismatch, Row, Value};
pub use dump::{dump_graph, dump_pool};
pub use graph::{deleting, granted, incarnation, interrupted_push};
pub use view::view;

use stepwell_core::graph::Graph;
use stepwell_core::memory::Committed;
use stepwell_core::pool::{self, Pool};
use stepwell_core::{Context, Millis, Step, Unit, UnitId, UnitKind};

/// A state machine whose rows can be stored in SQLite.
pub trait Stored: Unit {
    /// Whether one of the events can create a graph or pool that does not exist.
    fn creates(events: &[Self::Event]) -> bool;

    /// Reads rows.
    ///
    /// # Errors
    ///
    /// Fails if a statement fails or a stored value is invalid.
    fn load<C: Connection>(db: &C, loads: &[Self::Load]) -> Result<Self::Rows, Error<C::Error>>;

    /// Stores changes in their order.
    ///
    /// # Errors
    ///
    /// Fails if a statement fails.
    fn write<C: Connection>(db: &C, changes: &[Self::Change]) -> Result<(), Error<C::Error>>;

    /// When the timer has to run next.
    ///
    /// # Errors
    ///
    /// Fails if a statement fails.
    fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>>;
}

impl Stored for Graph {
    fn creates(events: &[Self::Event]) -> bool {
        events
            .iter()
            .any(|event| matches!(event, stepwell_core::graph::Event::Submit(_)))
    }

    fn load<C: Connection>(db: &C, loads: &[Self::Load]) -> Result<Self::Rows, Error<C::Error>> {
        graph::load(db, loads)
    }

    fn write<C: Connection>(db: &C, changes: &[Self::Change]) -> Result<(), Error<C::Error>> {
        changes
            .iter()
            .try_for_each(|change| graph::write(db, change))
    }

    fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
        graph::wake_at(db)
    }
}

impl Stored for Pool {
    fn creates(events: &[Self::Event]) -> bool {
        events
            .iter()
            .any(|event| matches!(event, pool::Event::Configure(_)))
    }

    fn load<C: Connection>(db: &C, loads: &[Self::Load]) -> Result<Self::Rows, Error<C::Error>> {
        let mut rows = Self::Rows::default();
        for pool::Load::Everything { graphs } in loads {
            rows = pool_rows::load(db, graphs.as_deref())?;
        }
        Ok(rows)
    }

    fn write<C: Connection>(db: &C, changes: &[Self::Change]) -> Result<(), Error<C::Error>> {
        changes
            .iter()
            .try_for_each(|change| pool_rows::write(db, change))
    }

    fn wake_at<C: Connection>(db: &C) -> Result<Option<Millis>, Error<C::Error>> {
        pool_rows::wake_at(db)
    }
}

/// Handles events. The caller has opened a transaction, and commits it if this succeeds.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid. The caller then rolls back.
pub fn transact<U: Stored, C: Connection>(
    db: &C,
    id: UnitId,
    events: Vec<U::Event>,
    context: Context,
) -> Result<Committed<U>, Error<C::Error>> {
    let mut unit = U::new(id, events, context);
    let mut rows = U::Rows::default();
    loop {
        match unit.step(rows) {
            Step::Load { changes, loads } => {
                U::write(db, &changes)?;
                rows = U::load(db, &loads)?;
            }
            Step::Commit {
                changes,
                loads,
                mut commands,
                replies,
                notes,
            } => {
                U::write(db, &changes)?;
                commands.extend(unit.last_commands(U::load(db, &loads)?));
                return Ok(Committed {
                    commands,
                    replies,
                    notes,
                    wake_at: U::wake_at(db)?,
                });
            }
        }
    }
}

/// Reads all rows of a pool.
///
/// # Errors
///
/// Fails if a statement fails or a stored value is invalid.
pub fn read_pool<C: Connection>(db: &C) -> Result<pool::Rows, Error<C::Error>> {
    pool_rows::load(db, Some(&[]))
}

/// Handles events that do not create anything for a graph or pool that does not exist, without a
/// database.
pub fn transact_absent<U: Stored>(
    id: UnitId,
    events: Vec<U::Event>,
    context: Context,
) -> Committed<U> {
    let mut unit = U::new(id, events, context);
    loop {
        if let Step::Commit {
            mut commands,
            replies,
            notes,
            ..
        } = unit.step(U::Rows::default())
        {
            commands.extend(unit.last_commands(U::Rows::default()));
            return Committed {
                commands,
                replies,
                notes,
                wake_at: None,
            };
        }
    }
}

/// The names of the graph or pool in a database, if it has rows.
///
/// # Errors
///
/// Fails if the statement fails or a stored value is invalid.
pub fn identity<C: Connection>(db: &C, kind: UnitKind) -> Result<Option<UnitId>, Error<C::Error>> {
    let found = match kind {
        UnitKind::Graph => graph::IDENTITY.first(db, ()),
        UnitKind::Pool => pool_rows::IDENTITY.first(db, ()),
    }?;
    Ok(found.map(|(namespace, name)| UnitId {
        kind,
        namespace,
        name,
    }))
}
