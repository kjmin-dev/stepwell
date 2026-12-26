//! Creating databases and migrating them to the current version.

use crate::rows::{int, read};
use crate::{Connection, Error};

/// What a database contains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The rows of one graph.
    Graph,
    /// The rows of one pool.
    Pool,
    /// The list of all graphs and pools.
    Catalog,
}

/// Version of the schema that this release uses.
pub const SCHEMA: i64 = 1;
/// Oldest release that can use a database of this version, named by its schema version.
const COMPATIBLE_FROM: i64 = 1;

/// One version of the schema: its number, the oldest compatible version, and its statements.
pub type Version = (i64, i64, &'static str);

const META: &str = "CREATE TABLE IF NOT EXISTS meta (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version  INTEGER NOT NULL,
  compatible_from INTEGER NOT NULL
) STRICT";

/// All versions of the schema in their order.
pub const fn versions(kind: Kind) -> &'static [Version] {
    match kind {
        Kind::Graph => &[(1, COMPATIBLE_FROM, include_str!("schema/graph_v1.sql"))],
        Kind::Pool => &[(1, COMPATIBLE_FROM, include_str!("schema/pool_v1.sql"))],
        Kind::Catalog => &[(1, COMPATIBLE_FROM, include_str!("schema/catalog_v1.sql"))],
    }
}

/// Creates the schema or migrates it. The caller has opened a transaction, and rolls back if this
/// fails.
///
/// # Errors
///
/// Fails if a statement fails, or with [`Error::Outdated`] if the database belongs to a newer
/// engine that is not compatible with this one.
pub fn open<C: Connection>(db: &C, kind: Kind) -> Result<(), Error<C::Error>> {
    open_with(db, versions(kind), SCHEMA)
}

/// Like [`open`] for any list of versions, for tests of migrations.
///
/// # Errors
///
/// The same as for [`open`].
pub fn open_with<C: Connection>(
    db: &C,
    versions: &[Version],
    target: i64,
) -> Result<(), Error<C::Error>> {
    db.execute(META, &[])?;
    let stored = read(
        db,
        "SELECT schema_version, compatible_from FROM meta",
        &[],
        |row| {
            Ok((
                int(row, 0, "meta.schema_version")?,
                int(row, 1, "meta.compatible_from")?,
            ))
        },
    )?;
    let (current, compatible_from) = stored.first().copied().unwrap_or((0, 0));
    if compatible_from > target {
        return Err(Error::Outdated { compatible_from });
    }
    for (version, compatible_from, sql) in versions {
        if *version <= current || *version > target {
            continue;
        }
        for statement in statements(sql) {
            db.execute(statement, &[])?;
        }
        db.execute(
            "INSERT INTO meta (id, schema_version, compatible_from) VALUES (1, ?1, ?2) \
             ON CONFLICT (id) DO UPDATE SET schema_version = ?1, compatible_from = ?2",
            &[(*version).into(), (*compatible_from).into()],
        )?;
    }
    Ok(())
}

/// Splits a script. The schema contains no semicolon inside of a statement.
fn statements(sql: &str) -> impl Iterator<Item = &str> {
    sql.split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
}
