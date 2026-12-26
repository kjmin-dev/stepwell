//! Creating databases and migrating them to the current version.

use stepwell_core::columns::Computed;

use crate::statement::{Sql, statements};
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
pub const SCHEMA: i64 = 2;
/// Oldest release that can use a database of this version, named by its schema version.
const COMPATIBLE_FROM: i64 = 1;

/// One version of the schema: its number, the oldest compatible version, and its statements.
pub type Version = (i64, i64, &'static str);

const META: &str = "CREATE TABLE IF NOT EXISTS meta (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version  INTEGER NOT NULL,
  compatible_from INTEGER NOT NULL
) STRICT";

type Versions = (Computed<i64>, Computed<i64>);

statements! { ALL;
    /// Whether the table `meta` exists.
    HAS_META: () => Computed<bool> =
        "SELECT count(*) FROM sqlite_master WHERE name = 'meta'";

    /// The version of the database, and the oldest one that an engine has to know.
    FOUND: () => Versions = "SELECT schema_version, compatible_from FROM meta";

    PUT_FOUND: Versions => () =
        "INSERT INTO meta (id, schema_version, compatible_from) VALUES (1, ?1, ?2) \
         ON CONFLICT (id) DO UPDATE SET schema_version = ?1, compatible_from = ?2";
}

/// All versions of the schema in their order. A kind of database that does not change in a version
/// leaves it out.
pub const fn versions(kind: Kind) -> &'static [Version] {
    match kind {
        Kind::Graph => &[
            (1, COMPATIBLE_FROM, include_str!("schema/graph_v1.sql")),
            (2, COMPATIBLE_FROM, include_str!("schema/graph_v2.sql")),
        ],
        Kind::Pool => &[
            (1, COMPATIBLE_FROM, include_str!("schema/pool_v1.sql")),
            (2, COMPATIBLE_FROM, include_str!("schema/pool_v2.sql")),
        ],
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
    db.execute(Sql(META), &[])?;
    let (current, compatible_from) = FOUND.first(db, ())?.unwrap_or((0, 0));
    if compatible_from > target {
        return Err(Error::Outdated { compatible_from });
    }
    for (version, compatible_from, sql) in versions {
        if *version <= current || *version > target {
            continue;
        }
        for statement in split(sql) {
            db.execute(Sql(statement), &[])?;
        }
        PUT_FOUND.run(db, (version, compatible_from))?;
    }
    Ok(())
}

/// Whether the database was created already.
///
/// # Errors
///
/// Fails if the statement fails.
pub fn exists<C: Connection>(db: &C) -> Result<bool, Error<C::Error>> {
    Ok(HAS_META.first(db, ())?.unwrap_or(false))
}

/// Splits a script. The schema contains no semicolon inside of a statement.
fn split(sql: &'static str) -> impl Iterator<Item = &'static str> {
    sql.split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
}
