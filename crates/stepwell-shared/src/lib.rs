//! Storage for stepwell servers that share a PostgreSQL or MySQL database.
//!
//! Both databases have the same tables and use the same queries. A transaction needs few round
//! trips: one that locks the graph or pool and reads its rows, one for each further read, and one
//! that writes everything and commits.
//!
//! `docs/storage-shared.md` in the repository is the specification.

mod batch;
mod database;
mod dispatch;
mod driver;
mod error;
mod graph;
mod migrate;
mod mysql;
mod pool;
mod postgres;
pub mod statement;
pub mod tables;
mod view;

pub use database::{Database, GraphEntry, Shared};
pub use driver::{Options, Row};
pub use error::Error;
pub use migrate::migrate;
