//! `SQLite` schema, queries and migrations for stepwell hosts.
//!
//! `docs/storage-sqlite.md` in the repository is the specification.
//!
//! **Status:** design stage. This crate contains no code yet.

pub mod catalog;
pub mod graph;
pub mod migrate;
pub mod pool;
