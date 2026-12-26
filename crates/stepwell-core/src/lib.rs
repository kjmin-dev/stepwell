//! Pure state machines for durable task graphs and shared concurrency pools.
//!
//! The core names the rows it needs, receives them, and returns the changes to store and the
//! commands to carry out. It performs no I/O, reads no clock and generates no random numbers.
//!
//! **Status:** design stage. The modules below define ownership only and contain no code yet.
//! `docs/core.md` in the repository is the specification.

pub mod event;
pub mod graph;
pub mod hash;
pub mod pool;
pub mod retry;
pub mod task;
pub mod token;
pub mod transaction;
