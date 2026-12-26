//! Pure state machines for durable task graphs and shared concurrency pools.
//!
//! A host passes events to [`graph::Graph`] or [`pool::Pool`]. The state machine names the rows
//! it needs, receives them, and returns the changes to store and the commands to carry out after
//! the commit. It performs no I/O, reads no clock and generates no random numbers.
//!
//! `docs/core.md` in the repository is the specification.

pub mod columns;
pub mod constants;
pub mod event;
pub mod graph;
pub mod hash;
pub mod memory;
pub mod message;
pub mod model;
pub mod name;
pub mod pool;
pub mod token;
pub mod transaction;
pub mod view;

mod json;
mod retry;

pub use model::{Bytes, Millis};
pub use name::{InvalidName, Name};
pub use transaction::{Context, Step, Unit, UnitId, UnitKind};
