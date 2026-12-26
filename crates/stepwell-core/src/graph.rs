//! Dependencies between tasks, amendments and cancellation.
//!
//! Owns the transitions that involve more than one task: unblocking dependents, starting new
//! generations after an amendment, and deciding when a graph is settled.
