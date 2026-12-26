//! Fault-injecting simulator for stepwell.
//!
//! Will drive the state machines in `stepwell-core` with a seeded schedule of duplicated, lost,
//! delayed and reordered messages, host crashes and cancellations, and check the invariants in
//! `docs/design.md` after every step.
//!
//! **Status:** design stage. This crate contains no code yet.
