//! Fault-injecting simulator for stepwell.
//!
//! It drives the state machines in `stepwell-core` with a seeded schedule of lost, repeated,
//! delayed and reordered messages, crashes, amendments, cancellations and deletions, and checks
//! the invariants in `docs/design.md` after every step. `docs/testing.md` is the specification.
//!
//! A run is determined completely by its [`Config`], which is derived from a seed.

mod app;
mod check;
mod config;
mod executor;
mod pages;
mod rng;
mod store;
mod world;

pub use config::{Config, Faults};
pub use pages::compare_pages;
pub use store::{Database, Shadow, Store};
pub use world::{Failure, Stats, run, run_on};

/// Everything that must happen at least once in a sufficiently long series of runs. A check that
/// is never reached proves nothing.
pub const COVERAGE: &[&str] = &[
    "amended",
    "batch",
    "canceled",
    "claimed: already_started",
    "compared",
    "continued",
    "delay changed",
    "delayed",
    "deleted",
    "early timer",
    "ended: interrupted",
    "ended: lost",
    "ended: operator",
    "ended: permanent",
    "ended: succeeded",
    "ended: throttled",
    "ended: timeout",
    "ended: transient",
    "ended: unavailable",
    "ended: unused",
    "expired slot",
    "fault: crash",
    "fault: delayed",
    "fault: executor died",
    "fault: lost",
    "fault: repeated",
    "fault: rollback",
    "fault: stuck",
    "fault: timer lost",
    "finished: canceled",
    "finished: failed",
    "finished: skipped",
    "finished: succeeded",
    "gone",
    "late success",
    "lease: long",
    "lease: short",
    "more trials",
    "older graph first",
    "opened by trials",
    "over: heartbeat",
    "over: start",
    "owner at its limit",
    "passed over a silent graph",
    "postponed: bytes",
    "postponed: rows",
    "held back by the rate",
    "pool: open",
    "pool: probing",
    "pool: stopped",
    "pool: tripped",
    "push failed",
    "refused: attempt_over",
    "refused: graph_canceled",
    "refused: superseded",
    "refused: task_finished",
    "replayed",
    "restored",
    "reused",
    "reused from another graph",
    "saved",
    "settled",
    "submitted",
    "throttled",
    "waits outside",
    "woken",
];

/// Smaller configurations that still fail, starting with the given one.
pub fn shrink(config: &Config) -> Config {
    let mut best = config.clone();
    loop {
        let next = best
            .smaller()
            .into_iter()
            .find(|candidate| run(candidate).is_err());
        match next {
            Some(smaller) => best = smaller,
            None => return best,
        }
    }
}
