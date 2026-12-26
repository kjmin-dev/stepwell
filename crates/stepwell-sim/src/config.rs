//! What happens in a run, derived from a seed.

use stepwell_core::constants::{FOLLOW_UP_BYTES, RESOLVE_BATCH};

use crate::rng::Rng;

/// Probabilities in percent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Faults {
    /// A message or a response is lost.
    pub loss: u32,
    /// A message arrives twice.
    pub repeat: u32,
    /// A message takes up to 400 seconds.
    pub delay: u32,
    /// A host stops after a commit, before it carries out the commands.
    pub crash: u32,
    /// A transaction is rolled back and starts again.
    pub rollback: u32,
    /// A timer fires only at the next sweep.
    pub timer: u32,
    /// An executor stops without a report.
    pub death: u32,
    /// An attempt fails with some class.
    pub failure: u32,
    /// An executor takes longer than allowed.
    pub slow: u32,
    /// The application refuses events.
    pub refuse: u32,
}

/// A complete description of a run.
#[allow(
    clippy::struct_excessive_bools,
    reason = "each one switches something on"
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// Seed for everything that is not set here.
    pub seed: u64,
    /// Number of graphs.
    pub graphs: usize,
    /// Highest number of tasks in a submission.
    pub tasks: usize,
    /// Number of pools.
    pub pools: usize,
    /// Number of amendments of each graph.
    pub edits: usize,
    /// Whether results depend only on the inputs and no error is final, so that every graph can
    /// be compared with a new one.
    pub exact: bool,
    /// Whether a graph is canceled.
    pub cancel: bool,
    /// Whether a graph is canceled while the report of its last open task is on its way.
    pub cancel_at_end: bool,
    /// Whether a graph is deleted and submitted again under the same ID.
    pub recreate: bool,
    /// Whether the settings of a pool change.
    pub configure: bool,
    /// Whether the external services are down for a while.
    pub outage: bool,
    /// Whether attempts run for minutes, in larger pools and graphs.
    pub long: bool,
    /// Whether the transactions of one graph fail for a while.
    pub stuck: bool,
    /// Whether all units go back to an earlier state.
    pub restore: bool,
    /// Rows after which follow-ups move to the next transaction.
    pub follow_up_rows: usize,
    /// Rows that one timer event handles.
    pub timer_rows: u32,
    /// Bytes of reused results after which follow-ups move to the next transaction.
    pub follow_up_bytes: usize,
    /// Tasks that are resolved with one load.
    pub resolve_batch: usize,
    /// How long a unit collects events before it handles them together.
    pub collect_ms: i64,
    /// Probabilities of faults.
    pub faults: Faults,
    /// How often an executor leaves the work to a job outside, in percent.
    pub waits: u32,
}

impl Config {
    /// The configuration of a seed.
    pub fn from_seed(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0xc0f1_6000);
        // Some runs have hardly any faults, others have many.
        let level = rng.below(101);
        let mut up_to =
            |limit: usize| u32::try_from(rng.below(limit + 1) * level / 100).unwrap_or(0);
        let faults = Faults {
            loss: up_to(25),
            repeat: up_to(25),
            delay: up_to(25),
            crash: up_to(15),
            rollback: up_to(10),
            timer: up_to(10),
            death: up_to(12),
            failure: up_to(45),
            slow: up_to(30),
            refuse: up_to(30),
        };
        let exact = rng.chance(50);
        let long = rng.chance(8);
        Self {
            seed,
            graphs: 1 + rng.below(4),
            tasks: if long || rng.chance(10) { 40 } else { 10 },
            pools: 1 + rng.below(3),
            edits: rng.below(4),
            exact,
            cancel: !exact && rng.chance(40),
            recreate: !exact && rng.chance(40),
            configure: rng.chance(40),
            outage: long || rng.chance(20),
            stuck: Rng::new(seed ^ 0x57ac).chance(15),
            long,
            restore: rng.chance(20),
            follow_up_rows: if rng.chance(50) { 4 } else { 1_000 },
            collect_ms: *rng.pick(&[0, 0, 50, 1_000]),
            follow_up_bytes: if rng.chance(50) { 30 } else { FOLLOW_UP_BYTES },
            faults,
            timer_rows: if rng.chance(50) { 1 } else { 1_000 },
            cancel_at_end: !exact && rng.chance(20),
            resolve_batch: if rng.chance(50) {
                1 + rng.below(5)
            } else {
                RESOLVE_BATCH
            },
            waits: if rng.chance(30) {
                u32::try_from(rng.below(60)).unwrap_or(0)
            } else {
                0
            },
        }
    }

    /// The same run without a restore, which databases do not support.
    #[must_use]
    pub fn without_restore(mut self) -> Self {
        self.restore = false;
        self
    }

    /// Variants with one thing less.
    pub(crate) fn smaller(&self) -> Vec<Self> {
        let mut out = Vec::new();
        let mut with = |change: &dyn Fn(&mut Self)| {
            let mut copy = self.clone();
            change(&mut copy);
            if copy != *self {
                out.push(copy);
            }
        };
        with(&|c| c.graphs = (c.graphs / 2).max(1));
        with(&|c| c.graphs = (c.graphs - 1).max(1));
        with(&|c| c.tasks = (c.tasks / 2).max(1));
        with(&|c| c.tasks = (c.tasks - 1).max(1));
        with(&|c| c.pools = (c.pools - 1).max(1));
        with(&|c| c.edits = c.edits.saturating_sub(1));
        with(&|c| c.cancel = false);
        with(&|c| c.cancel_at_end = false);
        with(&|c| c.recreate = false);
        with(&|c| c.configure = false);
        with(&|c| c.outage = false);
        with(&|c| c.long = false);
        with(&|c| c.stuck = false);
        with(&|c| c.restore = false);
        with(&|c| c.waits = 0);
        with(&|c| c.collect_ms = 0);
        with(&|c| c.follow_up_rows = 1_000);
        with(&|c| c.timer_rows = 1_000);
        with(&|c| c.follow_up_bytes = FOLLOW_UP_BYTES);
        with(&|c| c.resolve_batch = RESOLVE_BATCH);
        with(&|c| c.faults.loss = 0);
        with(&|c| c.faults.repeat = 0);
        with(&|c| c.faults.delay = 0);
        with(&|c| c.faults.crash = 0);
        with(&|c| c.faults.rollback = 0);
        with(&|c| c.faults.timer = 0);
        with(&|c| c.faults.death = 0);
        with(&|c| c.faults.failure = 0);
        with(&|c| c.faults.slow = 0);
        with(&|c| c.faults.refuse = 0);
        out
    }
}
