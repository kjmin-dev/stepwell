//! The interface between a state machine and its host.

use std::fmt;

use crate::constants::{FOLLOW_UP_BYTES, FOLLOW_UP_ROWS, RESOLVE_BATCH, TIMER_ROWS};
use crate::{Millis, Name};

/// Which kind of state machine an ID belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnitKind {
    /// A graph.
    Graph,
    /// A pool.
    Pool,
}

/// Identifies a graph or a pool.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitId {
    /// Graph or pool.
    pub kind: UnitKind,
    /// The namespace.
    pub namespace: Name,
    /// The name within the namespace.
    pub name: Name,
}

impl UnitId {
    /// The ID of a graph.
    pub fn graph(namespace: Name, name: Name) -> Self {
        Self {
            kind: UnitKind::Graph,
            namespace,
            name,
        }
    }

    /// The ID of a pool.
    pub fn pool(namespace: Name, name: Name) -> Self {
        Self {
            kind: UnitKind::Pool,
            namespace,
            name,
        }
    }
}

impl fmt::Display for UnitId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}|{}", self.namespace, self.name)
    }
}

/// Values that the core cannot produce itself.
#[derive(Clone, Copy, Debug)]
pub struct Context {
    /// The current time.
    pub now: Millis,
    /// A random number, fresh for every transaction.
    pub random: u64,
    /// Number of the secret that signs new run tokens.
    pub token_key: u32,
    /// Changed rows after which follow-ups move to the next transaction. Tests lower it.
    pub follow_up_rows: usize,
    /// Rows that one timer event handles. Tests lower it.
    pub timer_rows: u32,
    /// Bytes of reused results after which follow-ups move to the next transaction. Tests lower it.
    pub follow_up_bytes: usize,
    /// Tasks that are resolved with one load. Tests lower it.
    pub resolve_batch: usize,
}

impl Context {
    /// A context with the default limits.
    pub fn new(now: Millis, random: u64, token_key: u32) -> Self {
        Self {
            now,
            random,
            token_key,
            follow_up_rows: FOLLOW_UP_ROWS,
            timer_rows: TIMER_ROWS,
            follow_up_bytes: FOLLOW_UP_BYTES,
            resolve_batch: RESOLVE_BATCH,
        }
    }

    /// The next random number, derived with `SplitMix64`.
    pub(crate) fn draw(&mut self) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// What the host does next in a transaction.
#[derive(Debug)]
pub enum Step<U: Unit> {
    /// Store the changes in this order, then read the rows and pass them to [`Unit::step`].
    Load {
        /// Rows to insert, update or delete.
        changes: Vec<U::Change>,
        /// Rows to read. They must reflect the changes.
        loads: Vec<U::Load>,
    },
    /// Store the changes, read the rows, commit, and pass the rows to [`Unit::last_commands`]. Then answer
    /// the callers, and carry out the commands of this step and of [`Unit::last_commands`].
    ///
    /// Nothing that is stored depends on these rows, so a host can send everything together.
    Commit {
        /// Rows to insert, update or delete.
        changes: Vec<U::Change>,
        /// Rows to read before the commit. They must reflect the changes.
        loads: Vec<U::Load>,
        /// Work for the host after the commit.
        commands: Vec<U::Command>,
        /// One reply for each event, in the order of the events.
        replies: Vec<U::Reply>,
        /// What happened, for logs and metrics.
        notes: Vec<U::Note>,
    },
}

/// A state machine that handles events in one transaction.
///
/// The host creates it with one or more events and calls [`Unit::step`] until it returns
/// [`Step::Commit`], and then [`Unit::last_commands`]. If anything fails before the commit, the host rolls back and starts again
/// with the same events.
pub trait Unit: Sized + Send + Sync + 'static {
    /// An incoming message or timer.
    type Event: Clone + fmt::Debug + Send + Sync;
    /// A set of rows to read.
    type Load: PartialEq + fmt::Debug + Send + Sync;
    /// The rows that were read.
    type Rows: Default + Send + Sync;
    /// A row to insert, update or delete.
    type Change: fmt::Debug + Send + Sync;
    /// Work for the host after the commit.
    type Command: fmt::Debug + Send + Sync;
    /// The answer to one event.
    type Reply: fmt::Debug + Send + Sync;
    /// Something that happened, for logs and metrics.
    type Note: fmt::Debug + Send + Sync;

    /// Starts a transaction.
    fn new(id: UnitId, events: Vec<Self::Event>, context: Context) -> Self;

    /// Continues with the rows of the last [`Step::Load`]. The first call gets no rows.
    fn step(&mut self, rows: Self::Rows) -> Step<Self>;

    /// Builds the commands that need the rows of [`Step::Commit`].
    fn last_commands(&mut self, rows: Self::Rows) -> Vec<Self::Command>;
}
