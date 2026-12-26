//! Messages between graphs and pools. Each one describes the complete current state.

use crate::model::{Millis, Outcome};
use crate::{Name, UnitId};

/// A graph in a certain incarnation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphRef {
    /// The namespace.
    pub namespace: Name,
    /// The ID.
    pub id: Name,
    /// The incarnation.
    pub incarnation: Millis,
}

impl GraphRef {
    /// The unit of this graph.
    pub fn unit(&self) -> UnitId {
        UnitId::graph(self.namespace.clone(), self.id.clone())
    }
}

/// From a graph to a pool: what it needs and which slots it has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    /// The sender.
    pub graph: GraphRef,
    /// The receiver, in the same namespace.
    pub pool: Name,
    /// Account for fair sharing.
    pub owner: Name,
    /// Number of the report.
    pub seq: i64,
    /// Ready tasks for each class that has any.
    pub waiting: Vec<(u8, u32)>,
    /// Slots in use.
    pub held: Vec<i64>,
    /// Slots whose release the pool has not confirmed.
    pub released: Vec<(i64, Outcome)>,
    /// Whether the graph is being deleted and holds no slot of this pool.
    pub closed: bool,
}

/// A slot that a pool offers to a graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Offer {
    /// Number of the slot.
    pub slot: i64,
    /// Class that it was granted for.
    pub class: u8,
    /// When the pool takes it back.
    pub expires_at: Millis,
}

/// From a pool to a graph: the last applied report and all open offers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grant {
    /// The receiver.
    pub graph: GraphRef,
    /// The sender, in the same namespace.
    pub pool: Name,
    /// Number of the last report that the pool applied.
    pub acked_seq: i64,
    /// Route for attempts that use the offered slots.
    pub route: Name,
    /// Longest time of these attempts.
    pub max_attempt_ms: Millis,
    /// Offers that the graph has not confirmed, in the order of their numbers.
    pub offers: Vec<Offer>,
}

/// From a graph to a pool: the graph in the grant no longer exists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gone {
    /// The graph of the grant.
    pub graph: GraphRef,
    /// The pool that sent the grant.
    pub pool: Name,
}
