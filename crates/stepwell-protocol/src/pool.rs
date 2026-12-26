//! Requests and responses for pools, and information about the engine.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Slots that are kept free for a class.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reserved {
    /// Priority class.
    pub class: u8,
    /// Number of slots.
    pub slots: u32,
}

/// A limit for the number of slots that a pool grants in any period of this length.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rate {
    /// Highest number of slots.
    pub slots: u32,
    /// Length of the period.
    pub per_ms: i64,
}

/// The rate of a pool and its use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct RateView {
    /// Highest number of slots.
    pub slots: u32,
    /// Length of the period.
    pub per_ms: i64,
    /// Slots that count toward the current period.
    pub used: u32,
}

/// Body of `PUT /v1/pools/{pool}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSettings {
    /// Queue or claim channel that receives the attempts.
    pub route: String,
    /// Highest number of attempts at the same time.
    pub capacity: u32,
    /// Longest time that an attempt may run.
    pub max_attempt_ms: i64,
    /// Slots that are kept free for a class.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reserved: Vec<Reserved>,
    /// Highest number of slots that one owner may have at the same time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_per_owner: Option<u32>,
    /// Highest number of slots in a period.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<Rate>,
}

/// State of a pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PoolState {
    /// Gives slots to tasks.
    Open,
    /// Pauses, because an external service is down.
    Tripped,
    /// Tries a few tasks after a pause.
    Probing,
    /// Waits until an operator resumes it.
    Stopped,
    /// A state that this version does not know.
    #[serde(other)]
    Unknown,
}

/// Response to all requests for a single pool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct PoolView {
    /// Name of the pool.
    pub pool: String,
    /// Queue or claim channel that receives the attempts.
    pub route: String,
    /// Configured capacity.
    pub capacity: u32,
    /// The current limit, which is lower while the pool recovers from throttling.
    pub working: u32,
    /// Longest time that an attempt may run.
    pub max_attempt_ms: i64,
    /// Slots that are kept free for a class.
    pub reserved: Vec<Reserved>,
    /// Highest number of slots that one owner may have at the same time.
    pub max_per_owner: Option<u32>,
    /// Highest number of slots in a period, and how many were granted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<RateView>,
    /// State of the pool.
    pub state: PoolState,
    /// Time until a tripped pool tries again.
    pub resumes_in_ms: Option<i64>,
    /// Slots in use.
    pub used: u32,
    /// Waiting tasks for each class that has any.
    pub waiting: BTreeMap<u8, u32>,
    /// Graphs with waiting tasks or slots.
    pub graphs: u32,
    /// Owners of these graphs.
    pub owners: u32,
}

/// Response to `GET /v1/pools`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct PoolList {
    /// Names of pools.
    pub pools: Vec<String>,
    /// Cursor of the next page.
    pub next: Option<String>,
}

/// Response to `GET /v1/info`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct Info {
    /// Version of the engine.
    pub engine: String,
    /// `server` or `cloudflare`.
    pub host: String,
    /// Versions of the protocol.
    pub protocols: Vec<String>,
    /// Additions to the protocol that not every release has.
    pub features: Vec<String>,
}
