//! Messages between graphs and pools as JSON, for hosts whose units run in different processes.
//!
//! A release understands the messages of the previous one, so a new field is optional for one
//! release.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use stepwell_core::message::{Gone, Grant, GraphRef, Offer, Report};
use stepwell_core::model::Outcome;
use stepwell_core::{InvalidName, Name};

/// Version of the format.
const VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
struct WireGraph {
    namespace: String,
    id: String,
    incarnation: i64,
}

#[derive(Serialize, Deserialize)]
struct WireRelease {
    slot: i64,
    outcome: String,
}

#[derive(Serialize, Deserialize)]
struct WireReport {
    v: u32,
    graph: WireGraph,
    pool: String,
    owner: String,
    seq: i64,
    waiting: BTreeMap<u8, u32>,
    held: Vec<i64>,
    released: Vec<WireRelease>,
    closed: bool,
}

#[derive(Serialize, Deserialize)]
struct WireOffer {
    slot: i64,
    class: u8,
    expires_at: i64,
}

#[derive(Serialize, Deserialize)]
struct WireGrant {
    v: u32,
    graph: WireGraph,
    pool: String,
    acked_seq: i64,
    route: String,
    max_attempt_ms: i64,
    offers: Vec<WireOffer>,
}

#[derive(Serialize, Deserialize)]
struct WireGone {
    v: u32,
    graph: WireGraph,
    pool: String,
}

/// A message could not be read.
#[derive(Debug)]
pub struct InvalidMessage(String);

impl std::fmt::Display for InvalidMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid message: {}", self.0)
    }
}

impl std::error::Error for InvalidMessage {}

impl From<serde_json::Error> for InvalidMessage {
    fn from(error: serde_json::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<InvalidName> for InvalidMessage {
    fn from(error: InvalidName) -> Self {
        Self(error.to_string())
    }
}

fn from_ref(graph: &GraphRef) -> WireGraph {
    WireGraph {
        namespace: graph.namespace.to_string(),
        id: graph.id.to_string(),
        incarnation: graph.incarnation,
    }
}

fn to_ref(graph: &WireGraph) -> Result<GraphRef, InvalidName> {
    Ok(GraphRef {
        namespace: Name::new(&graph.namespace)?,
        id: Name::new(&graph.id)?,
        incarnation: graph.incarnation,
    })
}

fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).expect("messages fit into JSON")
}

/// Encodes a report.
pub fn encode_report(report: &Report) -> Vec<u8> {
    encode(&WireReport {
        v: VERSION,
        graph: from_ref(&report.graph),
        pool: report.pool.to_string(),
        owner: report.owner.to_string(),
        seq: report.seq,
        waiting: report.waiting.iter().copied().collect(),
        held: report.held.clone(),
        released: report
            .released
            .iter()
            .map(|(slot, outcome)| WireRelease {
                slot: *slot,
                outcome: outcome.as_str().to_owned(),
            })
            .collect(),
        closed: report.closed,
    })
}

/// Decodes a report.
///
/// # Errors
///
/// Fails if the bytes are not a report.
pub fn decode_report(bytes: &[u8]) -> Result<Report, InvalidMessage> {
    let report: WireReport = serde_json::from_slice(bytes)?;
    let mut released = Vec::with_capacity(report.released.len());
    for release in report.released {
        let outcome = Outcome::from_name(&release.outcome)
            .ok_or_else(|| InvalidMessage(format!("unknown outcome {:?}", release.outcome)))?;
        released.push((release.slot, outcome));
    }
    Ok(Report {
        graph: to_ref(&report.graph)?,
        pool: Name::new(&report.pool)?,
        owner: Name::new(&report.owner)?,
        seq: report.seq,
        waiting: report.waiting.into_iter().collect(),
        held: report.held,
        released,
        closed: report.closed,
    })
}

/// Encodes a grant.
pub fn encode_grant(grant: &Grant) -> Vec<u8> {
    encode(&WireGrant {
        v: VERSION,
        graph: from_ref(&grant.graph),
        pool: grant.pool.to_string(),
        acked_seq: grant.acked_seq,
        route: grant.route.to_string(),
        max_attempt_ms: grant.max_attempt_ms,
        offers: grant
            .offers
            .iter()
            .map(|offer| WireOffer {
                slot: offer.slot,
                class: offer.class,
                expires_at: offer.expires_at,
            })
            .collect(),
    })
}

/// Decodes a grant.
///
/// # Errors
///
/// Fails if the bytes are not a grant.
pub fn decode_grant(bytes: &[u8]) -> Result<Grant, InvalidMessage> {
    let grant: WireGrant = serde_json::from_slice(bytes)?;
    Ok(Grant {
        graph: to_ref(&grant.graph)?,
        pool: Name::new(&grant.pool)?,
        acked_seq: grant.acked_seq,
        route: Name::new(&grant.route)?,
        max_attempt_ms: grant.max_attempt_ms,
        offers: grant
            .offers
            .into_iter()
            .map(|offer| Offer {
                slot: offer.slot,
                class: offer.class,
                expires_at: offer.expires_at,
            })
            .collect(),
    })
}

/// Encodes the answer to a grant for a graph that no longer exists.
pub fn encode_gone(gone: &Gone) -> Vec<u8> {
    encode(&WireGone {
        v: VERSION,
        graph: from_ref(&gone.graph),
        pool: gone.pool.to_string(),
    })
}

/// Decodes the answer to a grant for a graph that no longer exists.
///
/// # Errors
///
/// Fails if the bytes are not such an answer.
pub fn decode_gone(bytes: &[u8]) -> Result<Gone, InvalidMessage> {
    let gone: WireGone = serde_json::from_slice(bytes)?;
    Ok(Gone {
        graph: to_ref(&gone.graph)?,
        pool: Name::new(&gone.pool)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn graph() -> GraphRef {
        let name = |text| Name::new(text).unwrap();
        GraphRef {
            namespace: name("press"),
            id: name("book-9"),
            incarnation: 5,
        }
    }

    #[test]
    fn messages_survive_encoding() {
        let name = |text| Name::new(text).unwrap();
        let report = Report {
            graph: graph(),
            pool: name("p"),
            owner: name("o"),
            seq: 18,
            waiting: vec![(2, 140), (3, 1)],
            held: vec![71, 72],
            released: vec![(70, Outcome::Unused)],
            closed: false,
        };
        assert_eq!(decode_report(&encode_report(&report)).unwrap(), report);
        let grant = Grant {
            graph: graph(),
            pool: name("p"),
            acked_seq: 18,
            route: name("r"),
            max_attempt_ms: 6,
            offers: vec![Offer {
                slot: 73,
                class: 2,
                expires_at: 9,
            }],
        };
        assert_eq!(decode_grant(&encode_grant(&grant)).unwrap(), grant);
        let gone = Gone {
            graph: graph(),
            pool: name("p"),
        };
        assert_eq!(decode_gone(&encode_gone(&gone)).unwrap(), gone);
        assert!(decode_gone(b"{}").is_err());
    }
}
