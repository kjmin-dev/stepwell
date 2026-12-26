//! Logs and metrics about graphs and pools, the same on every host. `docs/operations.md`
//! describes them.

use serde::Serialize;
use stepwell_core::graph::Note;
use stepwell_core::model::PoolState;
use stepwell_core::{UnitId, pool};

/// A label of a metric and its value.
pub type Label<'a> = (&'static str, &'a str);

/// How important a message is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    /// A usual event.
    Info,
    /// Something that an operator may want to know soon.
    Warn,
}

/// A message about a graph or pool.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Record<'a> {
    /// How important it is.
    pub level: Level,
    /// What happened.
    pub message: &'static str,
    /// The namespace.
    pub namespace: &'a str,
    /// ID of the graph.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graph: Option<&'a str>,
    /// Name of the pool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool: Option<&'a str>,
    /// New state of the pool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<&'static str>,
    /// Revision of the graph.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u32>,
    /// Number of tasks that are affected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tasks: Option<usize>,
    /// New limit of the pool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working: Option<u32>,
}

/// Where a host writes logs and metrics.
pub trait Observer {
    /// Writes a message.
    fn log(&self, record: &Record<'_>);
    /// Increases a counter by one.
    fn count(&self, metric: &'static str, labels: &[Label<'_>]);
    /// Records a duration in seconds.
    fn observe(&self, metric: &'static str, labels: &[Label<'_>], seconds: f64);
}

fn record<'a>(id: &'a UnitId, message: &'static str) -> Record<'a> {
    Record {
        level: Level::Info,
        message,
        namespace: &id.namespace,
        graph: None,
        pool: None,
        state: None,
        revision: None,
        tasks: None,
        working: None,
    }
}

/// Reports something that happened to a graph.
#[allow(
    clippy::cast_precision_loss,
    reason = "durations are far below the limit"
)]
pub fn graph_note(observer: &impl Observer, id: &UnitId, note: &Note) {
    let namespace = ("namespace", id.namespace.as_str());
    let log = |message, revision, tasks| {
        let graph = Some(id.name.as_str());
        observer.log(&Record {
            graph,
            revision,
            tasks,
            ..record(id, message)
        });
    };
    match note {
        Note::Submitted { tasks } => log("graph submitted", None, Some(*tasks)),
        Note::Amended { revision, affected } => {
            log("graph amended", Some(*revision), Some(*affected));
        }
        Note::Settled { revision } => {
            observer.count("stepwell_graphs_settled_total", &[namespace]);
            log("graph settled", Some(*revision), None);
        }
        Note::Canceled => log("graph canceled", None, None),
        Note::Deleting => {}
        Note::Deleted { .. } => log("graph deleted", None, None),
        Note::Started {
            pool,
            class,
            wait_ms,
        } => {
            let class = class.to_string();
            let labels = [namespace, ("pool", pool), ("class", &class)];
            observer.observe(
                "stepwell_task_wait_seconds",
                &labels,
                *wait_ms as f64 / 1_000.0,
            );
        }
        Note::Finished { pool, state } => {
            let labels = [namespace, ("pool", pool), ("state", state.as_str())];
            observer.count("stepwell_tasks_finished_total", &labels);
        }
        Note::Ended {
            pool,
            outcome,
            run_ms,
        } => {
            let labels = [namespace, ("pool", pool), ("outcome", outcome.as_str())];
            observer.count("stepwell_attempts_total", &labels);
            if let Some(run_ms) = run_ms {
                let labels = [namespace, ("pool", pool)];
                observer.observe(
                    "stepwell_attempt_seconds",
                    &labels,
                    *run_ms as f64 / 1_000.0,
                );
            }
        }
    }
}

/// Reports something that happened to a pool.
pub fn pool_note(observer: &impl Observer, id: &UnitId, note: &pool::Note) {
    let about = |message| Record {
        pool: Some(id.name.as_str()),
        ..record(id, message)
    };
    match note {
        pool::Note::Configured => observer.log(&about("pool configured")),
        pool::Note::State(state) => {
            let is_paused = matches!(state, PoolState::Tripped | PoolState::Stopped);
            let level = if is_paused { Level::Warn } else { Level::Info };
            let state = Some(state.as_str());
            observer.log(&Record {
                level,
                state,
                ..about("pool state changed")
            });
        }
        pool::Note::Throttled { working } => {
            observer.log(&Record {
                working: Some(*working),
                ..about("pool throttled")
            });
        }
        pool::Note::Expired { graph } => {
            let (level, graph) = (Level::Warn, Some(graph.as_str()));
            observer.log(&Record {
                level,
                graph,
                ..about("a slot was never returned")
            });
        }
    }
}
