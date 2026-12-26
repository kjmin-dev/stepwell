//! Logs and metrics about graphs and pools, the same on every host. `docs/operations.md`
//! describes them.

use std::collections::BTreeMap;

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

/// Counters that are added up before they are written, for hosts that can write only a few data
/// points at once. Canceling a graph finishes up to 20,000 tasks.
#[derive(Debug, Default)]
pub struct Counters(BTreeMap<(&'static str, Vec<String>), u32>);

impl Counters {
    /// Increases a counter by one.
    pub fn add(&mut self, metric: &'static str, labels: &[Label<'_>]) {
        let values = labels.iter().map(|(_, value)| (*value).to_owned());
        *self.0.entry((metric, values.collect())).or_default() += 1;
    }

    /// Takes the sums, each with the name of the metric and the values of its labels.
    pub fn take(&mut self) -> impl Iterator<Item = (&'static str, Vec<String>, u32)> + use<> {
        let sums = std::mem::take(&mut self.0).into_iter();
        sums.map(|((metric, labels), sum)| (metric, labels, sum))
    }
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
        Note::Deleting { .. } | Note::Started { wait_ms: None, .. } => {}
        Note::Deleted { .. } => log("graph deleted", None, None),
        Note::Started {
            pool,
            class,
            wait_ms: Some(wait_ms),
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

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use stepwell_core::Name;
    use stepwell_core::model::{Outcome, TaskState};

    use super::*;

    impl Observer for RefCell<Counters> {
        fn log(&self, _: &Record<'_>) {}

        fn count(&self, metric: &'static str, labels: &[Label<'_>]) {
            self.borrow_mut().add(metric, labels);
        }

        fn observe(&self, _: &'static str, _: &[Label<'_>], _: f64) {}
    }

    #[test]
    fn equal_notes_are_counted_together() {
        let name = |text: &str| Name::new(text).unwrap();
        let id = UnitId::graph(name("press"), name("book"));
        let counters = RefCell::new(Counters::default());
        for number in 0..20_000 {
            let pool = name(if number % 4 == 0 { "cpu" } else { "render" });
            let state = TaskState::Canceled;
            graph_note(&counters, &id, &Note::Finished { pool, state });
        }
        let ended = Note::Ended {
            pool: name("cpu"),
            outcome: Outcome::Unused,
            run_ms: None,
        };
        graph_note(&counters, &id, &ended);
        let sums: Vec<_> = counters.borrow_mut().take().collect();
        let of = |labels: [&str; 3]| labels.map(ToOwned::to_owned).to_vec();
        let finished = "stepwell_tasks_finished_total";
        assert_eq!(
            sums,
            [
                ("stepwell_attempts_total", of(["press", "cpu", "unused"]), 1),
                (finished, of(["press", "cpu", "canceled"]), 5_000),
                (finished, of(["press", "render", "canceled"]), 15_000),
            ]
        );
        assert_eq!(counters.borrow_mut().take().count(), 0);
    }
}
