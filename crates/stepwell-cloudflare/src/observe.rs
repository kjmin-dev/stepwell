//! Logs in the log of the Worker, and metrics in Analytics Engine.

use std::cell::{Cell, RefCell};

use stepwell_host::observe::{Counters, Label, Level, Observer, Record};
use worker::{AnalyticsEngineDataPointBuilder, AnalyticsEngineDataset, Env};

/// Durations that are written at most. One invocation can write 250 data points, and the counters
/// need some of them.
const DURATIONS: u32 = 150;

/// Writes logs, and metrics if the binding `METRICS` exists. Counters are added up and written at
/// the end.
pub struct Workers {
    dataset: Option<AnalyticsEngineDataset>,
    counters: RefCell<Counters>,
    durations: Cell<u32>,
}

impl Workers {
    pub fn new(env: &Env) -> Self {
        Self {
            dataset: env.analytics_engine("METRICS").ok(),
            counters: RefCell::default(),
            durations: Cell::new(0),
        }
    }

    /// The name of the metric is the index, and the values of the labels are the blobs.
    fn write<'a>(&self, metric: &str, labels: impl Iterator<Item = &'a str>, value: f64) {
        let Some(dataset) = &self.dataset else { return };
        let mut point = AnalyticsEngineDataPointBuilder::new()
            .indexes(std::iter::once(metric).collect::<Vec<_>>())
            .add_double(value);
        for value in labels {
            point = point.add_blob(value);
        }
        if let Err(error) = point.write_to(dataset) {
            worker::console_debug!("a metric was not written: {error}");
        }
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        for (metric, labels, sum) in self.counters.get_mut().take() {
            self.write(metric, labels.iter().map(String::as_str), f64::from(sum));
        }
    }
}

impl Observer for Workers {
    fn log(&self, record: &Record<'_>) {
        // The runtime recognizes JSON and makes the fields searchable.
        let text = serde_json::to_string(record).unwrap_or_default();
        match record.level {
            Level::Info => worker::console_log!("{text}"),
            Level::Warn => worker::console_warn!("{text}"),
        }
    }

    fn count(&self, metric: &'static str, labels: &[Label<'_>]) {
        self.counters.borrow_mut().add(metric, labels);
    }

    fn observe(&self, metric: &'static str, labels: &[Label<'_>], seconds: f64) {
        // Only many attempts that are lost at the same moment reach the limit.
        if self.durations.replace(self.durations.get() + 1) < DURATIONS {
            self.write(metric, labels.iter().map(|(_, value)| *value), seconds);
        }
    }
}
