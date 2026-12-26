//! Logs in the log of the Worker, and metrics in Analytics Engine.

use stepwell_host::observe::{Label, Level, Observer, Record};
use worker::{AnalyticsEngineDataPointBuilder, AnalyticsEngineDataset, Env};

/// Writes logs, and metrics if the binding `METRICS` exists.
pub struct Workers(Option<AnalyticsEngineDataset>);

impl Workers {
    pub fn new(env: &Env) -> Self {
        Self(env.analytics_engine("METRICS").ok())
    }

    /// The name of the metric is the index, and the values of the labels are the blobs.
    fn write(&self, metric: &'static str, labels: &[Label<'_>], value: f64) {
        let Some(dataset) = &self.0 else { return };
        let mut point = AnalyticsEngineDataPointBuilder::new()
            .indexes(std::iter::once(metric).collect::<Vec<_>>())
            .add_double(value);
        for (_, value) in labels {
            point = point.add_blob(*value);
        }
        if let Err(error) = point.write_to(dataset) {
            worker::console_debug!("a metric was not written: {error}");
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
        self.write(metric, labels, 1.0);
    }

    fn observe(&self, metric: &'static str, labels: &[Label<'_>], seconds: f64) {
        self.write(metric, labels, seconds);
    }
}
