//! Counters, gauges and histograms in the text format of Prometheus.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::{Mutex, PoisonError};

use stepwell_host::observe::Label;

/// Upper limits of the histogram buckets in seconds.
const BUCKETS: [f64; 16] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 60.0, 300.0,
    3_600.0,
];

/// Name, type and help text of every metric.
const HELP: &[(&str, &str, &str)] = &[
    (
        "stepwell_attempt_seconds",
        "histogram",
        "Time from started to reported",
    ),
    ("stepwell_attempts_total", "counter", "Ended attempts"),
    (
        "stepwell_event_age_seconds",
        "gauge",
        "Age of the oldest event that is being delivered",
    ),
    ("stepwell_graphs_settled_total", "counter", "Settled graphs"),
    ("stepwell_pool_capacity", "gauge", "Configured capacity"),
    (
        "stepwell_pool_state",
        "gauge",
        "0 open, 1 tripped, 2 probing, 3 stopped",
    ),
    ("stepwell_pool_used", "gauge", "Slots in use"),
    ("stepwell_pool_waiting", "gauge", "Waiting tasks"),
    ("stepwell_pool_working", "gauge", "Current limit"),
    (
        "stepwell_push_failures_total",
        "counter",
        "Failed deliveries of events",
    ),
    (
        "stepwell_request_seconds",
        "histogram",
        "Duration of requests without waiting time",
    ),
    (
        "stepwell_requests_total",
        "counter",
        "Requests to the public protocol",
    ),
    (
        "stepwell_sweep_repairs_total",
        "counter",
        "Units that were due but had not been woken",
    ),
    (
        "stepwell_task_wait_seconds",
        "histogram",
        "Time from ready to started",
    ),
    ("stepwell_tasks_finished_total", "counter", "Finished tasks"),
    (
        "stepwell_timer_delay_seconds",
        "histogram",
        "Time between wake_at and the timer",
    ),
    (
        "stepwell_transaction_retries_total",
        "counter",
        "Repeated transactions",
    ),
    (
        "stepwell_transaction_seconds",
        "histogram",
        "Duration of transactions",
    ),
];

#[derive(Default)]
struct Histogram {
    buckets: [u64; BUCKETS.len()],
    count: u64,
    sum: f64,
}

#[derive(Default)]
struct State {
    counters: BTreeMap<&'static str, BTreeMap<String, u64>>,
    histograms: BTreeMap<&'static str, BTreeMap<String, Histogram>>,
}

/// All metrics of this process.
#[derive(Default)]
pub struct Metrics(Mutex<State>);

fn labels(list: &[Label<'_>]) -> String {
    let mut text = String::new();
    for (index, (name, value)) in list.iter().enumerate() {
        let comma = if index > 0 { "," } else { "" };
        // Names and codes contain no character that needs escaping.
        let _ = write!(text, "{comma}{name}=\"{value}\"");
    }
    text
}

impl Metrics {
    /// Increases a counter by one.
    pub fn count(&self, name: &'static str, list: &[Label<'_>]) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        *state
            .counters
            .entry(name)
            .or_default()
            .entry(labels(list))
            .or_default() += 1;
    }

    /// Adds a duration to a histogram.
    pub fn observe(&self, name: &'static str, list: &[Label<'_>], seconds: f64) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let histogram = state
            .histograms
            .entry(name)
            .or_default()
            .entry(labels(list))
            .or_default();
        histogram.count += 1;
        histogram.sum += seconds;
        if let Some(at) = BUCKETS.iter().position(|limit| seconds <= *limit) {
            histogram.buckets[at] += 1;
        }
    }

    /// Writes all metrics. `gauges` are read from storage by the caller.
    pub fn render(&self, gauges: &[(&'static str, Vec<Label<'_>>, f64)]) -> String {
        let state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut out = String::new();
        for (name, kind, help) in HELP {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for (labels, value) in state.counters.get(name).into_iter().flatten() {
                let _ = writeln!(out, "{name}{{{labels}}} {value}");
            }
            for (labels, histogram) in state.histograms.get(name).into_iter().flatten() {
                let comma = if labels.is_empty() { "" } else { "," };
                let mut total = 0;
                for (limit, count) in BUCKETS.iter().zip(histogram.buckets) {
                    total += count;
                    let _ = writeln!(
                        out,
                        "{name}_bucket{{{labels}{comma}le=\"{limit}\"}} {total}"
                    );
                }
                let Histogram { count, sum, .. } = histogram;
                let _ = writeln!(out, "{name}_bucket{{{labels}{comma}le=\"+Inf\"}} {count}");
                let _ = writeln!(out, "{name}_sum{{{labels}}} {sum}");
                let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
            }
            for (_, list, value) in gauges.iter().filter(|(gauge, ..)| gauge == name) {
                let _ = writeln!(out, "{name}{{{}}} {value}", labels(list));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_have_the_text_format() {
        let metrics = Metrics::default();
        metrics.count(
            "stepwell_requests_total",
            &[("endpoint", "submit"), ("status", "201")],
        );
        metrics.count(
            "stepwell_requests_total",
            &[("endpoint", "submit"), ("status", "201")],
        );
        metrics.observe("stepwell_request_seconds", &[("endpoint", "submit")], 0.004);
        metrics.observe(
            "stepwell_request_seconds",
            &[("endpoint", "submit")],
            9_999.0,
        );
        let text = metrics.render(&[("stepwell_pool_used", vec![("pool", "p")], 3.0)]);
        for line in [
            "stepwell_requests_total{endpoint=\"submit\",status=\"201\"} 2",
            "stepwell_request_seconds_bucket{endpoint=\"submit\",le=\"0.0025\"} 0",
            "stepwell_request_seconds_bucket{endpoint=\"submit\",le=\"0.005\"} 1",
            "stepwell_request_seconds_bucket{endpoint=\"submit\",le=\"+Inf\"} 2",
            "stepwell_request_seconds_count{endpoint=\"submit\"} 2",
            "stepwell_pool_used{pool=\"p\"} 3",
        ] {
            assert!(
                text.lines().any(|found| found == line),
                "{line} is missing in:\n{text}"
            );
        }
    }
}
