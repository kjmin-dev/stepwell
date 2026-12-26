//! Metrics that are read from storage.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use stepwell_core::pool::Status;
use stepwell_host::observe::Label;

use crate::engine::Engine;
use crate::storage::Storage;

/// Shortest time between two readings of all pools.
const MAX_AGE: Duration = Duration::from_secs(10);

static POOLS: Mutex<Option<(Instant, Arc<Vec<Status>>)>> = Mutex::new(None);

async fn pools(engine: &Engine) -> Arc<Vec<Status>> {
    let known = POOLS.lock().unwrap_or_else(PoisonError::into_inner).clone();
    if let Some((_, pools)) = known.filter(|(read_at, _)| read_at.elapsed() < MAX_AGE) {
        return pools;
    }
    let mut found = Vec::new();
    match engine.storage.all_pools().await {
        Ok(units) => {
            for unit in units {
                match engine.storage.pool(&unit).await {
                    Ok(rows) => found.extend(rows.status()),
                    Err(error) => tracing::error!(%unit, %error, "a pool cannot be read"),
                }
            }
        }
        Err(error) => tracing::error!(%error, "the list of pools cannot be read"),
    }
    let found = Arc::new(found);
    let read = Some((Instant::now(), found.clone()));
    *POOLS.lock().unwrap_or_else(PoisonError::into_inner) = read;
    found
}

/// `GET /metrics`
#[allow(clippy::cast_precision_loss, reason = "all values are small")]
pub async fn metrics(State(engine): State<Arc<Engine>>) -> impl IntoResponse {
    let pools = pools(&engine).await;
    let classes: Vec<String> = (0..10).map(|class| class.to_string()).collect();
    let mut gauges: Vec<(&'static str, Vec<Label<'_>>, f64)> = Vec::new();
    for status in pools.iter() {
        let row = &status.pool;
        let labels = [
            ("namespace", row.namespace.as_str()),
            ("pool", row.pool_id.as_str()),
        ];
        for (name, value) in [
            ("stepwell_pool_capacity", f64::from(row.capacity)),
            ("stepwell_pool_working", f64::from(row.working)),
            ("stepwell_pool_used", f64::from(status.used)),
            ("stepwell_pool_state", row.state.code() as f64),
        ] {
            gauges.push((name, labels.to_vec(), value));
        }
        for (class, waiting) in &status.waiting {
            let mut labels = labels.to_vec();
            labels.push(("class", &classes[usize::from(*class)]));
            gauges.push(("stepwell_pool_waiting", labels, f64::from(*waiting)));
        }
    }
    let oldest = engine.pushes.oldest();
    for ((namespace, sink), recorded_at) in &oldest {
        let labels = vec![("namespace", namespace.as_str()), ("sink", sink.as_str())];
        let age = (engine.storage.now() - recorded_at).max(0) as f64 / 1_000.0;
        gauges.push(("stepwell_event_age_seconds", labels, age));
    }
    if let Storage::Shared(shared) = &engine.storage {
        let repeated = shared.repeated() as f64;
        gauges.push(("stepwell_transaction_retries_total", Vec::new(), repeated));
    }
    let text = engine.metrics.render(&gauges);
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text)
}
