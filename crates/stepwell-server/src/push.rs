//! Sending events to the sinks of applications.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use stepwell_core::graph::{Event, Graph};
use stepwell_core::message::GraphRef;
use stepwell_core::model::EventRow;
use stepwell_core::{Millis, Name, UnitId};
use stepwell_host::response;
use stepwell_protocol::webhook;
use tokio::sync::Semaphore;

use crate::engine::{Engine, Working, lock};
use crate::storage::now;

/// Pushes that are on their way at the same time.
const ALL: usize = 256;
/// The same for one sink, so that a slow one does not delay the others.
const EACH: usize = 64;
/// How long a push waits for its turn. Together with the time limit of a request, this has to be
/// shorter than the time after which the core repeats a push.
const TURN: Duration = Duration::from_secs(20);
/// How long a failed push counts in the metrics. The core repeats it after five minutes at most.
const REMEMBER: Duration = Duration::from_mins(6);

/// Events that are sent in one request.
struct Batch {
    graph: GraphRef,
    sink: Name,
    events: Vec<EventRow>,
}

impl Batch {
    /// The incarnation and the numbers of the first and the last event.
    fn range(&self) -> (Millis, i64, i64) {
        let number = |event: Option<&EventRow>| event.map_or(0, |event| event.seq);
        let (first, last) = (self.events.first(), self.events.last());
        (self.graph.incarnation, number(first), number(last))
    }
}

/// The last push of a graph.
struct Push {
    sink: Name,
    /// The events that it contains.
    range: (Millis, i64, i64),
    /// When its first event was recorded.
    recorded_at: Millis,
    /// When it has failed, or nothing while it is on its way.
    failed_at: Option<Instant>,
    /// Other events that are sent afterwards, for example because the application has read and
    /// acknowledged these ones itself.
    next: Option<Batch>,
}

/// Events that are on their way to sinks.
pub struct Pushes {
    all: Semaphore,
    each: Mutex<HashMap<(Name, Name), Arc<Semaphore>>>,
    graphs: Mutex<HashMap<UnitId, Push>>,
    forgotten_at: Mutex<Instant>,
}

impl Default for Pushes {
    fn default() -> Self {
        Self {
            all: Semaphore::new(ALL),
            each: Mutex::default(),
            graphs: Mutex::default(),
            forgotten_at: Mutex::new(Instant::now()),
        }
    }
}

impl Pushes {
    /// For each namespace and sink, when the oldest event that was not delivered was recorded.
    pub fn oldest(&self) -> BTreeMap<(Name, Name), Millis> {
        self.forget();
        let graphs = lock(&self.graphs);
        let mut oldest = BTreeMap::new();
        for (unit, push) in graphs.iter() {
            let key = (unit.namespace.clone(), push.sink.clone());
            let time = oldest.entry(key).or_insert(push.recorded_at);
            *time = push.recorded_at.min(*time);
        }
        oldest
    }

    /// Forgets pushes that have failed here and were probably repeated by another instance.
    fn forget(&self) {
        let is_recent = |push: &mut Push| push.failed_at.is_none_or(|at| at.elapsed() < REMEMBER);
        lock(&self.graphs).retain(|_, push| is_recent(push));
        *lock(&self.forgotten_at) = Instant::now();
    }

    fn sink(&self, namespace: &Name, sink: &Name) -> Arc<Semaphore> {
        let mut each = lock(&self.each);
        let key = (namespace.clone(), sink.clone());
        let turns = each
            .entry(key)
            .or_insert_with(|| Arc::new(Semaphore::new(EACH)));
        turns.clone()
    }
}

/// Sends a batch of events and tells the graph whether the sink has accepted it.
pub fn start(engine: &Arc<Engine>, graph: GraphRef, sink: Name, events: Vec<EventRow>) {
    let batch = Batch {
        graph,
        sink,
        events,
    };
    let Some(first) = batch.events.first() else {
        return;
    };
    let pushes = &engine.pushes;
    if lock(&pushes.forgotten_at).elapsed() > REMEMBER {
        pushes.forget();
    }
    let push = Push {
        sink: batch.sink.clone(),
        range: batch.range(),
        recorded_at: first.recorded_at,
        failed_at: None,
        next: None,
    };
    let mut graphs = lock(&pushes.graphs);
    match graphs.get_mut(&batch.graph.unit()) {
        Some(old) if old.failed_at.is_none() => {
            // At most one push of a graph is on its way. The core repeats it after some time.
            if old.range != push.range {
                old.next = Some(batch);
            }
        }
        _ => {
            graphs.insert(batch.graph.unit(), push);
            drop(graphs);
            tokio::spawn(deliver(engine.clone(), engine.working(), batch));
        }
    }
}

async fn deliver(engine: Arc<Engine>, _working: Working, batch: Batch) {
    let (incarnation, first, last) = batch.range();
    let Batch {
        graph,
        sink,
        events,
    } = batch;
    let unit = graph.unit();
    let id = webhook::batch_id(&graph.namespace, &graph.id, incarnation, first, last);
    let result = send(&engine, &graph, &sink, id, &events).await;
    let next = match lock(&engine.pushes.graphs).entry(unit.clone()) {
        Entry::Occupied(mut push) => {
            let next = push.get_mut().next.take();
            if result.is_ok() || next.is_some() {
                push.remove();
            } else {
                push.get_mut().failed_at = Some(Instant::now());
            }
            next
        }
        Entry::Vacant(_) => None,
    };
    let event = match result {
        Ok(()) => Event::FeedAcked {
            incarnation,
            seq: last,
        },
        Err(reason) => {
            let labels = [
                ("namespace", graph.namespace.as_str()),
                ("sink", sink.as_str()),
            ];
            engine
                .metrics
                .count("stepwell_push_failures_total", &labels);
            tracing::warn!(
                namespace = labels[0].1,
                sink = labels[1].1,
                graph = graph.id.as_str(),
                reason,
                "events were not accepted; they will be sent again"
            );
            Event::FeedFailed { incarnation }
        }
    };
    if let Some(next) = next {
        // The core has moved on, so it does not wait for the outcome of this push.
        start(&engine, next.graph, next.sink, next.events);
        if matches!(event, Event::FeedFailed { .. }) {
            return;
        }
    }
    engine.post::<Graph>(&unit, event, None);
}

async fn send(
    engine: &Engine,
    graph: &GraphRef,
    sink: &Name,
    id: String,
    events: &[EventRow],
) -> Result<(), String> {
    let access = engine.access();
    let target = access
        .sinks
        .get(&(graph.namespace.clone(), sink.clone()))
        .ok_or("the sink is not configured any more")?;
    let body = response::push(graph, events);
    let turns = engine.pushes.sink(&graph.namespace, sink);
    let turn = async { (turns.acquire().await, engine.pushes.all.acquire().await) };
    let _turn = tokio::time::timeout(TURN, turn)
        .await
        .map_err(|_| "too many events are on their way to sinks")?;
    let timestamp = now() / 1_000;
    let signature = webhook::sign(&target.secrets, &id, timestamp, &body);
    let answer = engine
        .http
        .post(target.url.clone())
        .header("content-type", "application/json")
        .header(webhook::ID_HEADER, id)
        .header(webhook::TIMESTAMP_HEADER, timestamp.to_string())
        .header(webhook::SIGNATURE_HEADER, signature)
        .body(body)
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    let status = answer.status();
    if status.is_success() {
        Ok(())
    } else {
        Err(format!("the sink answered with {status}"))
    }
}
