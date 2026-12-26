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

use crate::engine::{Engine, Working, lock};
use crate::storage::{Storage, system_time};
use crate::turns::{Refused, Turns};

/// How long a push waits for its turn. Together with the time limit of a request, this has to be
/// shorter than the time after which the core repeats a push, because another instance may do that.
const TURN: Duration = Duration::from_secs(20);
/// How many times as long a push waits if there is only one instance.
const TURNS: u32 = 45;
/// How long pushes may continue after the server has started to stop. They are repeated later.
const GRACE: Duration = Duration::from_secs(2);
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
    turns: Arc<Turns>,
    graphs: Mutex<HashMap<UnitId, Push>>,
    forgotten_at: Mutex<Instant>,
}

impl Default for Pushes {
    fn default() -> Self {
        Self {
            turns: Arc::default(),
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

    /// Replaces events that have waited for their turn by those that the core has pushed later.
    fn renew(&self, batch: &mut Batch) {
        let mut graphs = lock(&self.graphs);
        let Some(push) = graphs.get_mut(&batch.graph.unit()) else {
            return;
        };
        if let Some(next) = push.next.take_if(|next| next.sink == batch.sink) {
            push.range = next.range();
            if let Some(first) = next.events.first() {
                push.recorded_at = first.recorded_at;
            }
            *batch = next;
        }
    }

    /// Forgets pushes that have failed here and were probably repeated by another instance.
    fn forget(&self) {
        let is_recent = |push: &mut Push| push.failed_at.is_none_or(|at| at.elapsed() < REMEMBER);
        lock(&self.graphs).retain(|_, push| is_recent(push));
        *lock(&self.forgotten_at) = Instant::now();
    }
}

/// Why events were not delivered.
enum Failure {
    /// The sink did not accept them.
    Sink(String),
    /// They were not sent, because other pushes were on their way.
    NoTurn(Refused),
    /// They were not sent, or nobody waits for the answer, because the server stops.
    Stopping,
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

async fn deliver(engine: Arc<Engine>, _working: Working, mut batch: Batch) {
    let result = tokio::select! {
        result = send(&engine, &mut batch) => result,
        () = engine.stopped_for(GRACE) => Err(Failure::Stopping),
    };
    let (incarnation, _, last) = batch.range();
    let Batch { graph, sink, .. } = batch;
    let unit = graph.unit();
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
    let failed = Event::FeedFailed { incarnation };
    let event = match result {
        Ok(()) => Some(Event::FeedAcked {
            incarnation,
            seq: last,
        }),
        // The sink may be fine, so the graph is not told to wait longer and longer. The core
        // repeats a push without an outcome.
        Err(Failure::NoTurn(Refused::TooMany)) => None,
        Err(Failure::NoTurn(Refused::SinkIsFailing) | Failure::Stopping) => Some(failed),
        Err(Failure::Sink(reason)) => {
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
            Some(failed)
        }
    };
    if let Some(next) = next {
        // The core has moved on, so it does not wait for the outcome of this push.
        start(&engine, next.graph, next.sink, next.events);
        if matches!(event, Some(Event::FeedFailed { .. })) {
            return;
        }
    }
    if let Some(event) = event {
        engine.post::<Graph>(&unit, event, None);
    }
}

async fn send(engine: &Engine, batch: &mut Batch) -> Result<(), Failure> {
    let key = (batch.graph.namespace.clone(), batch.sink.clone());
    let times = match engine.storage {
        Storage::Sqlite(_) => TURNS,
        Storage::Shared(_) => 1,
    };
    let turn = engine.pushes.turns.wait(&key, TURN, times).await;
    let turn = turn.map_err(Failure::NoTurn)?;
    engine.pushes.renew(batch);
    let (incarnation, first, last) = batch.range();
    let graph = &batch.graph;
    let id = webhook::batch_id(&graph.namespace, &graph.id, incarnation, first, last);
    let result = request(engine, &key, id, response::push(graph, &batch.events)).await;
    turn.end(result.is_ok());
    result.map_err(Failure::Sink)
}

async fn request(
    engine: &Engine,
    sink: &(Name, Name),
    id: String,
    body: Vec<u8>,
) -> Result<(), String> {
    let access = engine.access();
    let target = access
        .sinks
        .get(sink)
        .ok_or("the sink is not configured any more")?;
    // The application compares this with its own clock.
    let timestamp = system_time() / 1_000;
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
