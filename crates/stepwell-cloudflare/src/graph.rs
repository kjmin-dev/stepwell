//! The object of a graph.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use futures_util::future::{Either, join_all, select};
use js_sys::{JSON, Uint8Array};
use stepwell_core::graph::{Command, Dispatch, Event, Graph, Note, Reply};
use stepwell_core::memory::GraphData;
use stepwell_core::message::GraphRef;
use stepwell_core::model::EventRow;
use stepwell_core::view::{Query, View};
use stepwell_core::{Millis, Name, UnitId, UnitKind};
use stepwell_host::observe::{Observer, graph_note};
use stepwell_host::response::{self, EventKind, Response as Answer};
use stepwell_host::{ApiError, Call, wire};
use stepwell_protocol::webhook;
use worker::{
    BatchMessageBuilder, Delay, DurableObject, Env, Fetch, Headers, Method, QueueContentType,
    RawMessageBuilder, Request, RequestInit, RequestRedirect, Response, State, durable_object,
    wasm_bindgen,
};

use crate::call::{Message, call_catalog, call_unit, catalog_of, now};
use crate::catalog::{Entered, encode};
use crate::config::Destination;
use crate::observe::Workers;
use crate::unit::{Host, Hosted};

/// How often a waiting request looks for events.
const POLL: Duration = Duration::from_millis(250);
/// Pushes in a row that one request makes. Each push through a service binding is an invocation
/// of a Worker, and one request can cause 32 of them. The application may call the engine while it
/// handles a push, which is one more. The next push begins in an alarm, which counts anew.
const PUSHES: u32 = 12;
/// Time limit of a request to a sink.
const PUSH: Duration = Duration::from_secs(30);

/// A graph.
#[durable_object]
pub struct GraphUnit(Rc<Host<Graph>>);

impl DurableObject for GraphUnit {
    fn new(state: State, env: Env) -> Self {
        Self(Host::new(state, env))
    }

    async fn fetch(&self, request: Request) -> worker::Result<Response> {
        self.0.on_fetch(request).await
    }

    async fn alarm(&self) -> worker::Result<Response> {
        self.0.on_alarm().await
    }
}

fn view(host: &Host<Graph>, query: &Query) -> Result<View, ApiError> {
    let found = host.read(|database| stepwell_sqlite::view(database, query))?;
    Ok(found.unwrap_or_else(|| GraphData::default().view(query)))
}

impl Hosted for Graph {
    const KIND: UnitKind = UnitKind::Graph;

    fn timer() -> Event {
        Event::Timer
    }

    async fn answer(
        host: &Rc<Host<Self>>,
        id: &UnitId,
        call: Call,
        announced_at: Millis,
    ) -> Result<Answer, ApiError> {
        match call {
            Call::Graph { event, .. } => {
                let kind = EventKind::from(&event);
                let owner = match &event {
                    Event::Submit(submission) => Some(submission.owner.clone()),
                    _ => None,
                };
                let reply = host.handle(id, event).await?;
                if let (Some(owner), Reply::Applied { incarnation, .. }) = (owner, &reply) {
                    let entry = Entered {
                        incarnation: *incarnation,
                        announced_at,
                        owner: Some(owner),
                    };
                    enter(host, id, &entry).await;
                }
                response::reply(&id.name, &kind, reply)
            }
            Call::Read { query, wait_ms, .. } => {
                let end = now() + wait_ms;
                loop {
                    let view = view(host, &query)?;
                    let is_empty = matches!(&view, View::Events(_, events) if events.is_empty());
                    if !is_empty || now() >= end {
                        return response::view(&id.name, &query, &view);
                    }
                    Delay::from(POLL).await;
                }
            }
            _ => Err(ApiError::not_found("endpoint")),
        }
    }

    async fn receive(
        host: &Rc<Host<Self>>,
        namespace: Name,
        path: &str,
        body: &[u8],
    ) -> Result<Answer, ApiError> {
        if path != "grant" {
            return Err(ApiError::not_found("endpoint"));
        }
        let grant =
            wire::decode_grant(body).map_err(|error| ApiError::invalid(error.to_string()))?;
        let id = UnitId::graph(namespace, grant.graph.id.clone());
        host.handle(&id, Event::Grant(grant)).await?;
        Ok(Answer::empty(204))
    }

    async fn finish(
        host: Rc<Host<Self>>,
        id: UnitId,
        notes: Vec<Note>,
        commands: Vec<Command>,
        pushes: u32,
    ) {
        let observer = Workers::new(&host.env);
        let mut gone = None;
        for note in notes {
            match note {
                Note::Deleting { incarnation } => gone = Some(("hide", incarnation)),
                Note::Deleted { incarnation } => gone = Some(("remove", incarnation)),
                _ => {}
            }
            graph_note(&observer, &id, &note);
        }
        drop(observer);
        let Ok(config) = host.config().cloned() else {
            return;
        };
        let mut dispatches = Vec::new();
        let mut running = Vec::new();
        for command in commands {
            match command {
                Command::SendReport(report) => {
                    let pool = UnitId::pool(id.namespace.clone(), report.pool.clone());
                    running.push((pool, "report", wire::encode_report(&report)));
                }
                Command::SendGone(gone) => {
                    let pool = UnitId::pool(id.namespace.clone(), gone.pool.clone());
                    running.push((pool, "gone", wire::encode_gone(&gone)));
                }
                Command::Dispatch(dispatch) => dispatches.push(dispatch),
                // A queue cannot take a message back. The start of the attempt is refused.
                Command::Undispatch { .. } => {}
                Command::PushEvents {
                    graph,
                    sink,
                    events,
                } => {
                    if pushes < PUSHES {
                        host.spawn(push(host.clone(), graph, sink, events, pushes + 1));
                    } else {
                        let push = push(host.clone(), graph, sink, events, 1);
                        // If this fails, the core sends the events again later.
                        let _ = host.run_in_alarm(push).await;
                    }
                }
            }
        }
        let calls = running.into_iter().map(|(pool, path, body)| {
            let message = Message::internal(path, &pool.namespace, body);
            let (host, config) = (&host, &config);
            // If this fails, the core sends the message again later.
            async move {
                call_unit(&host.env, config, &pool, &message)
                    .await
                    .map(drop)
            }
        });
        let offered = dispatch(&host, dispatches);
        let (_, ()) = futures_util::join!(join_all(calls), offered);
        if let Some((path, incarnation)) = gone {
            let entered = Entered {
                incarnation,
                announced_at: 0,
                owner: None,
            };
            let message = Message::internal(path, &id.namespace, encode(&id, &entered));
            let _ = call_catalog(&host.env, &config, catalog_of(&id), &message).await;
        }
    }
}

/// Stores the incarnation in the catalog. If this fails, the entry that the Worker has written
/// before the submission stays.
async fn enter(host: &Host<Graph>, id: &UnitId, entry: &Entered) {
    let Ok(config) = host.config() else { return };
    let message = Message::internal("enter", &id.namespace, encode(id, entry));
    let _ = call_catalog(&host.env, config, catalog_of(id), &message).await;
}

/// Sends attempts to the queues of their routes.
async fn dispatch(host: &Host<Graph>, dispatches: Vec<Dispatch>) {
    let Ok(config) = host.config() else { return };
    let mut routes: BTreeMap<(Name, Name), Vec<Dispatch>> = BTreeMap::new();
    for dispatch in dispatches {
        let route = (dispatch.graph.namespace.clone(), dispatch.route.clone());
        routes.entry(route).or_default().push(dispatch);
    }
    // One queue accepts up to 100 messages at once.
    let parts = routes
        .iter()
        .flat_map(|(route, all)| all.chunks(100).map(move |part| (route, part)));
    for (route, part) in parts {
        let result = async {
            let binding = config
                .routes
                .get(route)
                .ok_or("the route is not configured")?;
            let queue = host.env.queue(binding).map_err(|error| error.to_string())?;
            let mut batch = BatchMessageBuilder::new();
            for message in part {
                let Some(message) = config.keys.message(message) else {
                    continue;
                };
                let text = serde_json::to_string(&message).map_err(|error| error.to_string())?;
                let value = JSON::parse(&text).map_err(|_| "JSON cannot be parsed")?;
                batch = batch.message(
                    RawMessageBuilder::new(value).build_with_content_type(QueueContentType::Json),
                );
            }
            queue
                .send_raw_batch(batch.build())
                .await
                .map_err(|error| error.to_string())
        };
        if let Err(error) = result.await {
            // The core offers attempts again that nobody starts.
            worker::console_error!("attempts for the route {} were not sent: {error}", route.1);
        }
    }
}

/// Sends events to a sink. `pushes` is the number of pushes in this request, including this one.
async fn push(
    host: Rc<Host<Graph>>,
    graph: GraphRef,
    sink: Name,
    events: Vec<EventRow>,
    pushes: u32,
) {
    let (Some(first), Some(last)) = (events.first(), events.last()) else {
        return;
    };
    let (seq, incarnation) = (last.seq, graph.incarnation);
    let batch = webhook::batch_id(&graph.namespace, &graph.id, incarnation, first.seq, seq);
    let id = graph.unit();
    let event = match send(&host, &graph, &sink, &batch, &events).await {
        Ok(()) => Event::FeedAcked { incarnation, seq },
        Err(reason) => {
            worker::console_warn!("events of {id} were not accepted by {sink}: {reason}");
            let labels = [
                ("namespace", graph.namespace.as_str()),
                ("sink", sink.as_str()),
            ];
            Workers::new(&host.env).count("stepwell_push_failures_total", &labels);
            Event::FeedFailed { incarnation }
        }
    };
    // If this fails, the core sends the events again later.
    let _ = host.handle_after(&id, event, pushes).await;
}

async fn send(
    host: &Host<Graph>,
    graph: &GraphRef,
    sink: &Name,
    batch: &str,
    events: &[EventRow],
) -> Result<(), String> {
    let config = host.config().map_err(|error| error.message)?;
    let target = config.sinks.get(&(graph.namespace.clone(), sink.clone()));
    let target = target.ok_or("the sink is not configured any more")?;
    let body = response::push(graph, events);
    let timestamp = now() / 1_000;
    let text = |error: worker::Error| error.to_string();
    let headers = Headers::new();
    headers
        .set("content-type", "application/json")
        .map_err(text)?;
    headers.set(webhook::ID_HEADER, batch).map_err(text)?;
    headers
        .set(webhook::TIMESTAMP_HEADER, &timestamp.to_string())
        .map_err(text)?;
    if !target.secrets.is_empty() {
        let signature = webhook::sign(&target.secrets, batch, timestamp, &body);
        headers
            .set(webhook::SIGNATURE_HEADER, &signature)
            .map_err(text)?;
    }
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_headers(headers)
        .with_redirect(RequestRedirect::Manual)
        .with_body(Some(Uint8Array::from(body.as_slice()).into()));
    let request = async {
        match &target.destination {
            Destination::Service(binding, path) => {
                let service = host.env.service(binding)?;
                service
                    .fetch(format!("https://sink{path}"), Some(init))
                    .await
            }
            Destination::Url(url) => {
                Fetch::Request(Request::new_with_init(url, &init)?)
                    .send()
                    .await
            }
        }
    };
    let answer = match select(std::pin::pin!(request), Delay::from(PUSH)).await {
        Either::Left((answer, _)) => answer.map_err(text)?,
        Either::Right(_) => return Err("the sink did not answer in time".into()),
    };
    match answer.status_code() {
        200..=299 => Ok(()),
        status => Err(format!("the sink answered with {status}")),
    }
}
