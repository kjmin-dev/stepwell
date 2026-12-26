//! An engine in memory, for tests of graphs, handlers and event processing.
//!
//! ```
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use stepwell::testing::Engine;
//! use stepwell::{Executor, Graph, Pool, Success, Task, TaskState};
//!
//! let engine = Engine::new().pool("render-api", &Pool::new("workers", 2)).sink("app");
//! let executor = Executor::new(engine.client(), "workers")
//!     .handle_fn("render", async |_| Success::json("page.png"));
//!
//! let graph = Graph::new("user-42").sink("app").task(Task::new("page", "render", "render-api"));
//! engine.client().submit("book", &graph).await?;
//! engine.run_until_settled(&executor).await;
//!
//! assert_eq!(engine.state("book", "page"), Some(TaskState::Succeeded));
//! assert_eq!(engine.delivered().len(), 1);
//! # Ok(()) }
//! ```
//!
//! The clock stands still while handlers run. When nothing is left to do now, it jumps to the
//! next timer, so a test never waits for retries. A test that is about time moves the clock with
//! [`Engine::advance`].

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use stepwell_core::graph::{self, Dispatch};
use stepwell_core::memory::{GraphData, Memory};
use stepwell_core::model::GraphState;
use stepwell_core::pool::{self, Settings};
use stepwell_core::view::View;
use stepwell_core::{Context, Millis, Name, UnitId, UnitKind};
use stepwell_host::response::{self, EventKind};
use stepwell_host::{ApiError, Call, Endpoint, Keys, PoolCall, new_key};
use stepwell_protocol::{Claimed, ErrorCode, EventBatch, GraphEntry, RUN_TOKEN_HEADER, TaskState};

use crate::graph::millis;
use crate::{Client, Executor, Pool, Processed, Request, Response, Transport, TransportError};

const NAMESPACE: &str = "test";
/// 2026-01-01.
const START: Millis = 1_767_225_600_000;

struct State {
    memory: Memory,
    keys: Keys,
    now: Millis,
    random: u64,
    timers: BTreeMap<UnitId, Millis>,
    offers: VecDeque<Dispatch>,
    sinks: BTreeSet<Name>,
    delivered: Vec<EventBatch>,
    is_reachable: bool,
    /// Everything that waits for the clock or for new events.
    wakers: Vec<Waker>,
}

enum Input {
    Graph(UnitId, graph::Event),
    Pool(UnitId, pool::Event),
}

/// An engine in memory. Cloning it gives another handle to the same engine.
#[derive(Clone)]
pub struct Engine(Arc<Mutex<State>>);

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Engine")
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

fn name(text: &str) -> Name {
    Name::new(text).unwrap_or_else(|error| panic!("{text:?} is not a valid name: {error}"))
}

impl State {
    fn graph(&self, id: &str) -> Option<&GraphData> {
        let id = Name::new(id).ok()?;
        self.memory
            .graphs
            .get(&UnitId::graph(name(NAMESPACE), id))
            .map(|data| &**data)
    }

    /// Runs an event and everything that follows from it now.
    fn run(&mut self, input: Input) -> (Option<graph::Reply>, Option<pool::Reply>) {
        let mut replies = (None, None);
        let mut is_first = true;
        let mut inputs = VecDeque::from([input]);
        while let Some(input) = inputs.pop_front() {
            self.random = self
                .random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let context = Context::new(self.now, self.random, self.keys.current());
            let (id, wake_at) = match input {
                Input::Graph(id, event) => {
                    let mut done = self.memory.graph(&id, vec![event], context);
                    if is_first {
                        replies.0 = done.replies.pop();
                    }
                    for command in done.commands {
                        self.graph_command(&id, command, &mut inputs);
                    }
                    (id, done.wake_at)
                }
                Input::Pool(id, event) => {
                    let mut done = self.memory.pool(&id, vec![event], context);
                    if is_first {
                        replies.1 = done.replies.pop();
                    }
                    for pool::Command::SendGrant(grant) in done.commands {
                        inputs.push_back(Input::Graph(
                            grant.graph.unit(),
                            graph::Event::Grant(grant),
                        ));
                    }
                    (id, done.wake_at)
                }
            };
            is_first = false;
            match wake_at {
                Some(at) => self.timers.insert(id, at),
                None => self.timers.remove(&id),
            };
        }
        self.wakers.drain(..).for_each(Waker::wake);
        replies
    }

    fn graph_command(
        &mut self,
        id: &UnitId,
        command: graph::Command,
        inputs: &mut VecDeque<Input>,
    ) {
        let pool = |id: &Name| UnitId::pool(name(NAMESPACE), id.clone());
        match command {
            graph::Command::SendReport(report) => {
                inputs.push_back(Input::Pool(pool(&report.pool), pool::Event::Report(report)));
            }
            graph::Command::SendGone(gone) => {
                inputs.push_back(Input::Pool(pool(&gone.pool), pool::Event::Gone(gone)));
            }
            graph::Command::Dispatch(dispatch) => self.offers.push_back(dispatch),
            graph::Command::Undispatch { attempt, .. } => {
                self.offers
                    .retain(|offer| offer.graph.unit() != *id || offer.attempt != attempt);
            }
            graph::Command::PushEvents { graph, events, .. } => {
                let body = response::push(&graph, &events);
                let batch: EventBatch =
                    serde_json::from_slice(&body).expect("events have the form of the protocol");
                if let Some(last) = events.last() {
                    let event = graph::Event::FeedAcked {
                        incarnation: graph.incarnation,
                        seq: last.seq,
                    };
                    inputs.push_back(Input::Graph(graph.unit(), event));
                }
                self.delivered.push(batch);
            }
        }
    }

    /// Runs the next timer if it is due at this time.
    fn run_timer(&mut self, until: Millis) -> bool {
        let next = self.timers.iter().min_by_key(|(_, at)| **at);
        let Some((id, at)) = next.map(|(id, at)| (id.clone(), *at)) else {
            return false;
        };
        if at > until {
            return false;
        }
        self.now = self.now.max(at);
        self.timers.remove(&id);
        self.run(match id.kind {
            UnitKind::Graph => Input::Graph(id, graph::Event::Timer),
            UnitKind::Pool => Input::Pool(id, pool::Event::Timer),
        });
        true
    }

    fn is_active(&self) -> bool {
        let mut graphs = self
            .memory
            .graphs
            .values()
            .filter_map(|data| data.graph.as_ref());
        graphs.any(|graph| graph.state == GraphState::Active)
    }

    /// Answers a request. Nothing means that there is no answer yet.
    #[allow(clippy::too_many_lines, reason = "one arm for each call")]
    fn answer(
        &mut self,
        request: &Request,
        may_wait: bool,
    ) -> Result<Option<response::Response>, ApiError> {
        let (path, query) = match request.path.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (request.path.as_str(), None),
        };
        let (endpoint, _) = Endpoint::parse(request.method, path)?;
        let run_token = request
            .headers
            .iter()
            .find(|(name, _)| *name == RUN_TOKEN_HEADER);
        let run_token = run_token.map(|(_, value)| value.as_str());
        let namespace = name(NAMESPACE);
        let (body, now) = (&request.body, self.now);
        let call = Call::new(
            endpoint, &namespace, query, run_token, body, now, &self.keys,
        )?;
        Ok(Some(match call {
            Call::Graph {
                graph,
                event,
                pools,
            } => {
                for pool in pools {
                    let id = UnitId::pool(namespace.clone(), pool);
                    if !self.memory.pools.contains_key(&id) {
                        let message = format!("the pool {:?} does not exist", id.name);
                        return Err(ApiError::new(ErrorCode::UnknownPool, message));
                    }
                }
                if let graph::Event::Submit(submission) = &event
                    && let Some(sink) = &submission.sink
                    && !self.sinks.contains(sink)
                {
                    let message = format!("the sink {sink:?} is not configured");
                    return Err(ApiError::new(ErrorCode::UnknownSink, message));
                }
                let kind = EventKind::from(&event);
                let id = UnitId::graph(namespace, graph.clone());
                let reply = self
                    .run(Input::Graph(id, event))
                    .0
                    .expect("each event has a reply");
                response::reply(&graph, &kind, reply)?
            }
            Call::Read {
                graph,
                query,
                wait_ms,
            } => {
                let data = self.graph(graph.as_str()).cloned().unwrap_or_default();
                let view = data.view(&query);
                if may_wait
                    && wait_ms > 0
                    && matches!(&view, View::Events(_, events) if events.is_empty())
                {
                    return Ok(None);
                }
                response::view(&graph, &query, &view)?
            }
            Call::Pool(pool, PoolCall::Event(event)) => {
                let input = Input::Pool(UnitId::pool(namespace, pool), event);
                let reply = self.run(input).1.expect("each event has a reply");
                response::pool_reply(reply, self.now)?
            }
            Call::Pool(pool, PoolCall::Read) => {
                let data = self.memory.pools.get(&UnitId::pool(namespace, pool));
                let status = data.and_then(pool::Rows::status);
                let status = status.ok_or_else(|| ApiError::not_found("pool"))?;
                response::pool(&status, self.now)
            }
            Call::ListGraphs { after, limit } => {
                let rows = self
                    .memory
                    .graphs
                    .values()
                    .filter_map(|data| data.graph.as_ref());
                let entries = rows.filter(|row| row.graph_id.as_str() > after.as_str());
                let entries = entries.take(limit as usize).map(|row| GraphEntry {
                    graph: row.graph_id.to_string(),
                    incarnation: row.incarnation,
                    owner: row.owner.to_string(),
                });
                response::graphs(entries.collect(), limit)
            }
            Call::ListPools { after, limit } => {
                let names = self.memory.pools.keys().map(|id| id.name.clone());
                let names = names.filter(|name| name.as_str() > after.as_str());
                response::pools(&names.take(limit as usize).collect::<Vec<_>>(), limit)
            }
            Call::Claim {
                route,
                limit,
                wait_ms,
            } => {
                let attempts = self.claim(route.as_str(), limit);
                if may_wait && attempts.is_empty() && wait_ms > 0 {
                    return Ok(None);
                }
                response::Response::json(200, &Claimed { attempts })
            }
            Call::Info => response::info("testing"),
        }))
    }

    fn claim(&mut self, route: &str, limit: u32) -> Vec<stepwell_protocol::AttemptMessage> {
        let mut attempts = Vec::new();
        let mut others = VecDeque::new();
        for offer in self.offers.drain(..) {
            if attempts.len() < limit as usize && offer.route.as_str() == route {
                attempts.extend(self.keys.message(&offer));
            } else {
                others.push_back(offer);
            }
        }
        self.offers = others;
        attempts
    }
}

impl Engine {
    /// An engine without pools.
    pub fn new() -> Self {
        let key = new_key(&[7; 32]);
        Self(Arc::new(Mutex::new(State {
            memory: Memory::default(),
            keys: Keys::new(1, [("1", key.as_str())]).expect("the key is valid"),
            now: START,
            random: 1,
            timers: BTreeMap::new(),
            offers: VecDeque::new(),
            sinks: BTreeSet::new(),
            delivered: Vec::new(),
            is_reachable: true,
            wakers: Vec::new(),
        })))
    }

    fn state_mut(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a pool, or changes its settings.
    ///
    /// # Panics
    ///
    /// Panics if the name or a setting is invalid.
    #[must_use]
    pub fn pool(self, pool: &str, settings: &Pool) -> Self {
        let reserved = settings.0.reserved.iter();
        let settings = Settings {
            route: name(&settings.0.route),
            capacity: settings.0.capacity,
            max_attempt_ms: settings.0.max_attempt_ms,
            reserved: reserved.map(|part| (part.class, part.slots)).collect(),
            max_per_owner: settings.0.max_per_owner,
            rate: settings.0.rate.map(|rate| pool::Rate {
                slots: rate.slots,
                per_ms: rate.per_ms,
            }),
        };
        let id = UnitId::pool(name(NAMESPACE), name(pool));
        let reply = self
            .state_mut()
            .run(Input::Pool(id, pool::Event::Configure(settings)))
            .1;
        assert!(
            matches!(reply, Some(pool::Reply::Status(_))),
            "the pool is invalid: {reply:?}"
        );
        self
    }

    /// Adds a sink. It accepts all events, which [`Engine::delivered`] returns.
    ///
    /// # Panics
    ///
    /// Panics if the name is invalid.
    #[must_use]
    pub fn sink(self, sink: &str) -> Self {
        self.state_mut().sinks.insert(name(sink));
        self
    }

    /// A client that may do everything.
    pub fn client(&self) -> Client<Local> {
        Client::with_transport(Local(self.clone()), "test").expect("the token is valid")
    }

    /// Runs attempts until no graph is active, or until nothing would happen any more, for
    /// example because a pool is stopped. Returns whether all graphs are settled.
    ///
    /// This takes one executor, or a list with one for each route.
    ///
    /// # Panics
    ///
    /// Panics if no executor works on a route or on a kind of task, because the graph could never
    /// finish.
    pub async fn run_until_settled(&self, executors: impl AsRef<[Executor<Local>]>) -> bool {
        let executors = executors.as_ref();
        let mut running = FuturesUnordered::new();
        loop {
            for executor in executors {
                let claimed = self.state_mut().claim(executor.route(), u32::MAX);
                for message in claimed {
                    running.push(executor.process(message));
                }
            }
            if let Some(processed) = running.next().await {
                assert!(
                    processed != Processed::Unknown,
                    "a task has a kind without a handler"
                );
                continue;
            }
            let mut state = self.state_mut();
            if !state.is_active() {
                // Deliver the last events.
                let now = state.now;
                while state.run_timer(now + 1_000) {}
                return true;
            }
            let waiting = state.offers.front().map(|offer| offer.route.clone());
            assert!(
                waiting.is_none(),
                "no executor works on the route {waiting:?}"
            );
            if !state.run_timer(Millis::MAX) {
                return false;
            }
        }
    }

    /// Moves the clock and runs all timers on the way.
    pub fn advance(&self, time: Duration) {
        let mut state = self.state_mut();
        let until = state.now + millis(time);
        while state.run_timer(until) {}
        state.now = until;
        state.wakers.drain(..).for_each(Waker::wake);
    }

    /// While the engine is not reachable, all requests fail.
    pub fn set_reachable(&self, is_reachable: bool) {
        self.state_mut().is_reachable = is_reachable;
    }

    /// State of a task, for example `succeeded`.
    pub fn state(&self, graph: &str, task: &str) -> Option<TaskState> {
        let state = self.state_mut();
        let task = state.graph(graph)?.task(task)?;
        Some(response::task_state(task.state))
    }

    /// All batches of events that the sinks have received.
    pub fn delivered(&self) -> Vec<EventBatch> {
        self.state_mut().delivered.clone()
    }

    fn elapsed(&self) -> Duration {
        Duration::from_millis(u64::try_from(self.state_mut().now - START).unwrap_or(0))
    }

    /// Waits until the clock shows this time or something else has happened.
    async fn changed(&self) {
        let mut is_registered = false;
        std::future::poll_fn(|context| {
            if is_registered {
                return Poll::Ready(());
            }
            is_registered = true;
            self.state_mut().wakers.push(context.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// Sends requests to an [`Engine`] in the same process.
#[derive(Clone, Debug)]
pub struct Local(Engine);

impl Transport for Local {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let waiting = request.timeout.saturating_sub(Duration::from_secs(30));
        let end = self.elapsed() + waiting;
        loop {
            let answer = {
                let mut state = self.0.state_mut();
                if !state.is_reachable {
                    return Err(TransportError::new("the test has disconnected it"));
                }
                state.answer(&request, true)
            };
            let (status, body) = match answer {
                Ok(Some(response)) => (response.status, response.body),
                Err(error) => (error.status(), error.body()),
                Ok(None) if self.elapsed() < end => {
                    self.0.changed().await;
                    continue;
                }
                Ok(None) => match self.0.state_mut().answer(&request, false) {
                    Ok(response) => response.map_or((200, Vec::new()), |r| (r.status, r.body)),
                    Err(error) => (error.status(), error.body()),
                },
            };
            return Ok(Response {
                status,
                retry_after: None,
                body,
            });
        }
    }

    async fn sleep(&self, duration: Duration) {
        let end = self.elapsed() + duration;
        while self.elapsed() < end {
            self.0.changed().await;
        }
    }

    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

/// Runs a future while the clock moves on, which lets requests of the SDK that are repeated
/// finish at once.
pub async fn with_time<F: Future>(engine: &Engine, future: F) -> F::Output {
    let mut future = pin!(future);
    std::future::poll_fn(|context| {
        let result = future.as_mut().poll(context);
        if result.is_pending() {
            engine.advance(Duration::from_millis(100));
            context.waker().wake_by_ref();
        }
        result
    })
    .await
}
