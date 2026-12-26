//! What the objects of graphs and pools have in common.

use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;

use serde::{Deserialize, Serialize};
use stepwell_core::memory::Committed;
use stepwell_core::{Context, Millis, Name, UnitId, UnitKind};
use stepwell_host::observe::Observer;
use stepwell_host::response::Response as Answer;
use stepwell_host::{ApiError, Call, Endpoint};
use stepwell_protocol::{ErrorCode, RUN_TOKEN_HEADER};
use stepwell_sqlite::schema::{self, Kind};
use stepwell_sqlite::{Stored, deleting, identity, incarnation, transact, transact_absent};
use worker::durable::ScheduledTime;
use worker::{Env, Request, Response, State};

use crate::call::{ANNOUNCED, NAMESPACE, now, respond};
use crate::config::Config;
use crate::database::Database;
use crate::observe::Workers;

/// Time after which the alarm runs again if it has failed.
const RETRY: Millis = 60_000;
/// Time after which an alarm that should have run is lost. The runtime can delay one by a minute,
/// and it repeats a failed one for about two minutes.
const OVERDUE: Millis = 150_000;

/// What a sweep learns about a graph or pool.
#[derive(Debug, Serialize, Deserialize)]
pub struct Woken {
    pub exists: bool,
    /// Nothing for a pool, or for a graph that is being deleted.
    pub incarnation: Option<Millis>,
    /// The incarnation of a graph that is being deleted.
    #[serde(default)]
    pub deleting: Option<Millis>,
    pub wake_at: Option<Millis>,
}

/// A state machine that lives in an object.
pub trait Hosted: Stored {
    /// Graph or pool.
    const KIND: UnitKind;

    /// The event of a timer.
    fn timer() -> Self::Event;

    /// Handles what happened and carries out the commands, after the reply was sent. `pushes` is
    /// the number of pushes of events that this request has made before.
    fn finish(
        host: Rc<Host<Self>>,
        id: UnitId,
        notes: Vec<Self::Note>,
        commands: Vec<Self::Command>,
        pushes: u32,
    ) -> impl Future<Output = ()>;

    /// Answers a request that belongs to this graph or pool. If it is a submission, the Worker has
    /// announced it to the catalog at the given time.
    fn answer(
        host: &Rc<Host<Self>>,
        id: &UnitId,
        call: Call,
        announced_at: Millis,
    ) -> impl Future<Output = Result<Answer, ApiError>>;

    /// Answers a message of another object.
    fn receive(
        host: &Rc<Host<Self>>,
        namespace: Name,
        path: &str,
        body: &[u8],
    ) -> impl Future<Output = Result<Answer, ApiError>>;
}

/// The object of a graph or pool.
pub struct Host<U> {
    state: State,
    pub env: Env,
    pub config: Result<Rc<Config>, String>,
    /// Whether the database has the current schema.
    is_open: Cell<bool>,
    /// The time of the alarm, if this instance knows it.
    alarm: Cell<Option<Millis>>,
    /// Work that the next alarm begins. If this instance ends before, the timer repeats it.
    later: RefCell<Option<Pin<Box<dyn Future<Output = ()>>>>>,
    unit: PhantomData<U>,
}

/// Whether an alarm runs early enough for this time. One that is long overdue may never run.
fn is_covered(alarm: Option<Millis>, at: Millis, now: Millis) -> bool {
    alarm.is_some_and(|alarm| alarm <= at && now - alarm < OVERDUE)
}

fn internal(error: impl std::fmt::Display) -> ApiError {
    worker::console_error!("the object has failed: {error}");
    ApiError::new(
        ErrorCode::Internal,
        "storage has failed; the log contains the reason",
    )
}

impl<U: Hosted> Host<U> {
    pub fn new(state: State, env: Env) -> Rc<Self> {
        let config = Config::get(&env);
        Rc::new(Self {
            state,
            env,
            config,
            is_open: Cell::new(false),
            alarm: Cell::new(None),
            later: RefCell::new(None),
            unit: PhantomData,
        })
    }

    /// Runs a future after the reply.
    pub fn spawn(&self, future: impl Future<Output = ()> + 'static) {
        self.state.wait_until(future);
    }

    /// Runs a future in an alarm, which is a request of its own.
    pub async fn run_in_alarm(
        &self,
        future: impl Future<Output = ()> + 'static,
    ) -> Result<(), ApiError> {
        self.later.replace(Some(Box::pin(future)));
        self.set_alarm(now()).await
    }

    pub fn config(&self) -> Result<&Rc<Config>, ApiError> {
        self.config.as_ref().map_err(internal)
    }

    fn database(&self) -> Database {
        Database(self.state.storage().sql())
    }

    /// Prepares the database. Without `create`, an object that was never used stays empty.
    fn open(&self, create: bool) -> Result<bool, ApiError> {
        if self.is_open.get() {
            return Ok(true);
        }
        let database = self.database();
        let sql = "SELECT count(*) AS n FROM sqlite_master WHERE name = 'meta'";
        let mut exists = false;
        stepwell_sqlite::Connection::query(&database, sql, &[], &mut |row| {
            exists = row.int(0).unwrap_or(0) > 0;
        })
        .map_err(internal)?;
        if !exists && !create {
            return Ok(false);
        }
        let kind = match U::KIND {
            UnitKind::Graph => Kind::Graph,
            UnitKind::Pool => Kind::Pool,
        };
        let opened = self.state.storage().transaction_sync(|| {
            schema::open(&database, kind)
                .map_err(|error| worker::Error::RustError(error.to_string()))
        });
        opened.map_err(internal)?;
        self.is_open.set(true);
        Ok(true)
    }

    /// Reads from the database. Returns nothing if the object was never used.
    pub fn read<T>(
        &self,
        read: impl FnOnce(&Database) -> Result<T, stepwell_sqlite::Error<worker::Error>>,
    ) -> Result<Option<T>, ApiError> {
        if !self.open(false)? {
            return Ok(None);
        }
        read(&self.database()).map(Some).map_err(internal)
    }

    /// Handles an event in one transaction and sets the alarm.
    async fn run(&self, id: &UnitId, event: U::Event) -> Result<Committed<U>, ApiError> {
        let token_key = self.config()?.keys.current();
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "it is random"
        )]
        let random = (js_sys::Math::random() * 9_007_199_254_740_992.0) as u64;
        let context = Context::new(now(), random.wrapping_mul(0x9e37_79b9_7f4a_7c15), token_key);
        let events = vec![event];
        if !self.open(U::creates(&events))? {
            return Ok(transact_absent(id.clone(), events, context));
        }
        let database = self.database();
        let committed = self.state.storage().transaction_sync(|| {
            transact::<U, _>(&database, id.clone(), events, context)
                .map_err(|error| worker::Error::RustError(error.to_string()))
        });
        let committed = committed.map_err(internal)?;
        if committed.wake_at.is_none() && identity(&database, U::KIND).map_err(internal)?.is_none()
        {
            // The graph was deleted, or a submission was refused. An empty object costs nothing.
            self.is_open.set(false);
            self.alarm.set(None);
            let storage = self.state.storage();
            storage.delete_alarm().await.map_err(internal)?;
            storage.delete_all().await.map_err(internal)?;
        } else if let Some(at) = committed.wake_at {
            self.set_alarm(at).await?;
        }
        Ok(committed)
    }

    /// Makes sure that the alarm runs at this time or earlier. An alarm that is too early does no
    /// harm, and leaving it alone saves a write for every heartbeat. A lost alarm is replaced, even
    /// if the storage still has its time.
    async fn set_alarm(&self, at: Millis) -> Result<(), ApiError> {
        if self.alarm.get().is_none() {
            // An object that was idle for some seconds has forgotten it, and heartbeats are rare.
            // While an alarm runs, there is none.
            let stored = self.state.storage().get_alarm().await;
            self.alarm.set(stored.map_err(internal)?);
        }
        if is_covered(self.alarm.get(), at, now()) {
            return Ok(());
        }
        #[allow(clippy::cast_precision_loss, reason = "a time is far below the limit")]
        let date = js_sys::Date::new(&(at as f64).into());
        self.state
            .storage()
            .set_alarm(ScheduledTime::new(date))
            .await
            .map_err(internal)?;
        self.alarm.set(Some(at));
        Ok(())
    }

    /// Handles an event. Commands run after the reply.
    pub async fn handle(
        self: &Rc<Self>,
        id: &UnitId,
        event: U::Event,
    ) -> Result<U::Reply, ApiError> {
        self.handle_after(id, event, 0).await
    }

    /// Handles an event of a request that has already made some pushes of events.
    pub async fn handle_after(
        self: &Rc<Self>,
        id: &UnitId,
        event: U::Event,
        pushes: u32,
    ) -> Result<U::Reply, ApiError> {
        let Committed {
            commands,
            mut replies,
            notes,
            ..
        } = self.run(id, event).await?;
        if !commands.is_empty() || !notes.is_empty() {
            let finish = U::finish(self.clone(), id.clone(), notes, commands, pushes);
            self.state.wait_until(finish);
        }
        replies
            .pop()
            .ok_or_else(|| internal("an event has no reply"))
    }

    /// Runs the alarm.
    pub async fn on_alarm(self: &Rc<Self>) -> worker::Result<Response> {
        self.alarm.set(None);
        if let Some(future) = self.later.take() {
            self.state.wait_until(future);
        }
        let result = async {
            if let Some(id) = self.read(|db| identity(db, U::KIND))?.flatten() {
                self.handle(&id, U::timer()).await?;
            }
            Ok::<_, ApiError>(())
        };
        if result.await.is_err() {
            // The runtime gives up after some failures, so this does not report one.
            self.set_alarm(now() + RETRY)
                .await
                .map_err(|error| worker::Error::RustError(error.message))?;
        }
        Response::empty()
    }

    /// Wakes the graph or pool if its alarm was lost.
    async fn on_sweep(self: &Rc<Self>) -> Result<Answer, ApiError> {
        let id = self.read(|db| identity(db, U::KIND))?.flatten();
        let mut woken = Woken {
            exists: id.is_some(),
            incarnation: None,
            deleting: None,
            wake_at: None,
        };
        if let Some(id) = id {
            let wake_at = || self.read(|db| U::wake_at(db)).map(Option::flatten);
            woken.wake_at = wake_at()?;
            if U::KIND == UnitKind::Graph {
                woken.deleting = self.read(deleting)?.flatten();
                if woken.deleting.is_none() {
                    woken.incarnation = self.read(incarnation)?.flatten();
                }
            }
            if woken
                .wake_at
                .is_some_and(|at| at < now() - stepwell_sqlite::catalog::GRACE)
            {
                worker::console_warn!("the sweep found a unit that was not woken: {id}");
                let label = if U::KIND == UnitKind::Graph {
                    "graph"
                } else {
                    "pool"
                };
                Workers::new(&self.env).count("stepwell_sweep_repairs_total", &[("unit", label)]);
                self.handle(&id, U::timer()).await?;
                woken.wake_at = wake_at()?;
            }
            if let Some(at) = woken.wake_at {
                self.set_alarm(at).await?;
            }
        }
        Ok(Answer::json(200, &woken))
    }

    async fn on_request(self: &Rc<Self>, mut request: Request) -> Result<Answer, ApiError> {
        let url = request.url().map_err(internal)?;
        let header = |name: &str| request.headers().get(name).ok().flatten();
        let namespace = header(NAMESPACE).and_then(|text| Name::new(&text).ok());
        let namespace = namespace.ok_or_else(|| internal("a request has no namespace"))?;
        let run_token = header(RUN_TOKEN_HEADER);
        let announced_at = header(ANNOUNCED).and_then(|text| text.parse().ok());
        let announced_at = announced_at.unwrap_or(0);
        let body = request.bytes().await.map_err(internal)?;
        if let Some(path) = url.path().strip_prefix("/internal/") {
            return match path {
                "wake" => self.on_sweep().await,
                path => U::receive(self, namespace, path, &body).await,
            };
        }
        let method = request.method();
        let (endpoint, _) = Endpoint::parse(method.as_ref(), url.path())?;
        let keys = &self.config()?.keys;
        let (query, token) = (url.query(), run_token.as_deref());
        let call = Call::new(endpoint, &namespace, query, token, &body, now(), keys)?;
        drop(body);
        let stepwell_host::Target::Unit(id) = call.target(&namespace) else {
            return Err(internal("a request has reached the wrong object"));
        };
        U::answer(self, &id, call, announced_at).await
    }

    pub async fn on_fetch(self: &Rc<Self>, request: Request) -> worker::Result<Response> {
        respond(self.on_request(request).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_alarm_is_replaced() {
        let now = 1_000_000;
        // There is none, or it comes too late.
        assert!(!is_covered(None, now + 5, now));
        assert!(!is_covered(Some(now + 10), now + 5, now));
        // It comes in time, or it is about to run.
        assert!(is_covered(Some(now + 5), now + 5, now));
        assert!(is_covered(Some(now - 60_000), now + 5, now));
        // The sweep looks for units whose alarm is late by this time, so it always sets a new one.
        let late = stepwell_sqlite::catalog::GRACE;
        assert!(!is_covered(Some(now - late), now + 5, now));
        assert!(!is_covered(Some(now - late), now - late, now));
    }
}
