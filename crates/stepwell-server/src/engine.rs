//! Runs graphs and pools: collects their events, carries out their commands, and wakes them.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use stepwell_core::graph::{self, Dispatch, Graph};
use stepwell_core::memory::Committed;
use stepwell_core::pool::{self, Pool};
use stepwell_core::{Millis, Name, Unit, UnitId, UnitKind};
use stepwell_host::ApiError;
use stepwell_host::observe::{Label, Level, Observer, Record, graph_note, pool_note};
use stepwell_protocol::ErrorCode;
use stepwell_shared::Shared;
use stepwell_sqlite::catalog;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};

use crate::config::{Access, Limits};
use crate::metrics::Metrics;
use crate::offers::Offers;
use crate::push::Pushes;
use crate::storage::sqlite::{Files, Woken};
use crate::storage::{Machine, Storage, StorageError, now};

/// Events of one unit that are handled in one transaction.
const MAX_BATCH: usize = 256;
/// Time after which a unit is woken if its transaction has failed.
const RETRY: Millis = 1_000;
/// Longest time after which a unit is woken if its transactions fail again and again.
const LONGEST_RETRY: Millis = 60_000;
/// Delays in milliseconds after which events are handled again if their transaction has failed and
/// nobody waits for the answer. Afterwards, the core repeats them itself.
const AGAIN: [u64; 4] = [250, 1_000, 4_000, 15_000];
/// Units that the sweep wakes at once.
const SWEEP: u32 = 500;
/// Units that are restored at the same time after a start, while requests are processed.
const RESTORE_PARALLEL: u32 = 16;
/// Time after which a unit that could not be restored is tried again.
const RESTORE_RETRY: Millis = 60_000;
/// How often an instance looks for due timers in a shared database.
const POLL_TIMERS: Duration = Duration::from_millis(500);
/// How often an instance looks for offers in a shared database while executors wait.
const POLL_OFFERS: Duration = Duration::from_millis(200);
/// The same after there were none for some time.
const POLL_OFFERS_IDLE: Duration = Duration::from_secs(1);
/// The time after which there are probably no offers soon.
const BUSY: Duration = Duration::from_secs(10);

type Answer<U> = oneshot::Sender<Result<<U as Unit>::Reply, ApiError>>;

/// Events of a unit that are being handled. If this ends early because of a bug, the unit stays
/// usable: nobody waits forever, the next event starts a new task, and the timer tries again.
struct Handling<U: Handled> {
    engine: Arc<Engine>,
    id: UnitId,
    answers: Vec<Option<Answer<U>>>,
    is_done: bool,
}

impl<U: Handled> Drop for Handling<U> {
    fn drop(&mut self) {
        if self.is_done {
            return;
        }
        let waiting = lock(&U::units(&self.engine).0).remove(&self.id);
        let waiting = waiting.into_iter().flatten().map(|item| item.answer);
        for answer in self.answers.drain(..).chain(waiting).flatten() {
            let error = "the server has failed; the log contains the reason";
            let _ = answer.send(Err(ApiError::new(ErrorCode::Internal, error)));
        }
        if std::thread::panicking() {
            tracing::error!(unit = %self.id, "a bug has interrupted a transaction; trying again");
        }
        self.engine.announce(&self.id);
        self.engine.set_retry(&self.id);
    }
}

struct Item<U: Unit> {
    event: U::Event,
    answer: Option<Answer<U>>,
    /// Failed transactions with this event.
    tries: usize,
}

/// Events that wait for the transaction of their unit. A unit is in the map while a task handles
/// its events, so that at most one transaction of a unit runs at a time.
pub struct Units<U: Unit>(Mutex<HashMap<UnitId, Vec<Item<U>>>>);

impl<U: Unit> Default for Units<U> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

/// Units in the order of their timers, and the time of each unit.
type Times = (BTreeSet<(Millis, UnitId)>, HashMap<UnitId, Millis>);

/// When each unit has to be woken. Used only if timers are not kept in a shared database.
#[derive(Default)]
struct Timers {
    times: Mutex<Times>,
    changed: Notify,
}

/// The engine of this process.
pub struct Engine {
    /// Where graphs and pools are stored.
    pub storage: Storage,
    /// Metrics of this process.
    pub metrics: Metrics,
    /// Attempts that wait for an executor.
    pub offers: Offers,
    /// Requests that are processed.
    pub requests: Semaphore,
    /// Requests that wait for attempts or events.
    pub waiting: Semaphore,
    /// Memory for large bodies in KiB.
    pub bodies: Arc<Semaphore>,
    pub(crate) http: reqwest::Client,
    /// Events that are on their way to sinks.
    pub(crate) pushes: Pushes,
    access: RwLock<Arc<Access>>,
    graphs: Units<Graph>,
    pools: Units<Pool>,
    timers: Timers,
    /// Units whose timers and offers were not read since the start. A unit is restored by the task
    /// that handles its events, before the first one.
    unrestored: Mutex<HashSet<UnitId>>,
    known_pools: Mutex<HashSet<UnitId>>,
    watchers: Mutex<HashMap<UnitId, Arc<Notify>>>,
    /// Units in SQLite files whose last transactions have failed, and how many.
    failing: Mutex<HashMap<UnitId, u32>>,
    active: AtomicUsize,
    idle: Notify,
    is_ready: AtomicBool,
    /// When the engine has started to stop.
    stop: watch::Sender<Option<tokio::time::Instant>>,
    /// Lets the next transaction panic.
    #[cfg(test)]
    panics: AtomicBool,
    /// The next transactions of these units fail.
    #[cfg(test)]
    failures: Mutex<HashMap<UnitId, u32>>,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl From<StorageError> for ApiError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Busy => Self::new(ErrorCode::Overloaded, error.to_string()),
            StorageError::Outdated(message) => Self::new(ErrorCode::EngineOutdated, message),
            StorageError::InUse(message) | StorageError::Failed(message) => {
                tracing::error!(error = %message, "storage has failed");
                Self::new(
                    ErrorCode::Internal,
                    "storage has failed; the log contains the reason",
                )
            }
        }
    }
}

/// How the engine handles each kind of state machine.
pub trait Handled: Machine<Event: PartialEq> {
    /// Label for metrics.
    const LABEL: &'static str;
    /// The event of a timer.
    fn timer() -> Self::Event;
    /// The event after a start if events of this incarnation were being pushed. Nobody else can be
    /// sending them.
    fn interrupted(incarnation: Millis) -> Option<Self::Event>;
    /// The events that take the place of one whose transaction has failed. If it was stored
    /// nevertheless, its commands were lost.
    fn again(event: Self::Event) -> Vec<Self::Event> {
        vec![event]
    }
    /// Waiting events of this kind.
    fn units(engine: &Engine) -> &Units<Self>;
    /// Handles what happened, and carries out the commands.
    fn finish(
        engine: &Arc<Engine>,
        id: &UnitId,
        notes: Vec<Self::Note>,
        commands: Vec<Self::Command>,
    );
}

/// Counts running work, so that a shutdown can wait for it.
pub(crate) struct Working(Arc<Engine>);

impl Drop for Working {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

/// Watches a graph until it is dropped, also if a client goes away while it waits.
pub struct Watcher {
    engine: Arc<Engine>,
    id: UnitId,
    /// Is notified when events are appended.
    pub notify: Arc<Notify>,
}

impl Drop for Watcher {
    fn drop(&mut self) {
        let mut watchers = lock(&self.engine.watchers);
        // Give up this reference while the map is locked, so that the last watcher notices it.
        self.notify = Arc::default();
        if watchers
            .get(&self.id)
            .is_some_and(|notify| Arc::strong_count(notify) == 1)
        {
            watchers.remove(&self.id);
        }
    }
}

impl Engine {
    /// Creates an engine that does not run yet.
    pub fn new(storage: Storage, access: Access, limits: &Limits) -> Result<Arc<Self>, String> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .user_agent(concat!("stepwell/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| format!("cannot create an HTTP client: {error}"))?;
        Ok(Arc::new(Self {
            storage,
            metrics: Metrics::default(),
            offers: Offers::default(),
            requests: Semaphore::new(limits.requests),
            waiting: Semaphore::new(limits.waiting_requests),
            bodies: Arc::new(Semaphore::new(crate::http::BODIES)),
            http,
            pushes: Pushes::default(),
            access: RwLock::new(Arc::new(access)),
            graphs: Units::default(),
            pools: Units::default(),
            timers: Timers::default(),
            unrestored: Mutex::default(),
            known_pools: Mutex::default(),
            watchers: Mutex::default(),
            failing: Mutex::default(),
            active: AtomicUsize::new(0),
            idle: Notify::new(),
            is_ready: AtomicBool::new(false),
            stop: watch::Sender::new(None),
            #[cfg(test)]
            panics: AtomicBool::new(false),
            #[cfg(test)]
            failures: Mutex::default(),
        }))
    }

    /// Tokens, keys and sinks.
    pub fn access(&self) -> Arc<Access> {
        self.access
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replaces tokens, keys and sinks.
    pub fn set_access(&self, access: Access) {
        *self.access.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(access);
    }

    /// Whether the engine accepts requests.
    pub fn is_ready(&self) -> bool {
        self.is_ready.load(Ordering::Acquire)
    }

    /// Reports whether load balancers should send requests.
    pub fn set_ready(&self, ready: bool) {
        self.is_ready.store(ready, Ordering::Release);
    }

    /// Whether the engine is stopping.
    pub fn is_stopping(&self) -> bool {
        self.stop.borrow().is_some()
    }

    /// Resolves when the engine starts to stop.
    pub async fn stopped(&self) {
        let mut stop = self.stop.subscribe();
        // An error means that the engine is gone, which is the same for the caller.
        let _ = stop.wait_for(Option::is_some).await;
    }

    /// Resolves some time after the engine has started to stop.
    pub async fn stopped_for(&self, time: Duration) {
        self.stopped().await;
        let stopped_at = *self.stop.borrow();
        if let Some(at) = stopped_at {
            tokio::time::sleep_until(at + time).await;
        }
    }

    /// Ends waiting requests and waits until all work is done.
    pub async fn shut_down(&self, time: Duration) {
        self.stop.send_replace(Some(tokio::time::Instant::now()));
        let finished = async {
            loop {
                let idle = self.idle.notified();
                if self.active.load(Ordering::Acquire) == 0 {
                    break;
                }
                idle.await;
            }
        };
        if tokio::time::timeout(time, finished).await.is_err() {
            tracing::warn!("some work did not finish in time; it continues after the next start");
        }
        self.storage.close();
    }

    pub(crate) fn working(self: &Arc<Self>) -> Working {
        self.active.fetch_add(1, Ordering::AcqRel);
        Working(self.clone())
    }

    /// Gives an event to its unit without waiting.
    pub fn post<U: Handled>(
        self: &Arc<Self>,
        id: &UnitId,
        event: U::Event,
        answer: Option<Answer<U>>,
    ) {
        let item = Item::<U> {
            event,
            answer,
            tries: 0,
        };
        self.put::<U>(id, vec![item]);
    }

    fn put<U: Handled>(self: &Arc<Self>, id: &UnitId, items: Vec<Item<U>>) {
        let mut units = lock(&U::units(self).0);
        if let Some(inbox) = units.get_mut(id) {
            inbox.extend(items);
            return;
        }
        units.insert(id.clone(), items);
        drop(units);
        let working = self.working();
        tokio::spawn(run_unit::<U>(self.clone(), id.clone(), working, None));
    }

    /// Handles events again some time after their transaction has failed.
    fn put_later<U: Handled>(self: &Arc<Self>, id: &UnitId, items: Vec<Item<U>>) {
        let Some(tries) = items.iter().map(|item| item.tries).min() else {
            return;
        };
        let (engine, id) = (self.clone(), id.clone());
        tokio::spawn(async move {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(AGAIN[tries - 1])) => {}
                () = engine.stopped() => return,
            }
            engine.put::<U>(&id, items);
        });
    }

    /// Restores a unit after a start. The permit is given back when this is done.
    fn restore_soon<U: Handled>(self: &Arc<Self>, id: &UnitId, permit: OwnedSemaphorePermit) {
        let mut units = lock(&U::units(self).0);
        if units.contains_key(id) {
            // An event has arrived already, and its task restores the unit.
            return;
        }
        units.insert(id.clone(), Vec::new());
        drop(units);
        let working = self.working();
        tokio::spawn(run_unit::<U>(
            self.clone(),
            id.clone(),
            working,
            Some(permit),
        ));
    }

    /// Reads what exists only in memory: the timer and the offers of a unit, and whether events
    /// were being pushed. Only the task of the unit calls this, before it handles any event, so
    /// nothing that is read here can be out of date.
    async fn restore<U: Handled>(&self, id: &UnitId) {
        let Storage::Sqlite(files) = &self.storage else {
            return;
        };
        if !lock(&self.unrestored).contains(id) {
            return;
        }
        match files.wake(id.clone()).await {
            Ok(woken) => {
                // The sweep removes the entry of a unit without rows.
                let woken = woken.unwrap_or_default();
                self.set_timer(id, woken.wake_at);
                for dispatch in woken.offers {
                    self.offers.add(dispatch);
                }
                if let Some(event) = woken.push.and_then(U::interrupted) {
                    // This happened before all events that wait.
                    let mut units = lock(&U::units(self).0);
                    let inbox = units.entry(id.clone()).or_default();
                    inbox.insert(
                        0,
                        Item {
                            event,
                            answer: None,
                            tries: 0,
                        },
                    );
                }
                lock(&self.unrestored).remove(id);
            }
            Err(error) => {
                tracing::error!(unit = %id, %error, "a unit cannot be restored");
                self.set_timer(id, Some(now() + RESTORE_RETRY));
            }
        }
    }

    /// Gives an event to its unit and waits for the reply.
    ///
    /// # Errors
    ///
    /// Fails if storage fails.
    pub async fn ask<U: Handled>(
        self: &Arc<Self>,
        id: &UnitId,
        event: U::Event,
    ) -> Result<U::Reply, ApiError> {
        let (answer, reply) = oneshot::channel();
        self.post::<U>(id, event, Some(answer));
        reply.await.unwrap_or_else(|_| {
            Err(ApiError::new(
                ErrorCode::Internal,
                "the request was not finished",
            ))
        })
    }

    /// Announces events that are appended to a graph, and its deletion. The announcement follows
    /// the commit, so a watcher that reads the graph after this call misses nothing.
    pub fn watch(self: &Arc<Self>, id: &UnitId) -> Watcher {
        let notify = lock(&self.watchers).entry(id.clone()).or_default().clone();
        Watcher {
            engine: self.clone(),
            id: id.clone(),
            notify,
        }
    }

    /// Takes offers for an executor.
    ///
    /// # Errors
    ///
    /// Fails if storage fails.
    pub async fn claim(
        &self,
        namespace: &Name,
        route: &Name,
        limit: u32,
    ) -> Result<Vec<Dispatch>, StorageError> {
        match &self.storage {
            Storage::Sqlite(_) => Ok(self.offers.claim(namespace, route, limit, now())),
            Storage::Shared(shared) => {
                let claimed = shared.claim(namespace, route, limit).await?;
                if claimed.len() == limit as usize {
                    // There may be more for the next executor.
                    self.offers.wake(namespace, route);
                }
                Ok(claimed)
            }
        }
    }

    fn announce(&self, id: &UnitId) {
        if let Some(watcher) = lock(&self.watchers).get(id) {
            watcher.notify_waiters();
        }
    }

    /// Whether a pool exists. Pools cannot be deleted, so the answer stays valid.
    ///
    /// # Errors
    ///
    /// Fails if storage fails.
    pub async fn has_pool(&self, id: &UnitId) -> Result<bool, StorageError> {
        if lock(&self.known_pools).contains(id) {
            return Ok(true);
        }
        let exists = self.storage.pool(id).await?.pool.is_some();
        if exists {
            lock(&self.known_pools).insert(id.clone());
        }
        Ok(exists)
    }

    fn set_timer(&self, id: &UnitId, wake_at: Option<Millis>) {
        if matches!(self.storage, Storage::Shared(_)) {
            // The timer is a column that every instance looks at.
            return;
        }
        let mut times = lock(&self.timers.times);
        let (order, by_unit) = &mut *times;
        if let Some(old) = by_unit.remove(id) {
            order.remove(&(old, id.clone()));
        }
        if let Some(at) = wake_at {
            by_unit.insert(id.clone(), at);
            order.insert((at, id.clone()));
            if order.first().is_some_and(|(first, _)| *first == at) {
                self.timers.changed.notify_one();
            }
        }
    }

    /// Wakes a unit some time after a failure. The time doubles while its transactions fail.
    fn set_retry(&self, id: &UnitId) {
        if matches!(self.storage, Storage::Shared(_)) {
            return;
        }
        let failures = {
            let mut failing = lock(&self.failing);
            let failures = failing.entry(id.clone()).or_default();
            *failures += 1;
            *failures
        };
        let delay = RETRY << (failures - 1).min(16);
        self.set_timer(id, Some(now() + delay.min(LONGEST_RETRY)));
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "durations are far below the limit"
    )]
    fn observe_timer(&self, unit: &UnitId, delay: Millis) {
        let label = if unit.kind == UnitKind::Graph {
            "graph"
        } else {
            "pool"
        };
        let seconds = delay.max(0) as f64 / 1_000.0;
        self.metrics
            .observe("stepwell_timer_delay_seconds", &[("unit", label)], seconds);
    }

    /// Runs the `Timer` event of a unit.
    pub fn wake(self: &Arc<Self>, id: &UnitId) {
        match id.kind {
            UnitKind::Graph => self.post::<Graph>(id, Graph::timer(), None),
            UnitKind::Pool => self.post::<Pool>(id, Pool::timer(), None),
        }
    }

    /// Starts everything that runs in the background.
    ///
    /// # Errors
    ///
    /// Fails if storage cannot be read.
    pub async fn start(self: &Arc<Self>) -> Result<(), StorageError> {
        match &self.storage {
            Storage::Sqlite(files) => {
                let units = self.list_units(files).await?;
                tokio::spawn(run_timers(self.clone()));
                let (engine, files_of_sweep) = (self.clone(), files.clone());
                tokio::spawn(async move {
                    restore_all(&engine, units).await;
                    // It would find units that were not restored yet.
                    run_sweep(engine, files_of_sweep).await;
                });
                tokio::spawn(repeat_offers(self.clone(), files.clone()));
            }
            Storage::Shared(shared) => {
                tokio::spawn(poll_timers(self.clone(), shared.clone()));
                tokio::spawn(poll_offers(self.clone(), shared.clone()));
            }
        }
        self.set_ready(true);
        Ok(())
    }

    /// Remembers which units have to be restored. Has to be called before any event.
    async fn list_units(&self, files: &Arc<Files>) -> Result<Vec<UnitId>, StorageError> {
        let units = files.all().await?;
        lock(&self.unrestored).extend(units.iter().cloned());
        Ok(units)
    }
}

/// Restores all units while the server works already.
async fn restore_all(engine: &Arc<Engine>, units: Vec<UnitId>) {
    let count = units.len();
    let permits = Arc::new(Semaphore::new(RESTORE_PARALLEL as usize));
    for unit in units {
        let Ok(permit) = permits.clone().acquire_owned().await else {
            return;
        };
        if engine.is_stopping() {
            return;
        }
        if !lock(&engine.unrestored).contains(&unit) {
            continue;
        }
        match unit.kind {
            UnitKind::Graph => engine.restore_soon::<Graph>(&unit, permit),
            UnitKind::Pool => engine.restore_soon::<Pool>(&unit, permit),
        }
    }
    let _all = permits.acquire_many(RESTORE_PARALLEL).await;
    if count > 0 {
        tracing::info!(units = count, "restored timers and offers");
    }
}

/// The name of an event without its contents, which may be large or confidential.
fn kind_of(event: &impl std::fmt::Debug) -> String {
    struct Name(String);
    impl std::fmt::Write for Name {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            let end = text
                .find(|c: char| !c.is_ascii_alphanumeric())
                .unwrap_or(text.len());
            self.0.push_str(&text[..end]);
            if end < text.len() {
                Err(std::fmt::Error)
            } else {
                Ok(())
            }
        }
    }
    let mut name = Name(String::new());
    // The error means that the name is complete.
    let _ = std::fmt::write(&mut name, format_args!("{event:?}"));
    name.0
}

/// Restores a unit if necessary, and then handles its events until none are left.
async fn run_unit<U: Handled>(
    engine: Arc<Engine>,
    id: UnitId,
    _working: Working,
    restoring: Option<OwnedSemaphorePermit>,
) {
    let mut handling = Handling::<U> {
        engine: engine.clone(),
        id: id.clone(),
        answers: Vec::new(),
        is_done: false,
    };
    engine.restore::<U>(&id).await;
    drop(restoring);
    loop {
        let items = {
            let mut units = lock(&U::units(&engine).0);
            match units.get_mut(&id) {
                Some(inbox) if !inbox.is_empty() => {
                    let count = inbox.len().min(MAX_BATCH);
                    inbox.drain(..count).collect::<Vec<_>>()
                }
                _ => {
                    units.remove(&id);
                    handling.is_done = true;
                    return;
                }
            }
        };
        // With SQLite, the timer has a delay of its own.
        let has_timer = matches!(engine.storage, Storage::Sqlite(_));
        let again = |item: &Item<U>| {
            let is_lost = item.answer.is_none() && !(has_timer && item.event == U::timer());
            is_lost && item.tries < AGAIN.len()
        };
        let again: Vec<(U::Event, usize)> = items
            .iter()
            .filter(|item| again(item))
            .map(|item| (item.event.clone(), item.tries + 1))
            .collect();
        let (events, answers) = items
            .into_iter()
            .map(|item| (item.event, item.answer))
            .unzip::<_, _, Vec<_>, _>();
        handling.answers = answers;
        #[cfg(test)]
        assert!(!engine.panics.swap(false, Ordering::Relaxed), "injected");
        if tracing::enabled!(tracing::Level::DEBUG) {
            let kinds: Vec<String> = events.iter().map(kind_of).collect();
            tracing::debug!(unit = %id, events = kinds.join(","), "transaction");
        }
        let started = Instant::now();
        let token_key = engine.access().keys.current();
        let result = engine.storage.transact::<U>(&id, events, token_key).await;
        #[cfg(test)]
        let result = engine.inject_failure(&id, result);
        let seconds = started.elapsed().as_secs_f64();
        engine.metrics.observe(
            "stepwell_transaction_seconds",
            &[("unit", U::LABEL)],
            seconds,
        );
        match result {
            Ok(Committed {
                commands,
                replies,
                notes,
                wake_at,
            }) => {
                lock(&engine.failing).remove(&id);
                // This comes first, so that a client that has deleted a graph does not find it in
                // the list any more.
                U::finish(&engine, &id, notes, commands);
                for (answer, reply) in handling.answers.drain(..).zip(replies) {
                    if let Some(answer) = answer {
                        let _ = answer.send(Ok(reply));
                    }
                }
                if wake_at.is_some_and(|at| at <= engine.storage.now()) {
                    engine.post::<U>(&id, U::timer(), None);
                } else {
                    engine.set_timer(&id, wake_at);
                }
            }
            Err(error) => {
                // It may have been stored nevertheless.
                engine.announce(&id);
                let error = ApiError::from(error);
                for answer in handling.answers.drain(..).flatten() {
                    let _ = answer.send(Err(error.clone()));
                }
                engine.set_retry(&id);
                let again = again.into_iter().flat_map(|(event, tries)| {
                    let events = U::again(event).into_iter();
                    events.map(move |event| Item {
                        event,
                        answer: None,
                        tries,
                    })
                });
                let mut again: Vec<Item<U>> = again.collect();
                again.dedup_by(|a, b| a.event == b.event);
                engine.put_later::<U>(&id, again);
            }
        }
    }
}

/// Wakes units whose time has come.
async fn run_timers(engine: Arc<Engine>) {
    while !engine.is_stopping() {
        let next = {
            let mut times = lock(&engine.timers.times);
            let (order, by_unit) = &mut *times;
            let now = now();
            loop {
                match order.first() {
                    Some((at, _)) if *at <= now => {
                        let Some((at, unit)) = order.pop_first() else {
                            break None;
                        };
                        by_unit.remove(&unit);
                        engine.observe_timer(&unit, now - at);
                        engine.wake(&unit);
                    }
                    Some((at, _)) => break Some(*at - now),
                    None => break None,
                }
            }
        };
        let delay = Duration::from_millis(next.map_or(60_000, |ms| u64::try_from(ms).unwrap_or(0)));
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = engine.timers.changed.notified() => {}
            () = engine.stopped() => {}
        }
    }
}

/// Checks units whose timer should have run long ago.
async fn run_sweep(engine: Arc<Engine>, files: Arc<Files>) {
    let mut is_full = false;
    while !engine.is_stopping() {
        // After a full list, more units may be due. The next one must not contain the same units.
        if !(is_full && files.written().await.is_ok()) {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_mins(1)) => {}
                () = engine.stopped() => return,
            }
        }
        let due = match files.due(SWEEP).await {
            Ok(due) => due,
            Err(error) => {
                tracing::error!(%error, "the catalog cannot be read");
                is_full = false;
                continue;
            }
        };
        is_full = due.len() >= SWEEP as usize;
        for unit in due {
            let started = now();
            let result = match files.wake(unit.clone()).await {
                Ok(Some(Woken {
                    incarnation,
                    wake_at,
                    ..
                })) => {
                    if wake_at.is_some_and(|at| at < now() - catalog::GRACE) {
                        let label = if unit.kind == UnitKind::Graph {
                            "graph"
                        } else {
                            "pool"
                        };
                        engine
                            .metrics
                            .count("stepwell_sweep_repairs_total", &[("unit", label)]);
                        tracing::warn!(%unit, "the sweep found a unit that was not woken");
                        engine.wake(&unit);
                    }
                    let next = catalog::next_check(now(), wake_at);
                    files.set_check(unit, incarnation, next).await
                }
                Ok(None) if unit.kind == UnitKind::Graph => {
                    // A graph that was submitted since then exists.
                    files.erase(unit, started - catalog::GRACE).await
                }
                Ok(None) => files.set_check(unit, None, now() + catalog::IDLE).await,
                Err(error) => {
                    // Others must not wait because of this one.
                    let next = now() + catalog::GRACE;
                    files.set_check(unit, None, next).await.and(Err(error))
                }
            };
            if let Err(error) = result {
                tracing::error!(%error, "the sweep has failed");
            }
        }
    }
}

/// Offers claimed attempts again, and closes or shrinks databases that are not used.
async fn repeat_offers(engine: Arc<Engine>, files: Arc<Files>) {
    let mut seconds = 0u32;
    while !engine.is_stopping() {
        tokio::time::sleep(Duration::from_secs(1)).await;
        engine.offers.repeat(now());
        seconds += 1;
        if seconds.is_multiple_of(10) {
            let files = files.clone();
            // Closing a database writes its log back.
            let _ = tokio::task::spawn_blocking(move || files.tidy(now())).await;
        }
    }
}

/// Wakes units whose time has come. All instances look, and each unit goes to one of them.
async fn poll_timers(engine: Arc<Engine>, shared: Arc<Shared>) {
    while !engine.is_stopping() {
        tokio::select! {
            () = tokio::time::sleep(POLL_TIMERS) => {}
            () = engine.stopped() => return,
        }
        // Many timers can be due after an interruption, so this does not wait between batches.
        loop {
            match shared.due().await {
                Ok(due) if due.is_empty() => break,
                Ok(due) => {
                    let now = engine.storage.now();
                    for (unit, wake_at) in due {
                        engine.observe_timer(&unit, now - wake_at);
                        engine.wake(&unit);
                    }
                }
                Err(error) => {
                    tracing::error!(%error, "the timers cannot be read");
                    break;
                }
            }
        }
    }
}

/// Looks for attempts that other instances have offered while executors wait here.
async fn poll_offers(engine: Arc<Engine>, shared: Arc<Shared>) {
    let mut idle = Duration::ZERO;
    while !engine.is_stopping() {
        let pause = if idle < BUSY {
            POLL_OFFERS
        } else {
            POLL_OFFERS_IDLE
        };
        tokio::time::sleep(pause).await;
        idle += pause;
        let routes = engine.offers.waiting_routes();
        if routes.is_empty() {
            continue;
        }
        match shared.offered(&routes).await {
            Ok(offered) => {
                for (namespace, route) in offered {
                    idle = Duration::ZERO;
                    engine.offers.wake(&namespace, &route);
                }
            }
            Err(error) => tracing::error!(%error, "the offers cannot be read"),
        }
    }
}

impl Handled for Graph {
    const LABEL: &'static str = "graph";

    fn timer() -> graph::Event {
        graph::Event::Timer
    }

    fn interrupted(incarnation: Millis) -> Option<graph::Event> {
        Some(graph::Event::FeedFailed { incarnation })
    }

    fn again(event: graph::Event) -> Vec<graph::Event> {
        // The next push may have been one of the lost commands. This repeats it soon.
        let next = match event {
            graph::Event::FeedAcked { incarnation, .. } => Self::interrupted(incarnation),
            _ => None,
        };
        std::iter::once(event).chain(next).collect()
    }

    fn units(engine: &Engine) -> &Units<Self> {
        &engine.graphs
    }

    fn finish(
        engine: &Arc<Engine>,
        id: &UnitId,
        notes: Vec<graph::Note>,
        commands: Vec<graph::Command>,
    ) {
        let mut has_events = false;
        for note in notes {
            graph_note(&**engine, id, &note);
            has_events |= matches!(
                note,
                graph::Note::Settled { .. }
                    | graph::Note::Canceled
                    | graph::Note::Finished { .. }
                    | graph::Note::Deleting { .. }
                    | graph::Note::Deleted { .. }
            );
            if let graph::Note::Deleting { incarnation } = note
                && let Err(error) = engine.storage.hide_graph(id, incarnation)
            {
                tracing::error!(%error, "a deleted graph stays in the list for now");
            }
            if let graph::Note::Deleted { incarnation } = note {
                let (engine, id, working) = (engine.clone(), id.clone(), engine.working());
                tokio::spawn(async move {
                    let _working = working;
                    if let Err(error) = engine.storage.erase(id, incarnation).await {
                        tracing::error!(%error, "a deleted graph could not be removed");
                    }
                });
            }
        }
        if has_events {
            engine.announce(id);
        }
        for command in commands {
            match command {
                graph::Command::SendReport(report) => {
                    let pool = UnitId::pool(id.namespace.clone(), report.pool.clone());
                    engine.post::<Pool>(&pool, pool::Event::Report(report), None);
                }
                graph::Command::SendGone(gone) => {
                    let pool = UnitId::pool(id.namespace.clone(), gone.pool.clone());
                    engine.post::<Pool>(&pool, pool::Event::Gone(gone), None);
                }
                graph::Command::Dispatch(dispatch) => match engine.storage {
                    Storage::Sqlite(_) => engine.offers.add(dispatch),
                    // The transaction has stored it already.
                    Storage::Shared(_) => engine.offers.wake(&id.namespace, &dispatch.route),
                },
                graph::Command::Undispatch { attempt, .. } => {
                    if matches!(engine.storage, Storage::Sqlite(_)) {
                        engine.offers.remove(id, attempt);
                    }
                }
                graph::Command::PushEvents {
                    graph,
                    sink,
                    events,
                } => crate::push::start(engine, graph, sink, events),
            }
        }
    }
}

impl Observer for Engine {
    fn log(&self, record: &Record<'_>) {
        let Record {
            message,
            namespace,
            graph,
            pool,
            state,
            revision,
            tasks,
            working,
            ..
        } = record;
        match record.level {
            Level::Info => {
                tracing::info!(
                    namespace,
                    graph,
                    pool,
                    state,
                    revision,
                    tasks,
                    working,
                    "{message}"
                );
            }
            Level::Warn => {
                tracing::warn!(
                    namespace,
                    graph,
                    pool,
                    state,
                    revision,
                    tasks,
                    working,
                    "{message}"
                );
            }
        }
    }

    fn count(&self, metric: &'static str, labels: &[Label<'_>]) {
        self.metrics.count(metric, labels);
    }

    fn observe(&self, metric: &'static str, labels: &[Label<'_>], seconds: f64) {
        self.metrics.observe(metric, labels, seconds);
    }
}

impl Handled for Pool {
    const LABEL: &'static str = "pool";

    fn timer() -> pool::Event {
        pool::Event::Timer
    }

    fn interrupted(_: Millis) -> Option<pool::Event> {
        None
    }

    fn units(engine: &Engine) -> &Units<Self> {
        &engine.pools
    }

    fn finish(
        engine: &Arc<Engine>,
        id: &UnitId,
        notes: Vec<pool::Note>,
        commands: Vec<pool::Command>,
    ) {
        for note in notes {
            pool_note(&**engine, id, &note);
        }
        for pool::Command::SendGrant(grant) in commands {
            let unit = grant.graph.unit();
            engine.post::<Graph>(&unit, graph::Event::Grant(grant), None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An engine with a data directory that is deleted afterwards.
    struct Bench(Arc<Engine>, std::path::PathBuf);

    impl Bench {
        fn new(name: &str) -> Self {
            let directory = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&directory);
            let key = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
            let config = format!("storage = \"sqlite:x\"\n[keys]\ncurrent = 1\n1 = \"{key}\"");
            let config = crate::config::Config::parse(&config).unwrap();
            let storage = Storage::Sqlite(Files::open(&directory, 8).unwrap());
            let engine = Engine::new(storage, config.access, &config.limits).unwrap();
            Self(engine, directory)
        }
    }

    impl Drop for Bench {
        fn drop(&mut self) {
            self.0.storage.close();
            let _ = std::fs::remove_dir_all(&self.1);
        }
    }

    impl Engine {
        /// The answer of a transaction can get lost although it was stored.
        pub(super) fn inject_failure<T>(
            &self,
            id: &UnitId,
            result: crate::storage::Result<T>,
        ) -> crate::storage::Result<T> {
            match lock(&self.failures).get_mut(id) {
                Some(count) if *count > 0 => {
                    *count -= 1;
                    Err(StorageError::Busy)
                }
                _ => result,
            }
        }
    }

    #[tokio::test]
    async fn events_without_an_answer_are_handled_again_after_a_failure() {
        let started = Instant::now();
        let pool = UnitId::pool(name("n"), name("p"));
        // The pool fails twice after it was configured, so it does not hear of the graph at first.
        let fail = |engine: &Engine| {
            lock(&engine.failures).insert(pool.clone(), 2);
        };
        let (bench, _) = Bench::with_offers_after("stepwell-again", None, fail).await;
        assert_eq!(lock(&bench.0.failures)[&pool], 0);
        // The graph itself would repeat its report after ten seconds.
        assert!(started.elapsed() < Duration::from_secs(9));
    }

    #[tokio::test]
    async fn a_unit_that_always_fails_is_woken_less_and_less_often() {
        let bench = Bench::new("stepwell-failing");
        let engine = &bench.0;
        let id = UnitId::pool(name("n"), name("p"));
        lock(&engine.failures).insert(id.clone(), 9);
        let mut delays = Vec::new();
        for _ in 0..9 {
            let error = engine.ask::<Pool>(&id, pool::Event::Resume).await;
            assert_eq!(error.unwrap_err().code, ErrorCode::Overloaded);
            // The answer comes before the timer is set.
            while lock(&engine.pools.0).contains_key(&id) {
                tokio::task::yield_now().await;
            }
            let wake_at = lock(&engine.timers.times).1[&id];
            // A part of the first second may be over.
            delays.push((wake_at - now()).unsigned_abs().div_ceil(1_000));
        }
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
        engine.ask::<Pool>(&id, pool::Event::Resume).await.unwrap();
        assert!(lock(&engine.failing).is_empty());
    }

    #[test]
    fn a_repeated_acknowledgment_starts_the_next_push() {
        let acked = graph::Event::FeedAcked {
            incarnation: 1,
            seq: 5,
        };
        let failed = graph::Event::FeedFailed { incarnation: 1 };
        assert_eq!(Graph::again(acked.clone()), [acked, failed]);
        assert_eq!(Graph::again(graph::Event::Timer), [graph::Event::Timer]);
    }

    #[tokio::test]
    async fn a_unit_stays_usable_after_a_panic() {
        let bench = Bench::new("stepwell-panic");
        let engine = &bench.0;
        let id = UnitId::pool(name("n"), name("p"));
        engine.panics.store(true, Ordering::Relaxed);
        // The second one arrives while the first one is handled.
        let (first, second) = tokio::join!(
            engine.ask::<Pool>(&id, pool::Event::Resume),
            engine.ask::<Pool>(&id, pool::Event::Resume)
        );
        for result in [first, second] {
            assert_eq!(result.unwrap_err().code, ErrorCode::Internal);
        }
        assert!(lock(&engine.timers.times).1.contains_key(&id));
        engine.ask::<Pool>(&id, pool::Event::Resume).await.unwrap();
        engine.shut_down(Duration::from_secs(1)).await;
        assert_eq!(engine.active.load(Ordering::Relaxed), 0);
    }

    fn name(text: &str) -> Name {
        Name::new(text).unwrap()
    }

    fn files_of(storage: &Storage) -> &Arc<Files> {
        let Storage::Sqlite(files) = storage else {
            unreachable!()
        };
        files
    }

    /// Two independent tasks in the pool `p`.
    fn submission(sink: Option<&str>) -> graph::Event {
        let task = |key: &str| graph::TaskSpec {
            key: name(key),
            kind: name("k"),
            pool: name("p"),
            class: 0,
            max_tries: 1,
            max_attempts: 50,
            delay_ms: None,
            after: Vec::new(),
            payload: (*b"1").into(),
            known: None,
        };
        graph::Event::Submit(graph::Submission {
            owner: name("o"),
            sink: sink.map(name),
            retain_ms: 1_000_000,
            tasks: vec![task("a"), task("b")],
        })
    }

    impl Bench {
        /// Submits the graph `g` and waits until both of its tasks are offered.
        async fn with_offers(name_of_test: &str, sink: Option<&str>) -> (Self, UnitId) {
            Self::with_offers_after(name_of_test, sink, |_| ()).await
        }

        /// Calls a function before the submission.
        async fn with_offers_after(
            name_of_test: &str,
            sink: Option<&str>,
            prepare: impl FnOnce(&Engine),
        ) -> (Self, UnitId) {
            let bench = Self::new(name_of_test);
            let pool = UnitId::pool(name("n"), name("p"));
            let settings = pool::Settings {
                route: name("r"),
                capacity: 2,
                max_attempt_ms: 60_000,
                reserved: Vec::new(),
                max_per_owner: None,
                rate: None,
            };
            let engine = &bench.0;
            let event = pool::Event::Configure(settings);
            engine.storage.enter_pool(&pool).await.unwrap();
            engine.ask::<Pool>(&pool, event).await.unwrap();
            prepare(engine);
            let id = UnitId::graph(name("n"), name("g"));
            engine
                .storage
                .announce_graph(&id, &name("o"))
                .await
                .unwrap();
            engine.ask::<Graph>(&id, submission(sink)).await.unwrap();
            for _ in 0..1_000 {
                let Storage::Sqlite(files) = &engine.storage else {
                    unreachable!()
                };
                let woken = files.wake(id.clone()).await.unwrap().unwrap();
                if woken.offers.len() == 2 {
                    return (bench, id);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("the tasks were not offered");
        }

        /// Another engine on the same files, as after a restart. It knows the units but has
        /// restored none of them.
        async fn restarted(&self) -> (Arc<Engine>, Vec<UnitId>) {
            let Storage::Sqlite(files) = &self.0.storage else {
                unreachable!()
            };
            let access = Access {
                tokens: stepwell_host::Tokens::new(&[]).unwrap(),
                keys: self.0.access().keys.clone(),
                sinks: std::collections::BTreeMap::new(),
            };
            let limits = Limits::default();
            let engine = Engine::new(self.0.storage.clone(), access, &limits).unwrap();
            let units = engine.list_units(files).await.unwrap();
            (engine, units)
        }
    }

    #[tokio::test]
    async fn an_event_before_the_restoration_changes_nothing_about_it() {
        let (bench, id) = Bench::with_offers("stepwell-restore", None).await;
        let (engine, units) = bench.restarted().await;
        let offers = |limit| engine.offers.claim(&name("n"), &name("r"), limit, now());
        assert_eq!(offers(9), []);
        // An executor that has received an attempt before the restart starts it now.
        let view = engine.storage.view(&id, stepwell_core::view::Query::Graph);
        let stepwell_core::view::View::Graph(row, ..) = view.await.unwrap() else {
            panic!("the graph exists");
        };
        let caller = graph::Caller {
            incarnation: row.incarnation,
            task: name("a"),
            attempt: 1,
            executor: name("e"),
        };
        let reply = engine.ask::<Graph>(&id, graph::Event::Start(caller)).await;
        assert!(matches!(reply, Ok(graph::Reply::Started(_))), "{reply:?}");
        // The event has restored its graph, and the rest follows. Nothing is offered twice.
        restore_all(&engine, units).await;
        let left: Vec<u32> = offers(9).iter().map(|dispatch| dispatch.attempt).collect();
        assert_eq!(left, [2]);
        assert_eq!(offers(9), []);
        assert!(lock(&engine.unrestored).is_empty());
        assert!(lock(&engine.timers.times).1.contains_key(&id));
        engine.stop.send_replace(Some(tokio::time::Instant::now()));
    }

    #[tokio::test]
    async fn an_interrupted_push_is_repeated_soon_even_if_an_event_comes_first() {
        let (bench, id) = Bench::with_offers("stepwell-push", Some("missing")).await;
        // A transaction whose commands are lost, as if the server had been killed.
        let events = vec![graph::Event::Cancel];
        let lost = bench.0.storage.transact::<Graph>(&id, events, 1).await;
        assert!(
            lost.unwrap()
                .commands
                .iter()
                .any(|command| matches!(command, graph::Command::PushEvents { .. }))
        );
        let (engine, _) = bench.restarted().await;
        engine
            .ask::<Graph>(&id, graph::Event::Cancel)
            .await
            .unwrap();
        let wake_at = lock(&engine.timers.times).1[&id];
        assert!(wake_at < now() + 5_000, "in {} ms", wake_at - now());
        engine.stop.send_replace(Some(tokio::time::Instant::now()));
    }

    #[tokio::test]
    async fn a_restart_hides_a_graph_whose_deletion_was_interrupted() {
        let (bench, id) = Bench::with_offers("stepwell-hide", None).await;
        let storage = &bench.0.storage;
        let view = storage.view(&id, stepwell_core::view::Query::Graph);
        let stepwell_core::view::View::Graph(row, ..) = view.await.unwrap() else {
            panic!("the graph exists");
        };
        let caller = graph::Caller {
            incarnation: row.incarnation,
            task: name("a"),
            attempt: 1,
            executor: name("e"),
        };
        // The running attempt keeps its slot, so the rows stay. The server stops after the commit.
        let events = vec![
            graph::Event::Start(caller),
            graph::Event::Cancel,
            graph::Event::Delete,
        ];
        let entered = storage.enter_graph(&id, row.incarnation, name("o"), 0);
        entered.await.unwrap();
        storage.transact::<Graph>(&id, events, 1).await.unwrap();
        let listed = async || storage.graphs(name("n"), String::new(), 9).await.unwrap();
        assert_eq!(listed().await.len(), 1);
        let (engine, units) = bench.restarted().await;
        engine.restore::<Graph>(&id).await;
        assert_eq!(listed().await.len(), 0);
        assert!(units.contains(&id));
        assert!(
            engine
                .list_units(files_of(storage))
                .await
                .unwrap()
                .contains(&id)
        );
        engine.stop.send_replace(Some(tokio::time::Instant::now()));
    }

    #[test]
    fn logs_do_not_contain_the_contents_of_events() {
        assert_eq!(kind_of(&graph::Event::Timer), "Timer");
        assert_eq!(
            kind_of(&graph::Event::FeedFailed { incarnation: 1 }),
            "FeedFailed"
        );
        assert_eq!(kind_of(&Some("secret")), "Some");
    }
}
