//! The simulated clock, network and hosts.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};

use stepwell_core::constants::FOLLOW_UP_ROWS;
use stepwell_core::graph::{self, Command, Dispatch, Reply};
use stepwell_core::memory::{Data, Memory};
use stepwell_core::message::GraphRef;
use stepwell_core::model::{EventRow, TaskState};
use stepwell_core::pool::{self, Pool, Settings};
use stepwell_core::{Context, Name, UnitId, UnitKind};

use crate::app::{App, AppStep};
use crate::check;
use crate::config::Config;
use crate::executor::{Executors, Tick};
use crate::rng::Rng;
use crate::store::Store;

/// How often each kind of thing happened.
pub type Stats = BTreeMap<String, u64>;

/// Simulated start of the engine.
pub(crate) const START: i64 = 1_000_000_000_000;
/// Time at which all faults stop.
const CALM: i64 = START + 3_000_000;
/// Time at which a run that does not come to rest has failed.
const END: i64 = START + 200_000_000;
/// Steps after which a run has failed.
const MAX_STEPS: u64 = 400_000;

/// A run that violated a rule or did not come to rest.
#[derive(Clone, Debug)]
pub struct Failure {
    /// What the run did.
    pub config: Config,
    /// What went wrong.
    pub message: String,
    /// The last steps before that.
    pub steps: Vec<String>,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "seed {}: {}", self.config.seed, self.message)?;
        writeln!(f, "{:?}", self.config)?;
        for step in &self.steps {
            writeln!(f, "  {step}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Message {
    Graph(graph::Event),
    Pool(pool::Event),
}

/// Who waits for the reply to an event.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Origin {
    Nobody,
    Executor { id: usize, sent: i64 },
    App { graph: usize, operation: u64 },
}

#[derive(Clone, Debug)]
pub(crate) enum Action {
    Arrive(UnitId, Message, Origin),
    Process(UnitId),
    Timer(UnitId, i64),
    Answer(Origin, Reply),
    Dispatched(Dispatch),
    Pushed(GraphRef, Vec<EventRow>),
    Executor(usize, Tick),
    App(AppStep),
    Operator,
    Configure,
    CalmDown,
    Snapshot,
    Restore,
}

#[derive(Default)]
struct Host {
    inbox: Vec<(Message, Origin)>,
    is_waiting: bool,
    timer: Option<i64>,
}

pub(crate) struct World<'a> {
    pub config: Config,
    pub rng: Rng,
    pub now: i64,
    pub calm: bool,
    pub store: &'a mut dyn Store,
    pub app: App,
    pub executors: Executors,
    pub stats: Stats,
    pub failure: Option<String>,
    /// Highest capacity that each pool ever had.
    pub limits: BTreeMap<Name, u32>,
    /// When the tasks of each graph began to wait.
    delays: BTreeMap<UnitId, check::Delays>,
    /// When each pool granted its slots.
    grants: BTreeMap<UnitId, check::Grants>,
    /// When the external services are down.
    pub outage: Range<i64>,
    /// When the database of the first graph fails.
    stuck: Range<i64>,
    queue: BinaryHeap<Reverse<(i64, u64)>>,
    actions: HashMap<u64, Action>,
    next_action: u64,
    hosts: BTreeMap<UnitId, Host>,
    snapshot: Option<(Memory, App)>,
    token_keys: HashMap<(Name, i64, u32), u32>,
    log: VecDeque<(i64, Action)>,
}

pub(crate) fn name(text: &str) -> Name {
    Name::new(text).expect("the simulator uses valid names")
}

/// Names of which two differ only in the case of a letter, with a character that some databases
/// treat in a special way.
pub(crate) fn numbered(letter: char, no: usize) -> Name {
    let letter = if no % 2 == 0 {
        letter
    } else {
        letter.to_ascii_uppercase()
    };
    name(&format!("{letter}@{}", no / 2))
}

pub(crate) fn graph_unit(id: &Name) -> UnitId {
    UnitId::graph(name("sim"), id.clone())
}

fn pool_unit(id: &Name) -> UnitId {
    UnitId::pool(name("sim"), id.clone())
}

pub(crate) fn pool_name(no: usize) -> Name {
    numbered('p', no)
}

/// Runs a configuration in memory.
///
/// # Errors
///
/// Returns the first violation.
pub fn run(config: &Config) -> Result<Stats, Box<Failure>> {
    run_on(config, &mut Memory::default())
}

/// Runs a configuration on any storage.
///
/// # Errors
///
/// Returns the first violation.
pub fn run_on(config: &Config, store: &mut dyn Store) -> Result<Stats, Box<Failure>> {
    let mut world = World::new(config.clone(), store);
    let panicked = catch_unwind(AssertUnwindSafe(|| world.run()))
        .err()
        .map(|panic| {
            let text = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string));
            text.unwrap_or_else(|| "panic".into())
        });
    match world.failure.take().or(panicked) {
        None => Ok(std::mem::take(&mut world.stats)),
        Some(message) => Err(Box::new(Failure {
            config: config.clone(),
            message,
            steps: world
                .log
                .iter()
                .map(|(at, action)| line(*at, action))
                .collect(),
        })),
    }
}

fn line(at: i64, action: &Action) -> String {
    let text = format!("{:>9} {action:?}", at - START);
    text.chars().take(400).collect()
}

impl<'a> World<'a> {
    fn new(config: Config, store: &'a mut dyn Store) -> Self {
        Self {
            rng: Rng::new(config.seed),
            now: START,
            calm: false,
            store,
            app: App::default(),
            executors: Executors::default(),
            stats: Stats::new(),
            failure: None,
            limits: BTreeMap::new(),
            delays: BTreeMap::new(),
            grants: BTreeMap::new(),
            outage: 0..0,
            stuck: 0..0,
            queue: BinaryHeap::new(),
            actions: HashMap::new(),
            next_action: 0,
            hosts: BTreeMap::new(),
            snapshot: None,
            token_keys: HashMap::new(),
            log: VecDeque::new(),
            config,
        }
    }

    pub fn count(&mut self, what: &str) {
        match self.stats.get_mut(what) {
            Some(count) => *count += 1,
            None => drop(self.stats.insert(what.to_owned(), 1)),
        }
    }

    pub fn fail(&mut self, message: impl Into<String>) {
        if self.failure.is_none() {
            self.failure = Some(format!("at {} ms: {}", self.now - START, message.into()));
        }
    }

    pub fn after(&mut self, delay: i64, action: Action) {
        let no = self.next_action;
        self.next_action += 1;
        self.queue.push(Reverse((self.now + delay.max(0), no)));
        self.actions.insert(no, action);
    }

    /// Whether a fault with this probability happens now.
    pub fn strikes(&mut self, percent: u32) -> bool {
        !self.calm && self.rng.chance(percent)
    }

    /// Sends something over the network, which can lose, repeat and delay it.
    pub fn transmit(&mut self, action: &Action) {
        let copies = if self.strikes(self.config.faults.repeat) {
            2
        } else {
            1
        };
        if copies == 2 {
            self.count("fault: repeated");
        }
        for _ in 0..copies {
            if self.strikes(self.config.faults.loss) {
                self.count("fault: lost");
                continue;
            }
            let delay = if self.strikes(self.config.faults.delay) {
                self.count("fault: delayed");
                self.rng.millis(400_000)
            } else {
                self.rng.millis(200)
            };
            self.after(delay, action.clone());
        }
    }

    fn run(&mut self) {
        self.set_up();
        let mut steps = 0;
        while let Some(Reverse((at, no))) = self.queue.pop() {
            self.now = self.now.max(at);
            let action = self
                .actions
                .remove(&no)
                .expect("every queued action exists");
            if self.log.len() == 50 {
                self.log.pop_front();
            }
            self.log.push_back((self.now, action.clone()));
            self.act(action);
            steps += 1;
            if self.failure.is_some() {
                return;
            }
            if self.now > CALM && steps % 50 == 0 && check::is_quiet(self) {
                break;
            }
            if self.now > END || steps > MAX_STEPS {
                break;
            }
        }
        if let Err(message) = check::at_the_end(self) {
            self.fail(message);
            return;
        }
        self.store.finish();
    }

    fn set_up(&mut self) {
        for no in 0..self.config.pools {
            let limit = if self.config.long { 40 } else { 4 };
            let capacity = 1 + u32::try_from(self.rng.below(limit)).unwrap_or(0);
            let reserved = if capacity > 1 && self.rng.chance(40) {
                vec![(0, 1)]
            } else {
                Vec::new()
            };
            let max_attempt_ms = if self.config.long {
                1_800_000
            } else {
                *self.rng.pick(&[30_000, 120_000, 600_000])
            };
            let settings = Settings {
                route: pool_name(no),
                capacity,
                max_attempt_ms,
                reserved,
                max_per_owner: self.owner_limit(capacity),
                rate: self.rate(capacity, 30),
            };
            self.limits.insert(pool_name(no), capacity);
            self.pool_event(&pool_name(no), pool::Event::Configure(settings));
        }
        self.start_app();
        if self.config.configure {
            let delay = self.rng.millis(1_000_000);
            self.after(delay, Action::Configure);
        }
        if self.config.outage {
            let from = START + self.rng.millis(600_000);
            self.outage = from..from + self.rng.millis(1_200_000);
        }
        if self.config.stuck {
            let from = START + self.rng.millis(600_000);
            self.stuck = from..from + self.rng.millis(1_800_000);
        }
        if self.config.restore {
            let first = self.rng.millis(800_000);
            let second = first + self.rng.millis(800_000);
            self.after(first, Action::Snapshot);
            self.after(second, Action::Restore);
        }
        self.after(120_000, Action::Operator);
        self.after(CALM - START, Action::CalmDown);
    }

    fn has_all_pools(&mut self) -> bool {
        let pools = &self.store.memory().pools;
        self.limits.keys().all(|pool| {
            let mut stored = pools.iter().filter(|(_, data)| data.pool.is_some());
            stored.any(|(id, _)| id.name == *pool)
        })
    }

    fn act(&mut self, action: Action) {
        match action {
            Action::Arrive(unit, message, origin) => self.arrive(unit, message, origin),
            Action::Process(unit) => self.process(&unit),
            Action::Timer(unit, at) => self.timer(&unit, at),
            Action::Answer(origin, reply) => match origin {
                Origin::Nobody => {}
                Origin::Executor { id, sent } => self.executor_answer(id, sent, reply),
                Origin::App { graph, operation } => self.app_answer(graph, operation, &reply),
            },
            Action::Dispatched(dispatch) => self.dispatched(dispatch),
            Action::Pushed(graph, events) => self.pushed(&graph, &events),
            Action::Executor(id, tick) => self.executor_tick(id, tick),
            Action::App(step) => self.app_step(step),
            Action::Operator => {
                let stopped: Vec<Name> = self
                    .store
                    .memory()
                    .pools
                    .iter()
                    .filter(|(_, data)| {
                        data.pool
                            .as_ref()
                            .is_some_and(|p| p.state.as_str() == "stopped")
                    })
                    .map(|(id, _)| id.name.clone())
                    .collect();
                for pool in stopped {
                    self.pool_event(&pool, pool::Event::Resume);
                }
                self.after(120_000, Action::Operator);
            }
            Action::Configure => self.configure(),
            Action::CalmDown => self.calm = true,
            // Hosts accept a graph only if its pools exist, so no backup has a graph without them.
            Action::Snapshot if !self.has_all_pools() => self.after(1_000, Action::Snapshot),
            Action::Snapshot => {
                self.snapshot = Some((self.store.memory().clone(), self.app.clone()));
            }
            Action::Restore => self.restore(),
        }
    }

    fn owner_limit(&mut self, capacity: u32) -> Option<u32> {
        let limit = 1 + u32::try_from(self.rng.below(capacity as usize)).unwrap_or(0);
        self.rng.chance(40).then_some(limit)
    }

    fn rate(&mut self, capacity: u32, percent: u32) -> Option<pool::Rate> {
        let slots = 1 + u32::try_from(self.rng.below(2 * capacity as usize)).unwrap_or(0);
        let per_ms = *self.rng.pick(&[1_000, 10_007, 60_000]);
        let rate = pool::Rate { slots, per_ms };
        self.rng.chance(percent).then_some(rate)
    }

    fn configure(&mut self) {
        let pool = pool_name(0);
        let capacity = 2 + u32::try_from(self.rng.below(3)).unwrap_or(0);
        let limit = self.limits.entry(pool.clone()).or_default();
        *limit = capacity.max(*limit);
        let settings = Settings {
            route: pool.clone(),
            capacity,
            max_attempt_ms: 120_000,
            reserved: vec![(1, 1)],
            max_per_owner: self.owner_limit(capacity),
            rate: self.rate(capacity, 70),
        };
        self.pool_event(&pool, pool::Event::Configure(settings));
        // Another change soon tests whether the pool still knows what it has granted.
        if self.rng.chance(60) {
            let delay = self.rng.millis(30_000);
            self.after(delay, Action::Configure);
        }
    }

    /// All units go back to an earlier state, and everything in flight is gone.
    fn restore(&mut self) {
        let Some((memory, app)) = self.snapshot.take() else {
            return;
        };
        self.count("restored");
        *self.store.memory() = memory;
        let graphs = self.store.memory().graphs.iter();
        self.delays = graphs
            .map(|(unit, data)| (unit.clone(), check::Delays::restored(data)))
            .collect();
        // The pools have forgotten what they granted after the backup.
        self.grants.values_mut().for_each(check::Grants::forget);
        self.app = app;
        // The backup was restored to a database that works.
        self.stuck = 0..0;
        self.executors.halt();
        self.hosts.clear();
        let keep = |action: &Action| {
            matches!(
                action,
                Action::CalmDown | Action::Operator | Action::Configure | Action::App(_)
            )
        };
        self.actions.retain(|_, action| keep(action));
        let actions = &self.actions;
        self.queue
            .retain(|Reverse((_, no))| actions.contains_key(no));
        let pools: Vec<UnitId> = self.store.memory().pools.keys().cloned().collect();
        let graphs: Vec<UnitId> = self.store.memory().graphs.keys().cloned().collect();
        for unit in pools {
            self.arrive(
                unit.clone(),
                Message::Pool(pool::Event::Recover),
                Origin::Nobody,
            );
            self.process(&unit);
        }
        for unit in graphs {
            self.arrive(
                unit.clone(),
                Message::Graph(graph::Event::Recover),
                Origin::Nobody,
            );
            self.process(&unit);
        }
        self.app_restored();
    }

    pub fn pool_event(&mut self, pool: &Name, event: pool::Event) {
        self.arrive(pool_unit(pool), Message::Pool(event), Origin::Nobody);
    }

    fn arrive(&mut self, unit: UnitId, message: Message, origin: Origin) {
        let host = self.hosts.entry(unit.clone()).or_default();
        host.inbox.push((message, origin));
        if !host.is_waiting {
            host.is_waiting = true;
            let delay = self.rng.millis(self.config.collect_ms + 1);
            self.after(delay, Action::Process(unit));
        }
    }

    fn timer(&mut self, unit: &UnitId, at: i64) {
        let host = self.hosts.entry(unit.clone()).or_default();
        if host.timer == Some(at) {
            host.timer = None;
        }
        let now = self.now;
        if self.wake_at(unit).is_some_and(|wake| wake <= now) {
            let message = match unit.kind {
                UnitKind::Graph => Message::Graph(graph::Event::Timer),
                UnitKind::Pool => Message::Pool(pool::Event::Timer),
            };
            self.arrive(unit.clone(), message, Origin::Nobody);
        } else {
            self.arm(unit);
        }
    }

    fn wake_at(&mut self, unit: &UnitId) -> Option<i64> {
        let memory = self.store.memory();
        match unit.kind {
            UnitKind::Graph => memory.graphs.get(unit).and_then(|data| data.wake_at()),
            UnitKind::Pool => memory.pools.get(unit).and_then(Data::<Pool>::wake_at),
        }
    }

    fn arm(&mut self, unit: &UnitId) {
        let Some(wake) = self.wake_at(unit) else {
            return;
        };
        let at = wake.max(self.now + 1);
        let host = self.hosts.entry(unit.clone()).or_default();
        if host.timer.is_some_and(|armed| armed <= at) {
            return;
        }
        host.timer = Some(at);
        let mut delay = at - self.now;
        if self.strikes(self.config.faults.timer) {
            self.count("fault: timer lost");
            delay += 300_000;
        }
        self.after(delay, Action::Timer(unit.clone(), at));
    }

    fn context(&mut self) -> Context {
        let token_key = 1 + u32::try_from(self.rng.below(3)).unwrap_or(0);
        let mut context = Context::new(self.now, self.rng.next(), token_key);
        context.follow_up_rows = self.config.follow_up_rows;
        context.timer_rows = self.config.timer_rows;
        context.follow_up_bytes = self.config.follow_up_bytes;
        context.resolve_batch = self.config.resolve_batch;
        context
    }

    fn process(&mut self, unit: &UnitId) {
        let host = self.hosts.entry(unit.clone()).or_default();
        host.is_waiting = false;
        let mut inbox = std::mem::take(&mut host.inbox);
        if inbox.is_empty() {
            return;
        }
        if self.stuck.contains(&self.now) && *unit == graph_unit(&numbered('g', 0)) {
            // Everybody gets an error. The host tries again later.
            self.count("fault: stuck");
            let end = self.stuck.end;
            self.hosts.entry(unit.clone()).or_default().timer = Some(end);
            self.after(end - self.now, Action::Timer(unit.clone(), end));
            return;
        }
        // A host can wake a unit at any time, and then the timer shares a transaction with others.
        if self.rng.chance(20) {
            self.count("early timer");
            let timer = match unit.kind {
                UnitKind::Graph => Message::Graph(graph::Event::Timer),
                UnitKind::Pool => Message::Pool(pool::Event::Timer),
            };
            inbox.push((timer, Origin::Nobody));
        }
        if inbox.len() > 1 {
            self.count("batch");
        }
        let context = self.context();
        let rollback = self.strikes(self.config.faults.rollback);
        if rollback {
            self.count("fault: rollback");
        }
        let (messages, origins): (Vec<Message>, Vec<Origin>) = inbox.into_iter().unzip();
        match unit.kind {
            UnitKind::Graph => {
                let events = messages.into_iter().filter_map(|message| match message {
                    Message::Graph(event) => Some(event),
                    Message::Pool(_) => None,
                });
                let committed = self.store.graph(unit, events.collect(), context, rollback);
                self.note_graph(&committed.notes, &committed.replies);
                let now = self.now;
                let memory = self.store.memory();
                let delays = self.delays.entry(unit.clone()).or_default();
                let checked =
                    check::graph(memory, unit).and_then(|()| delays.check(memory, unit, now));
                match checked {
                    Ok(seen) => seen.into_iter().for_each(|what| self.count(what)),
                    Err(message) => {
                        self.fail(format!("{unit}: {message}"));
                        return;
                    }
                }
                self.note_postponed(unit);
                if !self.crashes() {
                    for command in committed.commands {
                        self.carry_out(command);
                    }
                    for (origin, reply) in origins.into_iter().zip(committed.replies) {
                        self.answer(origin, reply);
                    }
                }
            }
            UnitKind::Pool => {
                let events = messages.into_iter().filter_map(|message| match message {
                    Message::Pool(event) => Some(event),
                    Message::Graph(_) => None,
                });
                let events: Vec<pool::Event> = events.collect();
                let before = self.store.memory().pools.get(unit);
                let before = before.and_then(|data| data.pool.clone());
                let committed = self.store.pool(unit, events.clone(), context, rollback);
                self.note_pool(&committed.notes);
                let now = self.now;
                let memory = self.store.memory();
                let times = self.grants.entry(unit.clone()).or_default();
                let checked = check::pool(memory, unit).and_then(|()| {
                    if let Some(before) = &before {
                        return check::grants(before, &memory.pools[unit], &events, times, now);
                    }
                    let slots = memory.pools.get(unit).map_or(0, |data| data.slots.len());
                    times.add(slots, now);
                    Ok(Vec::new())
                });
                match checked {
                    Ok(seen) => seen.into_iter().for_each(|what| self.count(what)),
                    Err(message) => {
                        self.fail(format!("{unit}: {message}"));
                        return;
                    }
                }
                if !self.crashes() {
                    for pool::Command::SendGrant(grant) in committed.commands {
                        let unit = grant.graph.unit();
                        let message = Message::Graph(graph::Event::Grant(grant));
                        self.transmit(&Action::Arrive(unit, message, Origin::Nobody));
                    }
                }
            }
        }
        self.arm(unit);
    }

    /// Counts transactions that have left tasks for the timer.
    fn note_postponed(&mut self, unit: &UnitId) {
        let is_left = self.store.memory().graphs.get(unit).is_some_and(|data| {
            let mut tasks = data.tasks.values();
            tasks.any(|task| task.state == TaskState::Blocked && task.deps_left == 0)
        });
        if is_left {
            // The other limit is too high to be reached in a run.
            let reason = if self.config.follow_up_rows < FOLLOW_UP_ROWS {
                "rows"
            } else {
                "bytes"
            };
            self.count(&format!("postponed: {reason}"));
        }
    }

    fn crashes(&mut self) -> bool {
        let crashes = self.strikes(self.config.faults.crash);
        if crashes {
            self.count("fault: crash");
        }
        crashes
    }

    fn answer(&mut self, origin: Origin, reply: Reply) {
        match origin {
            Origin::Nobody => {
                if reply == Reply::Woken(true) {
                    self.count("woken");
                }
            }
            Origin::Executor { .. } => self.transmit(&Action::Answer(origin, reply)),
            Origin::App { .. } => {
                if self.strikes(self.config.faults.loss) {
                    self.count("fault: lost");
                } else {
                    let delay = self.rng.millis(200);
                    self.after(delay, Action::Answer(origin, reply));
                }
            }
        }
    }

    fn carry_out(&mut self, command: Command) {
        match command {
            Command::SendReport(report) => {
                let unit = pool_unit(&report.pool);
                let message = Message::Pool(pool::Event::Report(report));
                self.transmit(&Action::Arrive(unit, message, Origin::Nobody));
            }
            Command::SendGone(gone) => {
                self.count("gone");
                let unit = pool_unit(&gone.pool);
                let message = Message::Pool(pool::Event::Gone(gone));
                self.transmit(&Action::Arrive(unit, message, Origin::Nobody));
            }
            Command::Dispatch(dispatch) => {
                let graph = &dispatch.graph;
                let key = (graph.id.clone(), graph.incarnation, dispatch.attempt);
                let first = *self.token_keys.entry(key).or_insert(dispatch.token_key);
                if first != dispatch.token_key {
                    self.fail("a repeated dispatch has another token");
                }
                self.transmit(&Action::Dispatched(dispatch));
            }
            Command::Undispatch { .. } => {}
            Command::PushEvents { graph, events, .. } => {
                if events.is_empty() {
                    self.fail("an empty batch of events");
                }
                self.transmit(&Action::Pushed(graph, events));
            }
        }
    }

    fn note_graph(&mut self, notes: &[graph::Note], replies: &[Reply]) {
        use graph::Note;
        for note in notes {
            match note {
                Note::Submitted { .. } => self.count("submitted"),
                Note::Amended { .. } => self.count("amended"),
                Note::Settled { .. } => self.count("settled"),
                Note::Canceled => self.count("canceled"),
                Note::Deleting { .. } => self.count("deleting"),
                Note::Deleted { .. } => self.count("deleted"),
                Note::Started { .. } => self.count("started"),
                Note::Finished { state, .. } => self.count(&format!("finished: {state}")),
                Note::Ended { outcome, .. } => self.count(&format!("ended: {outcome}")),
            }
        }
        for reply in replies {
            match reply {
                Reply::Completed(Err(reason)) => {
                    self.count(&format!("refused: {}", reason.as_str()));
                }
                Reply::Applied { replayed: true, .. } => self.count("replayed"),
                _ => {}
            }
        }
    }

    fn note_pool(&mut self, notes: &[pool::Note]) {
        for note in notes {
            match note {
                pool::Note::Configured => self.count("configured"),
                pool::Note::State(state) => self.count(&format!("pool: {state}")),
                pool::Note::Throttled { .. } => self.count("throttled"),
                pool::Note::Expired { .. } => self.count("expired slot"),
            }
        }
    }
}
