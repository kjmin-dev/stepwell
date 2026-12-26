//! Shared capacity: demand, grants, priorities, fair sharing, throttling and the circuit breaker.
//!
//! A pool is a separate state machine from a graph, because many graphs draw on one pool.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::constants::{
    ATTEMPT_RANGE, CLASSES, MAX_CAPACITY, MAX_RATE, OFFER_AGE, OFFER_REPEAT, RATE_PARTS,
    RATE_RANGE, SLOT_MARGIN, START_WINDOW,
};
use crate::message::{Gone, Grant, GraphRef, Offer, Report};
use crate::model::{
    DemandRow, Millis, Outcome, PoolGraphRow, PoolRow, PoolSlotRow, PoolState, earliest,
};
use crate::transaction::{Context, Step, Unit, UnitId};
use crate::{Name, retry};

/// Time during which further throttling does not reduce the limit again.
const REDUCTION_PAUSE: Millis = 5_000;
/// Time without throttling after which the limit rises.
const RECOVERY_STEP: Millis = 30_000;
/// Consecutive failures of the service that open the circuit breaker.
const FAILURES: u32 = 10;
/// Time after which a probing pool may grant more trials.
const PROBE_STEP: Millis = 60_000;

/// A limit for the number of slots that a pool grants in any period of this length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rate {
    /// Highest number of slots.
    pub slots: u32,
    /// Length of the period.
    pub per_ms: Millis,
}

impl Rate {
    /// Length of the parts whose slots are counted together.
    fn part(self) -> Millis {
        (self.per_ms + RATE_PARTS - 1) / RATE_PARTS
    }

    /// The beginning of the part that contains this moment.
    fn began(self, at: Millis) -> Millis {
        at - at.rem_euclid(self.part())
    }

    /// When no slot of a part belongs to the current period any more.
    fn end(self, began_at: Millis) -> Millis {
        began_at + self.part() + self.per_ms
    }
}

/// Settings of a pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Queue or claim channel for attempts.
    pub route: Name,
    /// Highest number of attempts at the same time.
    pub capacity: u32,
    /// Longest time of an attempt.
    pub max_attempt_ms: Millis,
    /// Slots that are kept free for a class.
    pub reserved: Vec<(u8, u32)>,
    /// Highest number of slots that one owner may have at the same time.
    pub max_per_owner: Option<u32>,
    /// Highest number of slots in a period.
    pub rate: Option<Rate>,
}

impl Settings {
    /// Checks the limits.
    ///
    /// # Errors
    ///
    /// Returns a text that explains what is wrong.
    pub fn check(&self) -> Result<(), String> {
        let (shortest, longest) = ATTEMPT_RANGE;
        if self.capacity > MAX_CAPACITY {
            return Err(format!("capacity has to be between 0 and {MAX_CAPACITY}"));
        }
        if !(shortest..=longest).contains(&self.max_attempt_ms) {
            return Err(format!(
                "max_attempt_ms has to be between {shortest} and {longest}"
            ));
        }
        if self
            .max_per_owner
            .is_some_and(|slots| slots == 0 || slots > MAX_CAPACITY)
        {
            return Err(format!(
                "max_per_owner has to be between 1 and {MAX_CAPACITY}"
            ));
        }
        if let Some(Rate { slots, per_ms }) = self.rate {
            let (shortest, longest) = RATE_RANGE;
            if slots == 0 || slots > MAX_RATE {
                return Err(format!(
                    "the slots of the rate have to be between 1 and {MAX_RATE}"
                ));
            }
            if !(shortest..=longest).contains(&per_ms) {
                return Err(format!(
                    "per_ms of the rate has to be between {shortest} and {longest}"
                ));
            }
        }
        let mut classes = BTreeSet::new();
        for (class, slots) in &self.reserved {
            if *class >= CLASSES {
                return Err(format!("class has to be between 0 and {}", CLASSES - 1));
            }
            if *slots == 0 || *slots > MAX_CAPACITY {
                return Err(format!("slots has to be between 1 and {MAX_CAPACITY}"));
            }
            if !classes.insert(class) {
                return Err(format!("class {class} is reserved more than once"));
            }
        }
        let sum: u32 = self.reserved.iter().map(|(_, slots)| slots).sum();
        if sum > 0 && sum >= self.capacity {
            return Err(format!(
                "the reserved slots add up to {sum}, which has to be less than the capacity {}",
                self.capacity
            ));
        }
        Ok(())
    }
}

/// An incoming message or timer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// Create or change the pool.
    Configure(Settings),
    /// Stop granting slots.
    Stop,
    /// Grant slots again.
    Resume,
    /// A graph describes its demand and its slots.
    Report(Report),
    /// A graph no longer exists.
    Gone(Gone),
    /// The earliest `wake_at` has passed.
    Timer,
    /// A backup was restored.
    Recover,
}

/// A set of rows to read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Load {
    /// All rows of the pool. Of `pool_graph`, only the rows of graphs with demand or slots, and
    /// of the graphs in the list.
    Everything {
        /// Senders of the events. Without a list, all rows of `pool_graph` are read.
        graphs: Option<Vec<Name>>,
    },
}

/// All rows of a pool.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rows {
    /// The pool, if it exists.
    pub pool: Option<PoolRow>,
    /// Reserved slots of each class.
    pub classes: BTreeMap<u8, u32>,
    /// Waiting tasks of each graph and class.
    pub demand: BTreeMap<(Name, u8), DemandRow>,
    /// The last applied report of each graph.
    pub graphs: BTreeMap<Name, PoolGraphRow>,
    /// The turn of each waiting owner.
    pub turns: BTreeMap<Name, i64>,
    /// All slots.
    pub slots: BTreeMap<i64, PoolSlotRow>,
    /// How many slots were granted in each recent part of the period of the rate, by its beginning.
    pub rates: BTreeMap<Millis, u32>,
}

/// A row to insert, update or delete. A `Put` inserts the row or updates the existing one.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs, reason = "the variants name a table and an operation")]
pub enum Change {
    InsertPool(PoolRow),
    UpdatePool(PoolRow),
    PutClass(u8, u32),
    DeleteClass(u8),
    PutDemand(Name, u8, DemandRow),
    DeleteDemand(Name, u8),
    PutGraph(Name, PoolGraphRow),
    DeleteGraph(Name),
    PutTurn(Name, i64),
    DeleteTurn(Name),
    PutSlot(i64, PoolSlotRow),
    DeleteSlot(i64),
    PutRate(Millis, u32),
    DeleteRate(Millis),
}

/// Work for the host after the commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// Deliver a grant to its graph.
    SendGrant(Grant),
}

/// Something that happened, for logs and metrics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Note {
    /// The settings were stored.
    Configured,
    /// The state has changed.
    State(PoolState),
    /// The limit was reduced.
    Throttled {
        /// The new limit.
        working: u32,
    },
    /// The pool took back a slot that its graph never returned.
    Expired {
        /// The graph.
        graph: Name,
    },
}

/// The state of a pool in the protocol.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// The row of the pool.
    pub pool: PoolRow,
    /// Reserved slots of each class.
    pub reserved: Vec<(u8, u32)>,
    /// Slots in use.
    pub used: u32,
    /// Waiting tasks of each class.
    pub waiting: BTreeMap<u8, u32>,
    /// Graphs with waiting tasks or slots.
    pub graphs: u32,
    /// Owners of these graphs.
    pub owners: u32,
    /// How many slots were granted in each part of the period of the rate.
    pub rates: BTreeMap<Millis, u32>,
}

impl Status {
    /// The rate, and how many slots of its current period were granted.
    pub fn rate(&self, now: Millis) -> Option<(Rate, u32)> {
        let rate = self.pool.rate()?;
        let recent = self.rates.iter().filter(|(at, _)| rate.end(**at) > now);
        Some((rate, recent.map(|(_, slots)| slots).sum()))
    }
}

impl PoolRow {
    /// The rate, if the pool has one.
    pub fn rate(&self) -> Option<Rate> {
        let (slots, per_ms) = self.rate_slots.zip(self.rate_ms)?;
        Some(Rate { slots, per_ms })
    }
}

/// The answer to one event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// Nothing to say.
    Done,
    /// The pool after the event.
    Status(Box<Status>),
    /// The settings are invalid.
    Invalid(String),
    /// The pool does not exist.
    NotFound,
}

impl Rows {
    /// Summarizes the rows. Returns nothing if the pool does not exist.
    pub fn status(&self) -> Option<Status> {
        let pool = self.pool.clone()?;
        let mut waiting = BTreeMap::new();
        for ((_, class), row) in &self.demand {
            *waiting.entry(*class).or_insert(0) += row.waiting;
        }
        let demand = self
            .demand
            .iter()
            .map(|((graph, _), row)| (graph, &row.owner));
        let slots = self
            .slots
            .values()
            .map(|slot| (&slot.graph_id, &slot.owner));
        let (graphs, owners): (BTreeSet<_>, BTreeSet<_>) = demand.chain(slots).unzip();
        Some(Status {
            reserved: self
                .classes
                .iter()
                .map(|(class, slots)| (*class, *slots))
                .collect(),
            used: count(self.slots.len()),
            waiting,
            graphs: count(graphs.len()),
            owners: count(owners.len()),
            rates: self.rates.clone(),
            pool,
        })
    }

    /// When the timer has to run next.
    pub fn wake_at(&self) -> Option<Millis> {
        let pool = self.pool.as_ref()?;
        let slots = self
            .slots
            .values()
            .map(|slot| earliest(Some(slot.expires_at), slot.wake_at));
        let own = earliest(pool.state_until, pool.recover_at);
        slots.fold(earliest(own, pool.rate_until), earliest)
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}/{}", self.pool.state, self.used, self.pool.working)
    }
}

/// Whether the graph of a slot has not answered while it could accept the offer.
fn is_unanswered(slot: &PoolSlotRow, now: Millis) -> bool {
    slot.offered && now - slot.granted_at >= OFFER_AGE
}

fn count(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

/// A graph in the queue of its owner: its incarnation, its ID, and the slots it wants.
type Waiting = (Reverse<Millis>, Reverse<Name>, u32);

/// A transaction of a pool.
pub struct Pool {
    id: UnitId,
    context: Context,
    events: Vec<Event>,
    before: Rows,
    rows: Rows,
    loaded: bool,
    /// Graphs that get a grant.
    grants: BTreeMap<Name, PoolGraphRow>,
    notes: Vec<Note>,
}

impl Unit for Pool {
    type Event = Event;
    type Load = Load;
    type Rows = Rows;
    type Change = Change;
    type Command = Command;
    type Reply = Reply;
    type Note = Note;

    fn new(id: UnitId, events: Vec<Event>, context: Context) -> Self {
        Self {
            id,
            context,
            events,
            before: Rows::default(),
            rows: Rows::default(),
            loaded: false,
            grants: BTreeMap::new(),
            notes: Vec::new(),
        }
    }

    fn step(&mut self, rows: Rows) -> Step<Self> {
        if !self.loaded {
            self.loaded = true;
            let mut graphs: Vec<Name> = self
                .events
                .iter()
                .filter_map(|event| match event {
                    Event::Report(report) => Some(report.graph.id.clone()),
                    Event::Gone(gone) => Some(gone.graph.id.clone()),
                    _ => None,
                })
                .collect();
            graphs.sort_unstable();
            graphs.dedup();
            // A recovery deletes all rows, also those that no other event needs.
            let recovers = self.events.contains(&Event::Recover);
            let graphs = (!recovers).then_some(graphs);
            return Step::Load {
                changes: Vec::new(),
                loads: vec![Load::Everything { graphs }],
            };
        }
        self.before = rows.clone();
        self.rows = rows;
        let events = std::mem::take(&mut self.events);
        let wants_status: Vec<bool> = events
            .iter()
            .map(|event| matches!(event, Event::Configure(_) | Event::Stop | Event::Resume))
            .collect();
        let mut closed = Vec::new();
        let mut replies: Vec<Reply> = events
            .into_iter()
            .map(|event| self.apply(event, &mut closed))
            .collect();
        if self.rows.pool.is_some() {
            self.update_turns();
            self.allocate();
        }
        let commands = self.build_grants();
        for graph in closed {
            self.forget(&graph);
        }
        self.update_turns();
        if wants_status.contains(&true)
            && let Some(status) = self.rows.status()
        {
            for (reply, _) in replies
                .iter_mut()
                .zip(wants_status)
                .filter(|(reply, wanted)| *wanted && matches!(reply, Reply::Done))
            {
                *reply = Reply::Status(Box::new(status.clone()));
            }
        }
        Step::Commit {
            changes: changes(&self.before, &self.rows),
            loads: Vec::new(),
            commands,
            replies,
            notes: std::mem::take(&mut self.notes),
        }
    }

    fn last_commands(&mut self, _: Rows) -> Vec<Command> {
        Vec::new()
    }
}

impl Pool {
    /// When the timer has to run next, after the last step.
    pub fn next_timer(&self) -> Option<Millis> {
        self.rows.wake_at()
    }

    fn row(&mut self) -> &mut PoolRow {
        self.rows
            .pool
            .as_mut()
            .expect("the caller has checked that the pool exists")
    }

    fn apply(&mut self, event: Event, closed: &mut Vec<Name>) -> Reply {
        if let Event::Configure(settings) = event {
            return self.configure(settings);
        }
        if self.rows.pool.is_none() {
            return Reply::NotFound;
        }
        match event {
            Event::Configure(_) => {}
            Event::Stop => self.set_state(PoolState::Stopped, None),
            Event::Resume => {
                self.row().failures = 0;
                self.set_state(PoolState::Open, None);
            }
            Event::Report(report) => self.report(report, closed),
            Event::Gone(gone) => {
                let known = self.rows.graphs.get(&gone.graph.id);
                if known.is_some_and(|row| row.incarnation <= gone.graph.incarnation) {
                    self.forget(&gone.graph.id);
                }
            }
            Event::Timer => self.timer(),
            Event::Recover => {
                self.rows.demand.clear();
                self.rows.graphs.clear();
                self.rows.turns.clear();
                self.rows.slots.clear();
            }
        }
        Reply::Done
    }

    fn configure(&mut self, settings: Settings) -> Reply {
        if let Err(message) = settings.check() {
            return Reply::Invalid(message);
        }
        self.rows.classes = settings.reserved.into_iter().collect();
        let old = self.rows.pool.as_ref().and_then(PoolRow::rate);
        if let (Some(old), Some(new)) = (old, settings.rate) {
            self.convert_rate(old, new);
        }
        let rate = settings.rate.map(|rate| (rate.slots, rate.per_ms)).unzip();
        match &mut self.rows.pool {
            Some(pool) => {
                pool.route = settings.route;
                pool.capacity = settings.capacity;
                pool.max_attempt_ms = settings.max_attempt_ms;
                pool.max_per_owner = settings.max_per_owner;
                (pool.rate_slots, pool.rate_ms) = rate;
                pool.working = if pool.recover_at.is_some() {
                    pool.working.min(settings.capacity)
                } else {
                    settings.capacity
                };
            }
            None => {
                self.rows.pool = Some(PoolRow {
                    namespace: self.id.namespace.clone(),
                    pool_id: self.id.name.clone(),
                    route: settings.route,
                    capacity: settings.capacity,
                    working: settings.capacity,
                    max_attempt_ms: settings.max_attempt_ms,
                    max_per_owner: settings.max_per_owner,
                    state: PoolState::Open,
                    state_until: None,
                    failures: 0,
                    throttled_at: None,
                    recover_at: None,
                    epoch_slot: 1,
                    next_slot: 1,
                    next_turn: 1,
                    rate_slots: rate.0,
                    rate_ms: rate.1,
                    rate_until: None,
                });
            }
        }
        self.notes.push(Note::Configured);
        Reply::Done
    }

    fn set_state(&mut self, state: PoolState, until: Option<Millis>) {
        let row = self.row();
        let changed = row.state != state;
        row.state_until = until;
        if changed {
            row.state = state;
            row.epoch_slot = row.next_slot;
            self.notes.push(Note::State(state));
        }
    }

    /// Ends probing. The trials stay in the current epoch, so their outcomes still count.
    fn reopen(&mut self) {
        let row = self.row();
        row.state = PoolState::Open;
        row.state_until = None;
        self.notes.push(Note::State(PoolState::Open));
    }

    /// Deletes everything that belongs to a graph.
    fn forget(&mut self, graph: &Name) {
        self.rows.graphs.remove(graph);
        self.rows.demand.retain(|(id, _), _| id != graph);
        self.rows.slots.retain(|_, slot| slot.graph_id != *graph);
    }

    fn report(&mut self, report: Report, closed: &mut Vec<Name>) {
        let graph = report.graph.id.clone();
        let sender = report.graph.incarnation;
        match self.rows.graphs.get(&graph) {
            Some(known) if known.incarnation > sender => return,
            Some(known) if known.incarnation < sender => self.forget(&graph),
            Some(known) if known.seq >= report.seq => {
                self.grants.insert(graph, *known);
                return;
            }
            _ => {}
        }
        let applied = PoolGraphRow {
            incarnation: sender,
            seq: report.seq,
        };
        self.rows.graphs.insert(graph.clone(), applied);
        self.grants.insert(graph.clone(), applied);
        for (slot, outcome) in report.released {
            if self
                .rows
                .slots
                .get(&slot)
                .is_some_and(|row| row.graph_id == graph)
            {
                self.rows.slots.remove(&slot);
                self.outcome(slot, outcome);
            }
        }
        let held: BTreeSet<i64> = report.held.into_iter().collect();
        self.rows.slots.retain(|no, slot| {
            if slot.graph_id != graph {
                return true;
            }
            if held.contains(no) {
                slot.offered = false;
                slot.wake_at = None;
            }
            slot.offered || held.contains(no)
        });
        let waiting: BTreeMap<u8, u32> = report
            .waiting
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .collect();
        self.rows
            .demand
            .retain(|(id, class), _| *id != graph || waiting.contains_key(class));
        for (class, count) in waiting {
            self.rows
                .demand
                .entry((graph.clone(), class))
                .and_modify(|row| {
                    row.waiting = count;
                    row.owner = report.owner.clone();
                })
                .or_insert_with(|| DemandRow {
                    owner: report.owner.clone(),
                    waiting: count,
                });
        }
        closed.retain(|id| *id != graph);
        if report.closed {
            closed.push(graph);
        }
    }

    fn outcome(&mut self, slot: i64, outcome: Outcome) {
        let now = self.context.now;
        if outcome == Outcome::Throttled {
            let row = self.row();
            row.recover_at = Some(now + RECOVERY_STEP);
            if row
                .throttled_at
                .is_none_or(|at| now - at >= REDUCTION_PAUSE)
            {
                row.throttled_at = Some(now);
                row.working = (row.working * 7 / 10).max(1).min(row.capacity);
                let working = row.working;
                self.notes.push(Note::Throttled { working });
            }
        }
        let row = self.row();
        let probing = row.state == PoolState::Probing;
        let is_older = slot < row.epoch_slot;
        if row.state == PoolState::Stopped || is_older && !probing {
            return;
        }
        match outcome {
            Outcome::Succeeded | Outcome::Throttled | Outcome::Permanent => {
                row.failures = 0;
                if probing {
                    self.reopen();
                }
            }
            Outcome::Transient if probing => {
                row.failures = 0;
                self.reopen();
            }
            Outcome::Unavailable if is_older => row.state_until = Some(now + PROBE_STEP),
            Outcome::Unavailable => {
                row.failures += 1;
                if probing || row.failures >= FAILURES {
                    let until = now + retry::pause(row.failures);
                    self.set_state(PoolState::Tripped, Some(until));
                }
            }
            Outcome::Operator if !is_older => self.set_state(PoolState::Stopped, None),
            Outcome::Lost | Outcome::Timeout | Outcome::Interrupted | Outcome::Unused
                if probing && !is_older =>
            {
                row.state_until = Some(now + PROBE_STEP);
            }
            Outcome::Transient
            | Outcome::Operator
            | Outcome::Lost
            | Outcome::Timeout
            | Outcome::Interrupted
            | Outcome::Unused => {}
        }
    }

    fn timer(&mut self) {
        let now = self.context.now;
        let mut expired = Vec::new();
        self.rows.slots.retain(|_, slot| {
            let keep = slot.expires_at > now;
            if !keep {
                expired.push(slot.graph_id.clone());
            }
            keep
        });
        self.notes
            .extend(expired.into_iter().map(|graph| Note::Expired { graph }));
        let mut repeat = Vec::new();
        for slot in self.rows.slots.values_mut() {
            if slot.offered && slot.wake_at.is_some_and(|at| at <= now) {
                slot.wake_at = Some(now + OFFER_REPEAT);
                repeat.push(slot.graph_id.clone());
            }
        }
        for graph in repeat {
            if let Some(row) = self.rows.graphs.get(&graph) {
                self.grants.insert(graph, *row);
            }
        }
        let row = self.row();
        if row.state_until.is_some_and(|at| at <= now) {
            row.state_until = None;
            if row.state == PoolState::Tripped {
                self.set_state(PoolState::Probing, None);
            }
        }
        let row = self.row();
        if row.recover_at.is_some_and(|at| at <= now) {
            row.working = (row.working + row.capacity.div_ceil(20)).min(row.capacity);
            row.recover_at = (row.working < row.capacity).then_some(now + RECOVERY_STEP);
        }
    }

    /// Gives new owners the last turn and forgets owners that wait for nothing.
    fn update_turns(&mut self) {
        let owners: BTreeSet<Name> = self
            .rows
            .demand
            .values()
            .map(|row| row.owner.clone())
            .collect();
        self.rows.turns.retain(|owner, _| owners.contains(owner));
        for owner in owners {
            if !self.rows.turns.contains_key(&owner) {
                let row = self.row();
                let turn = row.next_turn;
                row.next_turn += 1;
                self.rows.turns.insert(owner, turn);
            }
        }
    }

    /// The free slots, how many of them the state allows to grant now, and whether that is the
    /// first trial of a probing pool. Opens a probing pool that needs no further trials.
    fn allowance(&mut self) -> (u32, u32, bool) {
        let used = count(self.rows.slots.len());
        let now = self.context.now;
        let row = self.row();
        let free = row.working.saturating_sub(used);
        let (state, epoch_slot) = (row.state, row.epoch_slot);
        let has_waited = row.state_until.is_none_or(|at| at <= now);
        match state {
            PoolState::Open => return (free, free, false),
            PoolState::Tripped | PoolState::Stopped => return (free, 0, false),
            PoolState::Probing => {}
        }
        let trials = self.rows.slots.range(epoch_slot..).map(|(_, slot)| slot);
        let mut trials = trials.filter(|slot| !is_unanswered(slot, now));
        let number = count(trials.clone().count());
        if number == 0 {
            (free, 1, true)
        } else if !has_waited || trials.any(|slot| slot.offered) {
            (free, 0, false)
        } else if free <= number {
            self.reopen();
            (free, free, false)
        } else {
            (free, number, false)
        }
    }

    /// Offers a new slot to a graph and sends its owner to the end of the line. Returns the new
    /// turn of the owner.
    fn offer(&mut self, graph: Name, class: u8, owner: Name) -> i64 {
        let now = self.context.now;
        let row = self.row();
        let (slot, turn) = (row.next_slot, row.next_turn);
        row.next_slot += 1;
        row.next_turn += 1;
        if row.state == PoolState::Probing {
            row.state_until = Some(now + PROBE_STEP);
        }
        let expires_at = now + START_WINDOW + row.max_attempt_ms + SLOT_MARGIN;
        if let Some(rate) = row.rate() {
            *self.rows.rates.entry(rate.began(now)).or_default() += 1;
        }
        self.rows.turns.insert(owner.clone(), turn);
        if let Some(row) = self.rows.graphs.get(&graph) {
            self.grants.insert(graph.clone(), *row);
        }
        self.rows.slots.insert(
            slot,
            PoolSlotRow {
                graph_id: graph,
                class,
                owner,
                offered: true,
                granted_at: now,
                expires_at,
                wake_at: Some(now + OFFER_REPEAT),
            },
        );
        turn
    }

    /// Counts the slots of the old period in the parts of a new one. If the new parts are shorter,
    /// the moment of each slot is not known any more, so all of them count as the latest ones.
    fn convert_rate(&mut self, old: Rate, new: Rate) {
        if new.part() >= old.part() {
            return;
        }
        let now = self.context.now;
        for (began_at, slots) in std::mem::take(&mut self.rows.rates) {
            let last = (began_at + old.part() - 1).min(now.max(began_at));
            *self.rows.rates.entry(new.began(last)).or_default() += slots;
        }
    }

    /// How many slots the rate allows now. Forgets the parts that belong to no current period.
    fn rate_left(&mut self) -> Option<u32> {
        let now = self.context.now;
        let Some(rate) = self.row().rate() else {
            self.rows.rates.clear();
            return None;
        };
        // A part that begins in the future comes from a clock that was wrong.
        let is_current = |at: Millis| rate.end(at) > now && at <= now + rate.per_ms;
        self.rows.rates.retain(|at, _| is_current(*at));
        let granted: u32 = self.rows.rates.values().sum();
        Some(rate.slots.saturating_sub(granted))
    }

    /// Hands out free slots, as many as the state of the pool and its rate allow.
    fn allocate(&mut self) {
        let (free, allowed, is_first_trial) = self.allowance();
        let left = self.rate_left();
        let before = self.row().next_slot;
        let most = allowed.min(left.unwrap_or(u32::MAX));
        if free.min(most) > 0 {
            self.hand_out(free, most, is_first_trial);
        }
        let granted = u32::try_from(self.row().next_slot - before).unwrap_or(u32::MAX);
        let is_held_back = free.min(allowed) > 0
            && left.is_some_and(|left| granted >= left)
            && !self.rows.demand.is_empty();
        let first = self.rows.rates.keys().next().copied();
        let row = self.row();
        let next = row.rate().zip(first).map(|(rate, at)| rate.end(at));
        row.rate_until = next.filter(|_| is_held_back);
    }

    /// Hands out slots by class, then by the turn of the owner, then by the age of the graph.
    /// Leaves out owners that already have as many slots as one owner may have.
    fn hand_out(&mut self, mut free: u32, mut allowed: u32, is_first_trial: bool) {
        let now = self.context.now;
        let row = self.row();
        let limit = row.max_per_owner.unwrap_or(u32::MAX);
        let (working, capacity) = (row.working, row.capacity.max(1));
        let mut in_class = [0u32; CLASSES as usize];
        let mut by_owner: BTreeMap<Name, u32> = BTreeMap::new();
        let mut offers: BTreeMap<(Name, u8), u32> = BTreeMap::new();
        // A graph that does not answer would get one slot after the other and use none of them.
        let mut silent: BTreeSet<Name> = BTreeSet::new();
        for slot in self.rows.slots.values() {
            if is_unanswered(slot, now) {
                silent.insert(slot.graph_id.clone());
            }
            in_class[usize::from(slot.class)] += 1;
            *by_owner.entry(slot.owner.clone()).or_default() += 1;
            if slot.offered {
                *offers
                    .entry((slot.graph_id.clone(), slot.class))
                    .or_default() += 1;
            }
        }
        let mut kept_free = 0;
        for class in 0..CLASSES {
            // Graphs that still want a slot, as a queue for each owner. The next graph is last.
            let mut queues: BTreeMap<Name, Vec<Waiting>> = BTreeMap::new();
            for ((graph, of), row) in &self.rows.demand {
                let open = offers.get(&(graph.clone(), class)).copied().unwrap_or(0);
                if *of == class && row.waiting > open && !silent.contains(graph) {
                    let entry = (
                        Reverse(self.rows.graphs[graph].incarnation),
                        Reverse(graph.clone()),
                        row.waiting - open,
                    );
                    queues.entry(row.owner.clone()).or_default().push(entry);
                }
            }
            for queue in queues.values_mut() {
                queue.sort_unstable();
            }
            let mut line: BTreeSet<(i64, Name)> = queues
                .keys()
                .filter(|owner| by_owner.get(*owner).is_none_or(|slots| *slots < limit))
                .map(|owner| (self.rows.turns[owner], owner.clone()))
                .collect();
            while allowed > 0 && free > kept_free {
                let Some((_, owner)) = line.pop_first() else {
                    break;
                };
                let queue = queues
                    .get_mut(&owner)
                    .expect("every owner in line has a queue");
                let (_, Reverse(graph), wanted) =
                    queue.last_mut().expect("a queue in line is not empty");
                let graph = graph.clone();
                *wanted -= 1;
                if *wanted == 0 {
                    queue.pop();
                }
                let has_more = !queue.is_empty();
                let turn = self.offer(graph, class, owner.clone());
                let slots = by_owner.entry(owner.clone()).or_default();
                *slots += 1;
                if has_more && *slots < limit {
                    line.insert((turn, owner));
                }
                in_class[usize::from(class)] += 1;
                free -= 1;
                allowed -= 1;
            }
            if !is_first_trial {
                // A pool that was throttled keeps its reserved slots in proportion. Otherwise they
                // could be all that is left, and nobody else would get one.
                let reserved = self.rows.classes.get(&class).copied().unwrap_or(0);
                let reserved = reserved * working / capacity;
                kept_free += reserved.saturating_sub(in_class[usize::from(class)]);
            }
        }
    }

    fn build_grants(&mut self) -> Vec<Command> {
        let Some(pool) = &self.rows.pool else {
            return Vec::new();
        };
        let mut offers: BTreeMap<&Name, Vec<Offer>> = BTreeMap::new();
        for (no, slot) in self.rows.slots.iter().filter(|(_, slot)| slot.offered) {
            offers.entry(&slot.graph_id).or_default().push(Offer {
                slot: *no,
                class: slot.class,
                expires_at: slot.expires_at,
            });
        }
        std::mem::take(&mut self.grants)
            .into_iter()
            .map(|(graph, row)| {
                Command::SendGrant(Grant {
                    pool: self.id.name.clone(),
                    acked_seq: row.seq,
                    route: pool.route.clone(),
                    max_attempt_ms: pool.max_attempt_ms,
                    offers: offers.remove(&graph).unwrap_or_default(),
                    graph: GraphRef {
                        namespace: self.id.namespace.clone(),
                        id: graph,
                        incarnation: row.incarnation,
                    },
                })
            })
            .collect()
    }
}

/// The changes that turn one state into the other.
fn changes(before: &Rows, after: &Rows) -> Vec<Change> {
    let mut out = Vec::new();
    match (&before.pool, &after.pool) {
        (None, Some(row)) => out.push(Change::InsertPool(row.clone())),
        (Some(old), Some(new)) if old != new => out.push(Change::UpdatePool(new.clone())),
        _ => {}
    }
    compare(
        &before.classes,
        &after.classes,
        &mut out,
        |class, row| match row {
            Some(slots) => Change::PutClass(*class, *slots),
            None => Change::DeleteClass(*class),
        },
    );
    compare(
        &before.demand,
        &after.demand,
        &mut out,
        |(graph, class), row| match row {
            Some(row) => Change::PutDemand(graph.clone(), *class, row.clone()),
            None => Change::DeleteDemand(graph.clone(), *class),
        },
    );
    compare(
        &before.graphs,
        &after.graphs,
        &mut out,
        |graph, row| match row {
            Some(row) => Change::PutGraph(graph.clone(), *row),
            None => Change::DeleteGraph(graph.clone()),
        },
    );
    compare(
        &before.turns,
        &after.turns,
        &mut out,
        |owner, turn| match turn {
            Some(turn) => Change::PutTurn(owner.clone(), *turn),
            None => Change::DeleteTurn(owner.clone()),
        },
    );
    compare(&before.slots, &after.slots, &mut out, |no, row| match row {
        Some(row) => Change::PutSlot(*no, row.clone()),
        None => Change::DeleteSlot(*no),
    });
    compare(
        &before.rates,
        &after.rates,
        &mut out,
        |at, slots| match slots {
            Some(slots) => Change::PutRate(*at, *slots),
            None => Change::DeleteRate(*at),
        },
    );
    out
}

fn compare<K: Ord, V: PartialEq>(
    before: &BTreeMap<K, V>,
    after: &BTreeMap<K, V>,
    out: &mut Vec<Change>,
    change: impl Fn(&K, Option<&V>) -> Change,
) {
    out.extend(
        before
            .keys()
            .filter(|key| !after.contains_key(*key))
            .map(|key| change(key, None)),
    );
    out.extend(
        after
            .iter()
            .filter(|(key, row)| before.get(*key) != Some(*row))
            .map(|(key, row)| change(key, Some(row))),
    );
}

#[cfg(test)]
mod tests;
