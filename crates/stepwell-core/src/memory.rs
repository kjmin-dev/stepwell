//! Storage in memory. It is the reference for every database and serves tests of applications.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::constants::PAGE_BYTES;
use crate::graph::{self, DepRow, Graph};
use crate::hash::Hash;
use crate::model::{
    AttemptRow, BodyRow, Condition, EdgeRow, EventRow, GraphRow, GraphSlotRow, LinkRow, Millis,
    TaskRow, TaskState, earliest,
};
use crate::pool::{self, Pool};
use crate::{Context, Name, Step, Unit, UnitId};

/// All rows of a graph.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GraphData {
    /// The graph, if it exists.
    pub graph: Option<GraphRow>,
    /// Request hash and time of each revision.
    pub revisions: BTreeMap<u32, (Hash, Millis)>,
    /// Tasks.
    pub tasks: BTreeMap<u32, TaskRow>,
    /// Payloads, results and errors.
    pub bodies: BTreeMap<u32, BodyRow>,
    /// Edges by child and parent.
    pub edges: BTreeMap<(u32, u32), Condition>,
    /// Attempts by task and number.
    pub attempts: BTreeMap<(u32, u32), AttemptRow>,
    /// Slots.
    pub slots: BTreeMap<(Name, i64), GraphSlotRow>,
    /// Pool links.
    pub links: BTreeMap<Name, LinkRow>,
    /// Events that were not acknowledged.
    pub events: BTreeMap<i64, EventRow>,
}

/// All rows of a pool.
pub type PoolData = pool::Rows;

/// What a committed transaction leaves to do.
#[derive(Debug)]
pub struct Committed<U: Unit> {
    /// Work for the host.
    pub commands: Vec<U::Command>,
    /// One reply for each event.
    pub replies: Vec<U::Reply>,
    /// What happened.
    pub notes: Vec<U::Note>,
    /// When the timer has to run next.
    pub wake_at: Option<Millis>,
}

/// Rows that can be read and changed the way a state machine asks for.
pub trait Data<U: Unit>: Clone + Default {
    /// Reads rows.
    fn load(&self, loads: &[U::Load]) -> U::Rows;
    /// Applies changes in their order.
    fn write(&mut self, changes: Vec<U::Change>);
    /// When the timer has to run next.
    fn wake_at(&self) -> Option<Millis>;
}

/// Runs events in one transaction.
pub fn transact<U: Unit, D: Data<U>>(
    data: &mut D,
    id: UnitId,
    events: Vec<U::Event>,
    context: Context,
) -> Committed<U> {
    let mut unit = U::new(id, events, context);
    let mut rows = U::Rows::default();
    loop {
        match unit.step(rows) {
            Step::Load { changes, loads } => {
                data.write(changes);
                rows = data.load(&loads);
            }
            Step::Commit {
                changes,
                loads,
                mut commands,
                replies,
                notes,
            } => {
                data.write(changes);
                commands.extend(unit.last_commands(data.load(&loads)));
                return Committed {
                    commands,
                    replies,
                    notes,
                    wake_at: data.wake_at(),
                };
            }
        }
    }
}

/// The first items, up to and including the one that exceeds the limit. This is what a storage
/// reads at most, and then the caller decides which items fit.
fn until<T>(
    items: impl Iterator<Item = T>,
    limit: usize,
    size: impl Fn(&T) -> usize,
) -> impl Iterator<Item = T> {
    let mut bytes = 0;
    items.take_while(move |item| {
        let is_wanted = bytes <= limit;
        bytes += size(item);
        is_wanted
    })
}

impl GraphData {
    /// The number of tasks in each state, in the order of the codes.
    pub fn counts(&self) -> [u32; 9] {
        let mut counts = [0; 9];
        for task in self.tasks.values() {
            counts[task.state as usize] += 1;
        }
        counts
    }

    /// The task with this key.
    pub fn task(&self, key: &str) -> Option<&TaskRow> {
        self.tasks.values().find(|task| &*task.task_key == key)
    }

    /// The dependencies of a task in the order of their keys.
    pub fn deps(&self, child: u32) -> Vec<DepRow> {
        let mut deps: Vec<DepRow> = self
            .edges
            .range((child, 0)..=(child, u32::MAX))
            .map(|((_, parent), on)| {
                let parent = &self.tasks[parent];
                DepRow {
                    child,
                    key: parent.task_key.clone(),
                    on: *on,
                    state: parent.state,
                    digest: parent.result_digest,
                }
            })
            .collect();
        deps.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        deps
    }

    fn live(&self, rows: &mut graph::Rows) {
        for slot in self
            .slots
            .values()
            .filter(|slot| slot.released_seq.is_none())
        {
            self.slot_with_attempt(slot, rows);
        }
    }

    fn slot_with_attempt(&self, slot: &GraphSlotRow, rows: &mut graph::Rows) {
        rows.slots.push(slot.clone());
        if let (Some(task), Some(attempt)) = (slot.task_no, slot.attempt) {
            rows.attempts
                .extend(self.attempts.get(&(task, attempt)).cloned());
        }
    }

    fn current(&self, task: &TaskRow, rows: &mut graph::Rows) {
        if let Some(attempt) = task.last_attempt {
            self.attempt(task.task_no, attempt, rows);
        }
    }

    fn attempt(&self, task: u32, attempt: u32, rows: &mut graph::Rows) {
        if let Some(row) = self.attempts.get(&(task, attempt)) {
            rows.attempts.push(row.clone());
            rows.slots
                .extend(self.slots.get(&(row.pool_id.clone(), row.slot_no)).cloned());
        }
    }

    fn dependents(&self, parent: u32, rows: &mut graph::Rows) {
        for ((child, _), on) in self.edges.iter().filter(|((_, id), _)| *id == parent) {
            rows.edges.push(EdgeRow {
                child: *child,
                parent,
                on: *on,
            });
            rows.tasks.push(self.tasks[child].clone());
        }
    }
}

impl Data<Graph> for GraphData {
    #[allow(clippy::too_many_lines, reason = "one arm for each kind of load")]
    fn load(&self, loads: &[graph::Load]) -> graph::Rows {
        use graph::Load;
        let mut rows = graph::Rows::default();
        for load in loads {
            match load {
                Load::Graph => {
                    rows.graph.clone_from(&self.graph);
                    rows.links.extend(self.links.values().cloned());
                }
                Load::Revision(revision) => rows.revisions.extend(
                    self.revisions
                        .get(revision)
                        .map(|(hash, _)| (*revision, *hash)),
                ),
                Load::Everything => {
                    rows.tasks.extend(self.tasks.values().cloned());
                    rows.edges
                        .extend(self.edges.iter().map(|((child, parent), on)| EdgeRow {
                            child: *child,
                            parent: *parent,
                            on: *on,
                        }));
                    self.live(&mut rows);
                }
                Load::Unfinished => {
                    let open = self.tasks.values().filter(|task| !task.state.is_finished());
                    rows.tasks.extend(open.cloned());
                    self.live(&mut rows);
                }
                Load::Attempt {
                    task,
                    attempt,
                    body,
                    checkpoint,
                    dependents,
                } => {
                    let Some(row) = self.task(task) else { continue };
                    let no = row.task_no;
                    self.attempt(no, *attempt, &mut rows);
                    self.current(row, &mut rows);
                    if *body {
                        rows.payloads.push((no, self.bodies[&no].payload.clone()));
                        let count = self.edges.range((no, 0)..=(no, u32::MAX)).count();
                        rows.dep_counts
                            .push((no, u32::try_from(count).unwrap_or(u32::MAX)));
                    }
                    if let Some(saved) = &self.bodies[&no].checkpoint
                        && (*body || *checkpoint)
                    {
                        let value = body.then(|| saved.value.clone());
                        rows.checkpoints
                            .push((no, saved.generation, saved.number, value));
                    }
                    if *dependents {
                        self.dependents(no, &mut rows);
                    }
                    rows.tasks.push(row.clone());
                }
                Load::Dependents(parents) => {
                    for parent in parents {
                        self.dependents(*parent, &mut rows);
                    }
                }
                Load::Resolve(tasks) => {
                    for task in tasks {
                        rows.deps.extend(self.deps(*task));
                    }
                }
                Load::Results { tasks, bytes } => {
                    let results = tasks.iter().filter_map(|no| {
                        let result = self.bodies.get(no)?.result.clone()?;
                        Some((*no, result))
                    });
                    rows.results
                        .extend(until(results, *bytes, |(_, result)| result.len()));
                }
                Load::Ready { pool, classes } => {
                    let released =
                        |slot: &&GraphSlotRow| slot.pool_id == *pool && slot.released_seq.is_some();
                    rows.slots
                        .extend(self.slots.values().filter(released).cloned());
                    for (class, limit) in classes {
                        let ready = self.tasks.values().filter(|task| {
                            task.state == TaskState::Ready
                                && task.pool_id == *pool
                                && task.class == *class
                        });
                        rows.tasks.extend(ready.take(*limit as usize).cloned());
                    }
                }
                Load::Due { now, limit } => {
                    let limit = *limit as usize;
                    let due = |at: Option<Millis>| at.is_some_and(|at| at <= *now);
                    let mut tasks: Vec<&TaskRow> = self
                        .tasks
                        .values()
                        .filter(|task| due(task.wake_at))
                        .collect();
                    tasks.sort_by_key(|task| task.wake_at);
                    for task in tasks.into_iter().take(limit) {
                        self.current(task, &mut rows);
                        rows.tasks.push(task.clone());
                    }
                    let slots = self.slots.values().filter(|slot| due(slot.wake_at));
                    for slot in slots.take(limit) {
                        self.slot_with_attempt(slot, &mut rows);
                    }
                }
                Load::Reports { pools, cap } => {
                    for pool in pools {
                        let own = self.slots.values().filter(|slot| slot.pool_id == *pool);
                        rows.slots.extend(own.cloned());
                        let mut counts = BTreeMap::new();
                        for task in self.tasks.values() {
                            if task.state == TaskState::Ready && task.pool_id == *pool {
                                *counts.entry(task.class).or_insert(0) += 1;
                            }
                        }
                        rows.ready_counts.extend(
                            counts
                                .into_iter()
                                .map(|(class, count)| (pool.clone(), class, count.min(*cap))),
                        );
                    }
                }
                Load::Counts => {
                    rows.state_counts
                        .extend(TaskState::ALL.iter().copied().zip(self.counts()));
                }
                Load::LiveSlots => {
                    let live = self
                        .slots
                        .values()
                        .filter(|slot| slot.released_seq.is_none());
                    rows.live_slots = u32::try_from(live.count()).unwrap_or(u32::MAX);
                }
                Load::Events { limit } => {
                    let events = self.events.values().take(*limit as usize).cloned();
                    rows.events
                        .extend(until(events, PAGE_BYTES, EventRow::json_len));
                }
            }
        }
        rows
    }

    fn write(&mut self, changes: Vec<graph::Change>) {
        use graph::Change;
        for change in changes {
            match change {
                Change::InsertGraph(row) => {
                    assert!(self.graph.is_none(), "the graph exists");
                    self.graph = Some(row);
                }
                Change::UpdateGraph(row) => self.graph = Some(row),
                Change::InsertRevision {
                    revision,
                    request_hash,
                    applied_at,
                } => {
                    let old = self.revisions.insert(revision, (request_hash, applied_at));
                    assert!(old.is_none(), "revision {revision} exists");
                }
                Change::DeleteTask(no) => {
                    self.tasks.remove(&no);
                    self.bodies.remove(&no);
                    self.edges.retain(|(child, _), _| *child != no);
                    self.attempts.retain(|(task, _), _| *task != no);
                }
                Change::InsertTask(row, payload) => {
                    let no = row.task_no;
                    self.bodies.insert(
                        no,
                        BodyRow {
                            payload,
                            result: None,
                            error: None,
                            checkpoint: None,
                        },
                    );
                    let old = self.tasks.insert(no, row);
                    assert!(old.is_none(), "task {no} exists");
                }
                Change::UpdateTaskSpec(row) => {
                    self.tasks.insert(row.task_no, row);
                }
                Change::UpdateTask { row, timer } => {
                    let old = self.tasks.insert(row.task_no, row.clone());
                    let is_same = old.is_some_and(|old| old.wake_at == row.wake_at);
                    assert!(timer || is_same, "the timer of {} is lost", row.task_no);
                }
                Change::SetPayload(no, payload) => {
                    self.bodies.get_mut(&no).expect("the task exists").payload = payload;
                }
                Change::UpdateDepsLeft(no, left) => {
                    self.tasks.get_mut(&no).expect("the task exists").deps_left = left;
                }
                Change::DeleteEdges(no) => self.edges.retain(|(child, _), _| *child != no),
                Change::InsertEdge(edge) => {
                    self.edges.insert((edge.child, edge.parent), edge.on);
                }
                Change::SetResult(no, result) => {
                    let body = self.bodies.get_mut(&no).expect("the task exists");
                    body.result = Some(result);
                    body.checkpoint = None;
                }
                Change::SetCheckpoint(no, checkpoint) => {
                    let body = self.bodies.get_mut(&no).expect("the task exists");
                    body.checkpoint = Some(checkpoint);
                }
                Change::SetError(no, error) => {
                    let body = self.bodies.get_mut(&no).expect("the task exists");
                    body.error = Some(error);
                    body.checkpoint = None;
                }
                Change::InsertAttempt(row) => {
                    let old = self.attempts.insert((row.task_no, row.attempt), row);
                    assert!(old.is_none(), "the attempt exists");
                }
                Change::UpdateAttempt(row) => {
                    self.attempts.insert((row.task_no, row.attempt), row);
                }
                Change::DeleteAttempt(task, attempt) => {
                    self.attempts.remove(&(task, attempt));
                }
                Change::InsertSlot(row) => {
                    let old = self.slots.insert((row.pool_id.clone(), row.slot_no), row);
                    assert!(old.is_none(), "the slot exists");
                }
                Change::UpdateSlot(row) => {
                    self.slots.insert((row.pool_id.clone(), row.slot_no), row);
                }
                Change::DeleteSlot(pool, slot) => {
                    self.slots.remove(&(pool, slot));
                }
                Change::DeleteAllSlots => self.slots.clear(),
                Change::PutLink(row) => {
                    self.links.insert(row.pool_id.clone(), row);
                }
                Change::InsertEvent(row) => {
                    let old = self.events.insert(row.seq, row);
                    assert!(old.is_none(), "the event exists");
                }
                Change::DeleteEvents(up_to) => self.events = self.events.split_off(&(up_to + 1)),
                Change::Erase => *self = Self::default(),
            }
        }
    }

    fn wake_at(&self) -> Option<Millis> {
        let own = self.graph.as_ref()?.wake_at();
        let tasks = self.tasks.values().map(|row| row.wake_at);
        let slots = self.slots.values().map(|row| row.wake_at);
        let links = self.links.values().map(|row| row.wake_at);
        tasks.chain(slots).chain(links).fold(own, earliest)
    }
}

impl Data<Pool> for PoolData {
    fn load(&self, loads: &[pool::Load]) -> PoolData {
        let mut rows = self.clone();
        for pool::Load::Everything { graphs } in loads {
            let Some(graphs) = graphs else { continue };
            rows.graphs.retain(|id, _| {
                graphs.contains(id)
                    || self.demand.keys().any(|(graph, _)| graph == id)
                    || self.slots.values().any(|slot| slot.graph_id == *id)
            });
        }
        rows
    }

    fn write(&mut self, changes: Vec<pool::Change>) {
        use pool::Change;
        for change in changes {
            match change {
                Change::InsertPool(row) | Change::UpdatePool(row) => self.pool = Some(row),
                Change::PutClass(class, slots) => drop(self.classes.insert(class, slots)),
                Change::DeleteClass(class) => drop(self.classes.remove(&class)),
                Change::PutDemand(graph, class, row) => {
                    self.demand.insert((graph, class), row);
                }
                Change::DeleteDemand(graph, class) => drop(self.demand.remove(&(graph, class))),
                Change::PutGraph(graph, row) => drop(self.graphs.insert(graph, row)),
                Change::DeleteGraph(graph) => drop(self.graphs.remove(&graph)),
                Change::PutTurn(owner, turn) => drop(self.turns.insert(owner, turn)),
                Change::DeleteTurn(owner) => drop(self.turns.remove(&owner)),
                Change::PutSlot(no, row) => drop(self.slots.insert(no, row)),
                Change::DeleteSlot(no) => drop(self.slots.remove(&no)),
                Change::PutRate(at, slots) => drop(self.rates.insert(at, slots)),
                Change::DeleteRate(at) => drop(self.rates.remove(&at)),
            }
        }
    }

    fn wake_at(&self) -> Option<Millis> {
        Self::wake_at(self)
    }
}

/// All graphs and pools of an engine in memory.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Memory {
    /// Graphs that have rows.
    pub graphs: BTreeMap<UnitId, Arc<GraphData>>,
    /// Pools that have rows.
    pub pools: BTreeMap<UnitId, PoolData>,
}

impl Memory {
    /// Runs events of a graph.
    pub fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
    ) -> Committed<Graph> {
        let data = self.graphs.entry(id.clone()).or_default();
        let committed = transact(Arc::make_mut(data), id.clone(), events, context);
        if data.graph.is_none() {
            self.graphs.remove(id);
        }
        committed
    }

    /// Runs events of a pool.
    pub fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
    ) -> Committed<Pool> {
        let data = self.pools.entry(id.clone()).or_default();
        let committed = transact(data, id.clone(), events, context);
        if data.pool.is_none() {
            self.pools.remove(id);
        }
        committed
    }
}
