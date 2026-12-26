//! The rows that a transaction has read, with a record of what changed.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::types::{Change, Rows};
use crate::Name;
use crate::hash::Hash;
use crate::model::{
    AttemptRow, Bytes, Checkpoint, Condition, EdgeRow, EventRow, GraphRow, GraphSlotRow, LinkRow,
    Millis, TaskRow, TaskState,
};

/// How much of a row has to be written.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Dirty {
    No,
    Counter,
    State,
    Spec,
    New,
}

struct Cell<T> {
    row: T,
    dirty: Dirty,
}

impl<T> Cell<T> {
    fn clean(row: T) -> Self {
        Self {
            row,
            dirty: Dirty::No,
        }
    }

    fn mark(&mut self, dirty: Dirty) -> &mut T {
        self.dirty = self.dirty.max(dirty);
        &mut self.row
    }
}

#[derive(Default)]
pub(super) struct Work {
    graph: Option<Cell<GraphRow>>,
    tasks: BTreeMap<u32, Cell<TaskRow>>,
    by_key: HashMap<Name, u32>,
    /// The stored `wake_at` of each known task.
    timers: HashMap<u32, Option<Millis>>,
    attempts: BTreeMap<(u32, u32), Cell<AttemptRow>>,
    slots: BTreeMap<(Name, i64), Cell<GraphSlotRow>>,
    links: BTreeMap<Name, Cell<LinkRow>>,
    /// Edges that were read, by child and by parent.
    pub edges: BTreeMap<u32, BTreeMap<u32, Condition>>,
    pub dependents: BTreeMap<u32, BTreeSet<u32>>,
    pub payloads: HashMap<u32, Bytes>,
    /// Generation, number, and the value if it is known.
    checkpoints: HashMap<u32, (u32, u32, Option<Bytes>)>,
    new_payloads: BTreeMap<u32, Bytes>,
    first: Vec<Change>,
    after_tasks: Vec<Change>,
    last: Vec<Change>,
    /// Number of changed rows in this transaction so far.
    pub written: usize,
}

impl Work {
    /// Adds rows. Rows that are already known win, because they may have been changed.
    pub fn absorb(&mut self, rows: &mut Rows) {
        if self.graph.is_none() {
            self.graph = rows.graph.take().map(Cell::clean);
        }
        for row in rows.links.drain(..) {
            self.links
                .entry(row.pool_id.clone())
                .or_insert_with(|| Cell::clean(row));
        }
        for row in rows.tasks.drain(..) {
            self.by_key.insert(row.task_key.clone(), row.task_no);
            self.timers.entry(row.task_no).or_insert(row.wake_at);
            self.tasks
                .entry(row.task_no)
                .or_insert_with(|| Cell::clean(row));
        }
        for row in rows.edges.drain(..) {
            self.dependents
                .entry(row.parent)
                .or_default()
                .insert(row.child);
            self.edges
                .entry(row.child)
                .or_default()
                .insert(row.parent, row.on);
        }
        for row in rows.attempts.drain(..) {
            self.attempts
                .entry((row.task_no, row.attempt))
                .or_insert_with(|| Cell::clean(row));
        }
        for row in rows.slots.drain(..) {
            self.slots
                .entry((row.pool_id.clone(), row.slot_no))
                .or_insert_with(|| Cell::clean(row));
        }
        self.payloads.extend(rows.payloads.drain(..));
        for (no, generation, number, value) in rows.checkpoints.drain(..) {
            let known = self.checkpoints.get(&no);
            if known.is_none_or(|(_, _, value)| value.is_none()) {
                self.checkpoints.insert(no, (generation, number, value));
            }
        }
    }

    pub fn graph(&self) -> Option<&GraphRow> {
        self.graph.as_ref().map(|cell| &cell.row)
    }

    pub fn graph_mut(&mut self) -> &mut GraphRow {
        self.graph
            .as_mut()
            .expect("the graph was loaded")
            .mark(Dirty::State)
    }

    pub fn create_graph(&mut self, row: GraphRow) {
        self.graph = Some(Cell {
            row,
            dirty: Dirty::New,
        });
    }

    pub fn tasks(&self) -> impl Iterator<Item = &TaskRow> {
        self.tasks.values().map(|cell| &cell.row)
    }

    pub fn task_no(&self, key: &str) -> Option<u32> {
        self.by_key.get(key).copied()
    }

    pub fn task(&self, no: u32) -> Option<&TaskRow> {
        self.tasks.get(&no).map(|cell| &cell.row)
    }

    /// A known task, to change its scheduling columns.
    pub fn task_mut(&mut self, no: u32) -> &mut TaskRow {
        self.tasks
            .get_mut(&no)
            .expect("the task was loaded")
            .mark(Dirty::State)
    }

    /// A known task, to change its definition.
    pub fn task_spec_mut(&mut self, no: u32) -> &mut TaskRow {
        self.tasks
            .get_mut(&no)
            .expect("the task was loaded")
            .mark(Dirty::Spec)
    }

    pub fn set_deps_left(&mut self, no: u32, deps_left: u32) {
        let cell = self.tasks.get_mut(&no).expect("the task was loaded");
        cell.mark(Dirty::Counter).deps_left = deps_left;
    }

    pub fn insert_task(&mut self, row: TaskRow, payload: Bytes) {
        self.by_key.insert(row.task_key.clone(), row.task_no);
        self.new_payloads.insert(row.task_no, payload);
        self.tasks.insert(
            row.task_no,
            Cell {
                row,
                dirty: Dirty::New,
            },
        );
    }

    pub fn delete_task(&mut self, no: u32) {
        if let Some(cell) = self.tasks.remove(&no) {
            self.by_key.remove(&cell.row.task_key);
            self.timers.remove(&no);
        }
        self.attempts.retain(|(task, _), _| *task != no);
        self.first.push(Change::DeleteTask(no));
    }

    pub fn set_payload(&mut self, no: u32, payload: Bytes) {
        self.payloads.remove(&no);
        self.new_payloads.insert(no, payload);
    }

    /// Replaces the edges to the dependencies of a task.
    pub fn set_edges(&mut self, child: u32, replace: bool, edges: &[EdgeRow]) {
        if replace {
            self.after_tasks.push(Change::DeleteEdges(child));
        }
        self.after_tasks
            .extend(edges.iter().copied().map(Change::InsertEdge));
    }

    pub fn attempt(&self, task: u32, attempt: u32) -> Option<&AttemptRow> {
        self.attempts.get(&(task, attempt)).map(|cell| &cell.row)
    }

    pub fn attempt_mut(&mut self, task: u32, attempt: u32) -> &mut AttemptRow {
        self.attempts
            .get_mut(&(task, attempt))
            .expect("the attempt was loaded")
            .mark(Dirty::State)
    }

    pub fn attempts(&self) -> impl Iterator<Item = &AttemptRow> {
        self.attempts.values().map(|cell| &cell.row)
    }

    pub fn insert_attempt(&mut self, row: AttemptRow) {
        self.attempts.insert(
            (row.task_no, row.attempt),
            Cell {
                row,
                dirty: Dirty::New,
            },
        );
    }

    pub fn delete_attempt(&mut self, task: u32, attempt: u32) {
        self.attempts.remove(&(task, attempt));
        self.first.push(Change::DeleteAttempt(task, attempt));
    }

    pub fn slot(&self, pool: &Name, slot: i64) -> Option<&GraphSlotRow> {
        self.slots.get(&(pool.clone(), slot)).map(|cell| &cell.row)
    }

    pub fn slot_mut(&mut self, pool: &Name, slot: i64) -> &mut GraphSlotRow {
        self.slots
            .get_mut(&(pool.clone(), slot))
            .expect("the slot was loaded")
            .mark(Dirty::State)
    }

    pub fn slots(&self) -> impl Iterator<Item = &GraphSlotRow> {
        self.slots.values().map(|cell| &cell.row)
    }

    pub fn insert_slot(&mut self, row: GraphSlotRow) {
        self.slots.insert(
            (row.pool_id.clone(), row.slot_no),
            Cell {
                row,
                dirty: Dirty::New,
            },
        );
    }

    pub fn delete_slot(&mut self, pool: &Name, slot: i64) {
        if let Some(cell) = self.slots.remove(&(pool.clone(), slot))
            && cell.dirty != Dirty::New
        {
            self.first.push(Change::DeleteSlot(pool.clone(), slot));
        }
    }

    pub fn delete_all_slots(&mut self) {
        self.slots.clear();
        self.first.push(Change::DeleteAllSlots);
    }

    pub fn link(&self, pool: &Name) -> Option<&LinkRow> {
        self.links.get(pool).map(|cell| &cell.row)
    }

    pub fn links(&self) -> impl Iterator<Item = &LinkRow> {
        self.links.values().map(|cell| &cell.row)
    }

    /// The link to a pool. It is created when it is needed for the first time.
    pub fn link_mut(&mut self, pool: &Name) -> &mut LinkRow {
        self.links
            .entry(pool.clone())
            .or_insert_with(|| {
                Cell::clean(LinkRow {
                    pool_id: pool.clone(),
                    seq: 0,
                    acked_seq: 0,
                    last_slot: 0,
                    wake_at: None,
                })
            })
            .mark(Dirty::State)
    }

    pub fn set_result(&mut self, no: u32, result: Bytes) {
        self.after_tasks.push(Change::SetResult(no, result));
    }

    /// The number of the last checkpoint of a task in its generation, and the value if it was
    /// loaded.
    pub fn checkpoint(&self, no: u32) -> Option<(u32, Option<&Bytes>)> {
        let task = self.task(no)?;
        let (generation, number, value) = self.checkpoints.get(&no)?;
        (*generation == task.generation).then_some((*number, value.as_ref()))
    }

    pub fn set_checkpoint(&mut self, no: u32, checkpoint: Checkpoint) {
        let Checkpoint {
            generation,
            number,
            value,
        } = &checkpoint;
        let known = (*generation, *number, Some(value.clone()));
        self.checkpoints.insert(no, known);
        self.after_tasks.push(Change::SetCheckpoint(no, checkpoint));
    }

    pub fn set_error(&mut self, no: u32, error: Arc<str>) {
        self.after_tasks.push(Change::SetError(no, error));
    }

    pub fn insert_revision(&mut self, revision: u32, request_hash: Hash, applied_at: Millis) {
        self.last.push(Change::InsertRevision {
            revision,
            request_hash,
            applied_at,
        });
    }

    pub fn insert_event(&mut self, event: EventRow) {
        self.last.push(Change::InsertEvent(event));
    }

    pub fn delete_events(&mut self, up_to: i64) {
        self.last.push(Change::DeleteEvents(up_to));
    }

    /// Forgets everything and deletes all rows.
    pub fn erase(&mut self) {
        *self = Self {
            written: self.written + 1,
            first: vec![Change::Erase],
            ..Self::default()
        };
    }

    /// Takes the changes since the last call, grouped by kind. The `unsettled` tasks that are still
    /// blocked change again in this transaction, so their state is not taken yet. A task that is
    /// not blocked any more is always taken, because its dependents read its state from storage.
    ///
    /// Most events change the graph and its links several times, and no load reads them again. They
    /// are taken when the transaction ends.
    pub fn flush(&mut self, unsettled: &BTreeSet<u32>, is_last: bool) -> Vec<Change> {
        let mut out = Vec::new();
        let mut graph_update = None;
        if let Some(cell) = &mut self.graph
            && (is_last || cell.dirty == Dirty::New)
        {
            match std::mem::replace(&mut cell.dirty, Dirty::No) {
                Dirty::No => {}
                Dirty::New => out.push(Change::InsertGraph(cell.row.clone())),
                _ => graph_update = Some(Change::UpdateGraph(cell.row.clone())),
            }
        }
        out.append(&mut self.first);
        let mut updates = [const { Vec::new() }; 3];
        for (no, cell) in &mut self.tasks {
            let is_blocked = cell.row.state == TaskState::Blocked;
            if cell.dirty == Dirty::State && is_blocked && unsettled.contains(no) {
                continue;
            }
            let row = &cell.row;
            let dirty = std::mem::replace(&mut cell.dirty, Dirty::No);
            let timer =
                dirty != Dirty::No && self.timers.insert(*no, row.wake_at) != Some(row.wake_at);
            match dirty {
                Dirty::No => {}
                Dirty::Counter => updates[2].push(Change::UpdateDepsLeft(*no, row.deps_left)),
                Dirty::State => {
                    let row = row.clone();
                    updates[1].push(Change::UpdateTask { row, timer });
                }
                Dirty::Spec => updates[0].push(Change::UpdateTaskSpec(row.clone())),
                Dirty::New => {
                    let payload = self
                        .new_payloads
                        .remove(no)
                        .expect("a new task has a payload");
                    out.push(Change::InsertTask(row.clone(), payload));
                }
            }
        }
        out.extend(updates.into_iter().flatten());
        while let Some((no, payload)) = self.new_payloads.pop_first() {
            out.push(Change::SetPayload(no, payload));
        }
        out.append(&mut self.after_tasks);
        for new in [true, false] {
            for cell in self.attempts.values_mut() {
                if cell.dirty != Dirty::No && (cell.dirty == Dirty::New) == new {
                    cell.dirty = Dirty::No;
                    let row = cell.row.clone();
                    out.push(if new {
                        Change::InsertAttempt(row)
                    } else {
                        Change::UpdateAttempt(row)
                    });
                }
            }
            for cell in self.slots.values_mut() {
                if cell.dirty != Dirty::No && (cell.dirty == Dirty::New) == new {
                    cell.dirty = Dirty::No;
                    let row = cell.row.clone();
                    out.push(if new {
                        Change::InsertSlot(row)
                    } else {
                        Change::UpdateSlot(row)
                    });
                }
            }
        }
        for cell in self.links.values_mut().filter(|_| is_last) {
            if std::mem::replace(&mut cell.dirty, Dirty::No) != Dirty::No {
                out.push(Change::PutLink(cell.row.clone()));
            }
        }
        out.append(&mut self.last);
        out.extend(graph_update);
        self.written += out.len();
        out
    }
}
