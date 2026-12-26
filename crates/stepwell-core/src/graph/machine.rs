//! The order in which a transaction loads rows and handles events and follow-ups.

use std::collections::{BTreeSet, HashMap, VecDeque};

use super::types::{
    Change, Code, Command, Event, Load, Note, Reject, Reply, Report as ReportOf, Rows, Submission,
};
use super::work::Work;
use crate::constants::{
    PAGE_BYTES, PUSH_EVENTS, PUSH_TIMEOUT, REPORT_DELAY, REPORT_REPEAT, WAITING_CAP,
};
use crate::hash::{self, Hash};
use crate::message::{Gone, GraphRef, Report};
use crate::model::{
    AttemptState, Bytes, EventRow, GraphRow, GraphState, Millis, Outcome, TaskRow, TaskState,
};
use crate::transaction::{Context, Step, Unit, UnitId};
use crate::{Name, event, retry};

/// A transaction of a graph.
pub struct Graph {
    pub(super) id: UnitId,
    pub(super) context: Context,
    waiting: VecDeque<Event>,
    pub(super) replies: Vec<Reply>,
    pub(super) commands: Vec<Command>,
    pub(super) notes: Vec<Note>,
    pub(super) work: Work,
    stage: Stage,
    /// Finished tasks whose dependents have not been told yet.
    finished: Vec<u32>,
    /// Tasks whose last dependency has finished.
    resolve: VecDeque<u32>,
    /// Tasks whose stored result is still valid, with the hash of their inputs.
    reusable: Vec<(u32, Hash)>,
    /// Bytes of the results that were reused.
    reused_bytes: usize,
    /// Pools that need a report now.
    reports: BTreeSet<Name>,
    /// Events of this transaction.
    events: Vec<EventRow>,
    /// Whether the last follow-ups have run.
    closed: bool,
    /// Whether events are sent to the sink after the commit.
    is_pushing: bool,
}

enum Stage {
    Begin,
    Events(Vec<Event>),
    Dependents(Vec<u32>),
    Resolve(Vec<u32>),
    Reuse(Vec<(u32, Hash)>),
    Settle,
    Finish,
}

impl Unit for Graph {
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
            waiting: events.into(),
            replies: Vec::new(),
            commands: Vec::new(),
            notes: Vec::new(),
            work: Work::default(),
            stage: Stage::Begin,
            finished: Vec::new(),
            resolve: VecDeque::new(),
            reusable: Vec::new(),
            reused_bytes: 0,
            reports: BTreeSet::new(),
            events: Vec::new(),
            closed: false,
            is_pushing: false,
        }
    }

    fn step(&mut self, mut rows: Rows) -> Step<Self> {
        self.work.absorb(&mut rows);
        match std::mem::replace(&mut self.stage, Stage::Begin) {
            Stage::Begin => {
                let loads = self.next_events(vec![Load::Graph]);
                return Step::Load {
                    changes: Vec::new(),
                    loads,
                };
            }
            Stage::Events(events) => {
                for event in events {
                    let reply = self.apply(event, &rows).unwrap_or_else(Reply::Rejected);
                    self.replies.push(reply);
                }
            }
            Stage::Dependents(parents) => self.unblock(&parents),
            Stage::Resolve(tasks) => self.resolve_all(&tasks, &rows),
            Stage::Reuse(tasks) => self.reuse(&tasks, &rows),
            Stage::Settle => self.settle(&rows),
            Stage::Finish => self.finish_transaction(&rows),
        }
        let loads = self.follow_ups();
        let mut unsettled: BTreeSet<u32> = self.resolve.iter().copied().collect();
        match &self.stage {
            Stage::Resolve(tasks) => unsettled.extend(tasks),
            Stage::Reuse(tasks) => unsettled.extend(tasks.iter().map(|(no, _)| *no)),
            _ => {}
        }
        if !loads.is_empty() {
            let changes = self.work.flush(&unsettled, false);
            return Step::Load { changes, loads };
        }
        let loads = self.prepare_messages();
        Step::Commit {
            changes: self.work.flush(&unsettled, true),
            loads,
            commands: std::mem::take(&mut self.commands),
            replies: std::mem::take(&mut self.replies),
            notes: std::mem::take(&mut self.notes),
        }
    }

    fn last_commands(&mut self, mut rows: Rows) -> Vec<Command> {
        self.work.absorb(&mut rows);
        for pool in std::mem::take(&mut self.reports) {
            let report = self.build_report(pool, &rows);
            self.commands.push(Command::SendReport(report));
        }
        if self.is_pushing {
            self.push_events(&rows);
        }
        std::mem::take(&mut self.commands)
    }
}

impl Graph {
    pub(super) fn now(&self) -> Millis {
        self.context.now
    }

    /// Takes the next events that can share one load.
    fn next_events(&mut self, mut loads: Vec<Load>) -> Vec<Load> {
        let mut group = Vec::new();
        let mut classes: Vec<(Name, Vec<(u8, u32)>)> = Vec::new();
        while let Some(event) = self.waiting.front() {
            let shares = |other: &Event| match event {
                Event::Grant(_) => matches!(other, Event::Grant(_)),
                _ => is_small(event) && is_small(other),
            };
            if !group.last().is_none_or(shares) {
                break;
            }
            match event {
                Event::Submit(_) => loads.push(Load::Revision(1)),
                Event::Amend(amendment) => {
                    loads.push(Load::Everything);
                    loads.push(Load::Revision(amendment.base_revision.saturating_add(1)));
                }
                Event::Cancel => loads.push(Load::Unfinished),
                Event::Recover => loads.push(Load::Everything),
                Event::Start(caller) | Event::Heartbeat(caller, _) | Event::Complete(caller, _) => {
                    let load = Load::Attempt {
                        task: caller.task.clone(),
                        attempt: caller.attempt,
                        body: matches!(event, Event::Start(_)),
                        checkpoint: matches!(event, Event::Heartbeat(_, Some(_))),
                        // Other reports rarely finish the task. If they do, a follow-up reads them.
                        dependents: is_success(event),
                    };
                    if !loads.contains(&load) {
                        loads.push(load);
                    }
                }
                Event::Wake(task) => loads.push(Load::Attempt {
                    task: task.clone(),
                    // Only the current one matters.
                    attempt: 0,
                    body: false,
                    checkpoint: false,
                    dependents: false,
                }),
                Event::Grant(grant) => {
                    let at = classes.iter().position(|(pool, _)| *pool == grant.pool);
                    let at = at.unwrap_or_else(|| {
                        classes.push((grant.pool.clone(), Vec::new()));
                        classes.len() - 1
                    });
                    let counts = &mut classes[at].1;
                    for offer in &grant.offers {
                        match counts.iter_mut().find(|(class, _)| *class == offer.class) {
                            Some((_, count)) => *count += 1,
                            None => counts.push((offer.class, 1)),
                        }
                    }
                }
                Event::Timer => loads.push(Load::Due {
                    now: self.now(),
                    limit: self.context.timer_rows,
                }),
                Event::Delete
                | Event::Ack { .. }
                | Event::FeedAcked { .. }
                | Event::FeedFailed { .. } => {}
            }
            group.extend(self.waiting.pop_front());
        }
        loads.extend(
            classes
                .into_iter()
                .map(|(pool, classes)| Load::Ready { pool, classes }),
        );
        self.stage = Stage::Events(group);
        loads
    }

    /// Decides what runs next and which rows it needs. No loads mean that the transaction ends.
    fn follow_ups(&mut self) -> Vec<Load> {
        loop {
            if !self.finished.is_empty() {
                let parents = std::mem::take(&mut self.finished);
                self.stage = Stage::Dependents(parents.clone());
                return vec![Load::Dependents(parents)];
            }
            // These events treat a graph that has settled differently from an active one, so they
            // wait for the follow-ups of the events before them.
            let must_settle = matches!(self.waiting.front(), Some(Event::Cancel | Event::Delete));
            if must_settle {
                if let Some(loads) = self.next_resolve() {
                    return loads;
                }
                if self.has_no_open_tasks() {
                    self.stage = Stage::Settle;
                    return vec![Load::Counts];
                }
            }
            if !self.waiting.is_empty() {
                let loads = self.next_events(Vec::new());
                if loads.is_empty() {
                    let Stage::Events(events) = std::mem::replace(&mut self.stage, Stage::Begin)
                    else {
                        unreachable!("next_events sets this stage")
                    };
                    for event in events {
                        let reply = self
                            .apply(event, &Rows::default())
                            .unwrap_or_else(Reply::Rejected);
                        self.replies.push(reply);
                    }
                    continue;
                }
                return loads;
            }
            if let Some(loads) = self.next_resolve() {
                return loads;
            }
            if self.closed {
                return Vec::new();
            }
            self.closed = true;
            let loads = self.final_loads();
            if loads.is_empty() {
                self.finish_transaction(&Rows::default());
            }
            return loads;
        }
    }

    /// Reads the results that can be reused, or takes the next tasks to resolve, unless the
    /// transaction has changed enough rows or reused enough bytes.
    fn next_resolve(&mut self) -> Option<Vec<Load>> {
        if !self.reusable.is_empty() {
            let tasks = std::mem::take(&mut self.reusable);
            let limit = self.context.follow_up_bytes;
            let load = Load::Results {
                tasks: tasks.iter().map(|(no, _)| *no).collect(),
                bytes: limit.saturating_sub(self.reused_bytes),
            };
            self.stage = Stage::Reuse(tasks);
            return Some(vec![load]);
        }
        if self.work.written >= self.context.follow_up_rows
            || self.reused_bytes >= self.context.follow_up_bytes
        {
            // The timer continues, because these tasks were stored with `wake_at = now`.
            self.resolve.clear();
        }
        if self.resolve.is_empty() {
            return None;
        }
        let count = self
            .resolve
            .len()
            .min(self.context.resolve_batch)
            .min(self.context.follow_up_rows);
        let mut tasks: Vec<u32> = self.resolve.drain(..count).collect();
        // The timer and a finished dependency can both name a task. If they do so in different
        // batches, the second one finds that nothing is left to do.
        tasks.sort_unstable();
        tasks.dedup();
        self.stage = Stage::Resolve(tasks.clone());
        Some(vec![Load::Resolve(tasks)])
    }

    /// Whether the graph is active although all of its tasks have finished.
    fn has_no_open_tasks(&self) -> bool {
        let graph = self.work.graph();
        graph.is_some_and(|graph| graph.state == GraphState::Active && graph.open_tasks == 0)
    }

    /// The rows that decide whether the graph settles or is erased.
    fn final_loads(&mut self) -> Vec<Load> {
        let mut loads = Vec::new();
        if self.has_no_open_tasks() {
            loads.push(Load::Counts);
        }
        if self.is_confirmed() {
            loads.push(Load::LiveSlots);
        }
        self.stage = Stage::Finish;
        loads
    }

    /// Whether the graph is being deleted and all pools have confirmed the last report.
    fn is_confirmed(&self) -> bool {
        let graph = self.work.graph();
        graph.is_some_and(|graph| graph.state == GraphState::Deleting)
            && self.work.links().all(|link| link.acked_seq == link.seq)
    }

    /// Sets the timers that repeat the reports and the push of this transaction. Returns the rows
    /// that their contents need.
    fn prepare_messages(&mut self) -> Vec<Load> {
        let mut loads = Vec::new();
        let Some(graph) = self.work.graph() else {
            self.reports.clear();
            return loads;
        };
        let now = self.now();
        if self.feed_is_due(graph) {
            let waiting = graph.last_seq() - graph.acked_seq;
            let known = i64::try_from(self.events.len()).unwrap_or(i64::MAX);
            self.is_pushing = waiting > 0;
            if waiting > known {
                loads.push(Load::Events { limit: PUSH_EVENTS });
            }
            // Nothing is left to push if everything was acknowledged in the meantime.
            let wake_at = self.is_pushing.then_some(now + PUSH_TIMEOUT);
            self.work.graph_mut().feed_wake_at = wake_at;
        }
        if !self.reports.is_empty() {
            let pools: Vec<Name> = self.reports.iter().cloned().collect();
            for pool in &pools {
                self.work.link_mut(pool).wake_at = Some(now + REPORT_REPEAT);
            }
            loads.push(Load::Reports {
                pools,
                cap: WAITING_CAP,
            });
        }
        loads
    }

    fn feed_is_due(&self, graph: &GraphRow) -> bool {
        graph.sink.is_some() && graph.feed_wake_at.is_some_and(|at| at <= self.now())
    }

    /// Ends an active graph without open tasks.
    fn settle(&mut self, rows: &Rows) {
        let mut counts = [0; 9];
        for (state, count) in &rows.state_counts {
            counts[*state as usize] = *count;
        }
        let now = self.now();
        let row = self.work.graph_mut();
        let revision = row.revision;
        row.state = GraphState::Settled;
        row.settled_at = Some(now);
        self.append("graph.settled", None, event::graph(revision, Some(&counts)));
        self.notes.push(Note::Settled { revision });
    }

    /// Settles or erases the graph.
    fn finish_transaction(&mut self, rows: &Rows) {
        if self.has_no_open_tasks() {
            self.settle(rows);
        }
        if self.is_confirmed()
            && rows.live_slots == 0
            && let Some(graph) = self.work.graph()
        {
            let incarnation = graph.incarnation;
            self.work.erase();
            self.notes.push(Note::Deleted { incarnation });
        }
    }

    fn build_report(&self, pool: Name, rows: &Rows) -> Report {
        let graph = self.work.graph().expect("a report has a graph");
        let (reference, owner, state) = (self.reference(graph), graph.owner.clone(), graph.state);
        let mut waiting: Vec<(u8, u32)> = rows
            .ready_counts
            .iter()
            .filter(|(id, _, count)| *id == pool && *count > 0)
            .map(|(_, class, count)| (*class, *count))
            .collect();
        waiting.sort_unstable();
        let (mut held, mut released) = (Vec::new(), Vec::new());
        for slot in self.work.slots().filter(|slot| slot.pool_id == pool) {
            match (slot.released_seq, slot.outcome) {
                (Some(_), Some(outcome)) => released.push((slot.slot_no, outcome)),
                _ => held.push(slot.slot_no),
            }
        }
        Report {
            graph: reference,
            owner,
            seq: self.work.link(&pool).map_or(0, |link| link.seq),
            pool,
            waiting,
            closed: state == GraphState::Deleting && held.is_empty(),
            held,
            released,
        }
    }

    fn push_events(&mut self, rows: &Rows) {
        let graph = self.work.graph().expect("a push has a graph");
        let limit = PUSH_EVENTS as usize;
        let stored = rows.events.iter().filter(|e| e.seq > graph.acked_seq);
        let mut events: Vec<EventRow> = stored.cloned().collect();
        let mut next = events.last().map_or(graph.acked_seq, |event| event.seq) + 1;
        for event in &self.events {
            if event.seq == next && events.len() < limit {
                events.push(event.clone());
                next += 1;
            }
        }
        events.truncate(event::batch_len(&events, PAGE_BYTES).min(limit));
        self.commands.push(Command::PushEvents {
            graph: self.reference(graph),
            sink: graph.sink.clone().expect("a due feed has a sink"),
            events,
        });
    }

    pub(super) fn reference(&self, graph: &GraphRow) -> GraphRef {
        GraphRef {
            namespace: self.id.namespace.clone(),
            id: self.id.name.clone(),
            incarnation: graph.incarnation,
        }
    }

    fn apply(&mut self, event: Event, rows: &Rows) -> Result<Reply, Reject> {
        match event {
            Event::Submit(submission) => self.submit(submission, rows),
            Event::Amend(amendment) => self.amend(amendment, rows),
            Event::Cancel => self.cancel(),
            Event::Delete => self.delete(),
            Event::Ack { incarnation, seq } => self.acknowledge(incarnation, seq),
            Event::Start(caller) => self.start(&caller, rows),
            Event::Heartbeat(caller, save) => self.heartbeat(&caller, save),
            Event::Complete(caller, report) => Ok(self.complete(&caller, report)),
            Event::Wake(task) => self.wake(&task),
            Event::Grant(grant) => {
                self.accept_grant(grant);
                Ok(Reply::Done)
            }
            Event::FeedAcked { incarnation, seq } => {
                if self
                    .work
                    .graph()
                    .is_some_and(|g| g.incarnation == incarnation)
                {
                    self.feed_acked(seq);
                }
                Ok(Reply::Done)
            }
            Event::FeedFailed { incarnation } => {
                self.feed_failed(incarnation);
                Ok(Reply::Done)
            }
            Event::Timer => {
                self.timer();
                Ok(Reply::Done)
            }
            Event::Recover => {
                self.recover();
                Ok(Reply::Done)
            }
        }
    }

    /// The graph as clients see it: a graph that is being deleted does not exist.
    pub(super) fn visible(&self) -> Result<&GraphRow, Reject> {
        self.work
            .graph()
            .filter(|graph| graph.state != GraphState::Deleting)
            .ok_or_else(|| Reject::new(Code::NotFound, "the graph does not exist"))
    }

    pub(super) fn create(&mut self, submission: &Submission) {
        let now = self.now();
        self.work.create_graph(GraphRow {
            namespace: self.id.namespace.clone(),
            graph_id: self.id.name.clone(),
            incarnation: now,
            owner: submission.owner.clone(),
            sink: submission.sink.clone(),
            state: GraphState::Active,
            revision: 0,
            open_tasks: 0,
            next_task: 1,
            next_attempt: 1,
            next_seq: 1,
            acked_seq: 0,
            feed_tries: 0,
            feed_wake_at: None,
            created_at: now,
            settled_at: None,
            retain_ms: submission.retain_ms,
        });
    }

    fn cancel(&mut self) -> Result<Reply, Reject> {
        let graph = self.visible()?;
        let revision = graph.revision;
        if graph.state == GraphState::Active {
            let open: Vec<(u32, TaskState, Name)> = self
                .work
                .tasks()
                .filter(|task| !task.state.is_finished())
                .map(|task| (task.task_no, task.state, task.pool_id.clone()))
                .collect();
            for (no, state, pool) in open {
                self.supersede(no);
                if state == TaskState::Ready {
                    self.touch_now(&pool);
                }
                let task = self.work.task_mut(no);
                task.state = TaskState::Canceled;
                task.wake_at = None;
                self.notes.push(Note::Finished {
                    pool,
                    state: TaskState::Canceled,
                });
            }
            let now = self.now();
            let row = self.work.graph_mut();
            row.state = GraphState::Canceled;
            row.settled_at = Some(now);
            row.open_tasks = 0;
            self.append("graph.canceled", None, event::graph(revision, None));
            self.notes.push(Note::Canceled);
        }
        let state = self.visible()?.state;
        Ok(Reply::State { state, revision })
    }

    fn delete(&mut self) -> Result<Reply, Reject> {
        let graph = self
            .work
            .graph()
            .ok_or_else(|| Reject::new(Code::NotFound, "the graph does not exist"))?;
        let revision = graph.revision;
        match graph.state {
            GraphState::Active => {
                return Err(Reject::new(
                    Code::GraphActive,
                    "the graph is active; cancel it before you delete it",
                ));
            }
            GraphState::Deleting => {}
            GraphState::Settled | GraphState::Canceled => self.begin_deletion(),
        }
        Ok(Reply::State {
            state: GraphState::Deleting,
            revision,
        })
    }

    fn begin_deletion(&mut self) {
        let row = self.work.graph_mut();
        row.state = GraphState::Deleting;
        row.feed_wake_at = None;
        let incarnation = row.incarnation;
        self.notes.push(Note::Deleting { incarnation });
        let pools: Vec<Name> = self.work.links().map(|link| link.pool_id.clone()).collect();
        for pool in pools {
            self.touch_now(&pool);
        }
    }

    fn acknowledge(&mut self, incarnation: Millis, seq: i64) -> Result<Reply, Reject> {
        let graph = self.visible()?;
        if graph.incarnation != incarnation {
            return Err(Reject::new(
                Code::IncarnationChanged,
                format!("the current incarnation is {}", graph.incarnation),
            ));
        }
        if seq < 0 || seq > graph.last_seq() {
            return Err(Reject::new(
                Code::InvalidRequest,
                format!("the last event is {}", graph.last_seq()),
            ));
        }
        self.feed_acked(seq);
        Ok(Reply::Done)
    }

    fn feed_acked(&mut self, seq: i64) {
        let graph = self.work.graph().expect("the caller has checked the graph");
        let seq = seq.min(graph.last_seq());
        if seq <= graph.acked_seq || graph.state == GraphState::Deleting {
            return;
        }
        let more = graph.sink.is_some() && seq < graph.last_seq();
        let now = self.now();
        let row = self.work.graph_mut();
        row.acked_seq = seq;
        row.feed_tries = 0;
        row.feed_wake_at = more.then_some(now);
        self.work.delete_events(seq);
    }

    fn feed_failed(&mut self, incarnation: Millis) {
        let current = self
            .work
            .graph()
            .is_some_and(|graph| graph.incarnation == incarnation && graph.feed_wake_at.is_some());
        if current {
            let random = self.context.draw();
            let now = self.now();
            let row = self.work.graph_mut();
            row.feed_tries += 1;
            row.feed_wake_at = Some(now + retry::push_delay(row.feed_tries, random));
        }
    }

    fn timer(&mut self) {
        let now = self.now();
        let Some(graph) = self.work.graph() else {
            return;
        };
        let expired = matches!(graph.state, GraphState::Settled | GraphState::Canceled)
            && graph.feed_wake_at.is_none()
            && graph.wake_at().is_some_and(|at| at <= now);
        // Other events of this transaction may have loaded due tasks without their attempts. They
        // stay due, so the next timer event, which follows at once, handles them.
        let has_attempt = |task: &TaskRow| {
            !matches!(task.state, TaskState::Granted | TaskState::Running)
                || task
                    .last_attempt
                    .is_some_and(|no| self.work.attempt(task.task_no, no).is_some())
        };
        let due: Vec<u32> = self
            .work
            .tasks()
            .filter(|task| task.wake_at.is_some_and(|at| at <= now) && has_attempt(task))
            .map(|task| task.task_no)
            .collect();
        for no in due {
            self.task_due(no);
        }
        let slots: Vec<(Name, i64)> = self
            .work
            .slots()
            .filter(|slot| slot.wake_at.is_some_and(|at| at <= now))
            .map(|slot| (slot.pool_id.clone(), slot.slot_no))
            .collect();
        for (pool, slot) in slots {
            self.release(&pool, slot, Outcome::Lost);
        }
        let links: Vec<Name> = self
            .work
            .links()
            .filter(|link| link.wake_at.is_some_and(|at| at <= now))
            .map(|link| link.pool_id.clone())
            .collect();
        self.reports.extend(links);
        if expired {
            self.begin_deletion();
        }
    }

    fn recover(&mut self) {
        let Some(graph) = self.work.graph() else {
            return;
        };
        let now = self.now();
        let incarnation = now.max(graph.incarnation + 1);
        let pending = graph.sink.is_some()
            && graph.acked_seq < graph.last_seq()
            && graph.state != GraphState::Deleting;
        let row = self.work.graph_mut();
        row.incarnation = incarnation;
        row.feed_tries = 0;
        row.feed_wake_at = pending.then_some(now);
        let live: Vec<(u32, u32)> = self
            .work
            .attempts()
            .filter(|a| matches!(a.state, AttemptState::Granted | AttemptState::Running))
            .map(|a| (a.task_no, a.attempt))
            .collect();
        for (task, attempt) in live {
            let row = self.work.attempt_mut(task, attempt);
            row.state = AttemptState::Lost;
            row.ended_at = Some(now);
            self.become_ready(task);
        }
        self.work.delete_all_slots();
        let pools: Vec<Name> = self.work.links().map(|link| link.pool_id.clone()).collect();
        for pool in pools {
            let link = self.work.link_mut(&pool);
            (link.seq, link.acked_seq, link.last_slot, link.wake_at) = (1, 0, 0, Some(now));
            self.reports.insert(pool);
        }
    }

    // Shared steps.

    /// Records that the pool has to hear about a change in this transaction.
    pub(super) fn touch_now(&mut self, pool: &Name) {
        self.work.link_mut(pool).seq += 1;
        self.reports.insert(pool.clone());
    }

    /// Records that the pool has to hear about a change soon.
    pub(super) fn touch_later(&mut self, pool: &Name) {
        let at = self.now() + REPORT_DELAY;
        let link = self.work.link_mut(pool);
        link.seq += 1;
        link.wake_at.get_or_insert(at);
    }

    /// Returns a slot. Does nothing if it was already returned.
    pub(super) fn release(&mut self, pool: &Name, slot: i64, outcome: Outcome) {
        let Some(row) = self
            .work
            .slot(pool, slot)
            .filter(|row| row.released_seq.is_none())
        else {
            return;
        };
        // An attempt that goes on after a wait has the deadline of the first one.
        let limit = row.max_attempt_ms;
        let deadline = match (row.task_no, row.attempt) {
            (Some(task), Some(attempt)) => self
                .work
                .attempt(task, attempt)
                .and_then(|attempt| attempt.deadline),
            _ => None,
        };
        let run_ms = deadline.map(|at| self.now() - (at - limit));
        self.touch_now(pool);
        let seq = self.work.link(pool).map(|link| link.seq);
        let row = self.work.slot_mut(pool, slot);
        row.released_seq = seq;
        row.outcome = Some(outcome);
        row.wake_at = None;
        self.notes.push(Note::Ended {
            pool: pool.clone(),
            outcome,
            run_ms,
        });
    }

    /// Ends the current attempt, because its result is no longer wanted.
    pub(super) fn supersede(&mut self, task: u32) {
        let Some(attempt) = self.work.task(task).and_then(|task| task.last_attempt) else {
            return;
        };
        let Some(row) = self.work.attempt(task, attempt) else {
            return;
        };
        let (state, pool, slot, lease) =
            (row.state, row.pool_id.clone(), row.slot_no, row.lease_until);
        match state {
            AttemptState::Granted => {
                let outcome = if row.continues() {
                    Outcome::Interrupted
                } else {
                    Outcome::Unused
                };
                self.undispatch(&pool, slot, attempt);
                self.release(&pool, slot, outcome);
            }
            AttemptState::Running => {
                self.work.slot_mut(&pool, slot).wake_at = Some(lease);
            }
            _ => return,
        }
        let now = self.now();
        let row = self.work.attempt_mut(task, attempt);
        row.state = AttemptState::Superseded;
        row.ended_at = Some(now);
    }

    pub(super) fn undispatch(&mut self, pool: &Name, slot: i64, attempt: u32) {
        if let Some(row) = self.work.slot(pool, slot) {
            let route = row.route.clone();
            self.commands.push(Command::Undispatch { route, attempt });
        }
    }

    /// Starts a generation whose dependencies have finished.
    pub(super) fn begin(&mut self, task: u32) {
        let now = self.now();
        let row = self.work.task_mut(task);
        let Some(delay) = row.delay_ms else {
            return self.become_ready(task);
        };
        row.state = TaskState::RetryWait;
        row.wake_at = Some(now + delay);
    }

    pub(super) fn become_ready(&mut self, task: u32) {
        let now = self.now();
        let row = self.work.task_mut(task);
        row.state = TaskState::Ready;
        row.wake_at = None;
        row.ready_at.get_or_insert(now);
        let pool = row.pool_id.clone();
        self.touch_now(&pool);
    }

    /// Appends an event to the feed.
    pub(super) fn append(&mut self, kind: &str, task: Option<u32>, body: Vec<u8>) {
        let now = self.now();
        let (task_key, generation) = match task.and_then(|no| self.work.task(no)) {
            Some(task) => (Some(task.task_key.clone()), Some(task.generation)),
            None => (None, None),
        };
        let row = self.work.graph_mut();
        let seq = row.next_seq;
        row.next_seq += 1;
        if row.sink.is_some() {
            row.feed_wake_at.get_or_insert(now);
        }
        let event = EventRow {
            seq,
            recorded_at: now,
            kind: kind.into(),
            task_key,
            generation,
            body: Bytes::from(body),
        };
        self.events.push(event.clone());
        self.work.insert_event(event);
    }

    /// Ends the current generation of a task and appends its event.
    pub(super) fn finish(&mut self, task: u32, state: TaskState, kind: &str, body: Vec<u8>) {
        let row = self.work.task(task).expect("the task was loaded");
        let pool = row.pool_id.clone();
        if row.state == TaskState::Ready {
            self.touch_later(&pool);
        }
        let row = self.work.task_mut(task);
        row.state = state;
        row.wake_at = None;
        self.work.graph_mut().open_tasks -= 1;
        self.append(kind, Some(task), body);
        self.notes.push(Note::Finished { pool, state });
        self.finished.push(task);
    }

    /// Dependents were loaded: count down, and resolve those that wait for nothing else.
    pub(super) fn unblock(&mut self, parents: &[u32]) {
        let now = self.now();
        for parent in parents {
            let children = self
                .work
                .dependents
                .get(parent)
                .cloned()
                .unwrap_or_default();
            for child in children {
                let Some(row) = self.work.task(child) else {
                    continue;
                };
                if row.state != TaskState::Blocked || row.deps_left == 0 {
                    continue;
                }
                let left = row.deps_left - 1;
                if left == 0 {
                    let row = self.work.task_mut(child);
                    row.deps_left = 0;
                    row.wake_at = Some(now);
                    self.resolve.push_back(child);
                } else {
                    self.work.set_deps_left(child, left);
                }
            }
        }
    }

    /// Marks a task without open dependencies, so that it is resolved now or by the timer.
    pub(super) fn resolve_later(&mut self, task: u32) {
        let now = self.now();
        self.work.task_mut(task).wake_at = Some(now);
        self.resolve.push_back(task);
    }

    /// Queues a task that the timer found.
    pub(super) fn resolve_due(&mut self, task: u32) {
        self.resolve.push_back(task);
    }

    /// Tells the dependents of a task that has just finished. They were loaded already.
    pub(super) fn unblock_loaded(&mut self, task: u32) {
        if let Some(at) = self.finished.iter().position(|no| *no == task) {
            self.finished.remove(at);
            self.unblock(&[task]);
        }
    }

    fn resolve_all(&mut self, tasks: &[u32], rows: &Rows) {
        let mut deps: Vec<_> = rows.deps.iter().collect();
        deps.sort_unstable_by(|a, b| (a.child, &a.key).cmp(&(b.child, &b.key)));
        for no in tasks {
            let Some(row) = self.work.task(*no) else {
                continue;
            };
            if row.state != TaskState::Blocked || row.deps_left != 0 {
                continue;
            }
            let from = deps.partition_point(|dep| dep.child < *no);
            let to = deps.partition_point(|dep| dep.child <= *no);
            let deps = &deps[from..to];
            let failed = deps.iter().find(|dep| {
                dep.on == crate::model::Condition::Succeeded && dep.state != TaskState::Succeeded
            });
            if let Some(dep) = failed {
                let body = event::skipped(&dep.key);
                self.finish(*no, TaskState::Skipped, "task.skipped", body);
                continue;
            }
            let inputs = hash::inputs_hash(
                &row.spec_hash,
                deps.iter()
                    .map(|dep| (dep.key.as_str(), dep.state, dep.digest)),
            );
            if row.result_hash == Some(inputs) {
                self.reusable.push((*no, inputs));
                continue;
            }
            self.work.task_mut(*no).inputs_hash = Some(inputs);
            self.begin(*no);
        }
    }

    /// Finishes tasks with their stored results until the bytes of this transaction are used up.
    fn reuse(&mut self, tasks: &[(u32, Hash)], rows: &Rows) {
        let results: HashMap<u32, &Bytes> = rows
            .results
            .iter()
            .map(|(no, result)| (*no, result))
            .collect();
        for (no, inputs) in tasks {
            if self.reused_bytes >= self.context.follow_up_bytes {
                // The timer continues here as well.
                break;
            }
            let digest = self.work.task(*no).and_then(|task| task.result_digest);
            let body = digest.zip(results.get(no)).map(|(digest, result)| {
                self.reused_bytes += result.len();
                event::succeeded(result, &digest, inputs, true, None)
            });
            self.work.task_mut(*no).inputs_hash = Some(*inputs);
            match body {
                Some(body) => self.finish(*no, TaskState::Succeeded, "task.succeeded", body),
                None => self.begin(*no),
            }
        }
    }

    pub(super) fn gone(&mut self, graph: GraphRef, pool: Name) {
        self.commands.push(Command::SendGone(Gone { graph, pool }));
    }
}

/// Whether this event reports a result, which usually finishes the task.
fn is_success(event: &Event) -> bool {
    matches!(event, Event::Complete(_, ReportOf::Succeeded { .. }))
}

/// Events that load a few rows by key. Several of them can share one load, because none of them
/// depends on a search whose result another one could change.
fn is_small(event: &Event) -> bool {
    matches!(
        event,
        Event::Start(_)
            | Event::Heartbeat(..)
            | Event::Complete(..)
            | Event::Wake(_)
            | Event::Ack { .. }
            | Event::FeedAcked { .. }
            | Event::FeedFailed { .. }
    )
}
