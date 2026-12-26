//! The simulated application: it submits, amends, cancels and deletes graphs, repeats requests
//! until they are answered, and processes events.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use stepwell_core::Name;
use stepwell_core::graph::{
    Amendment, Code, Dependency, Event, Known, Reject, Reply, Submission, TaskSpec,
};
use stepwell_core::hash::Hash;
use stepwell_core::message::GraphRef;
use stepwell_core::model::{Condition, EventRow, GraphState};

use crate::world::{Action, Message, Origin, World, graph_unit, name, numbered, pool_name};

#[derive(Clone, Copy, Debug)]
pub(crate) enum AppStep {
    /// Plan an operation for a graph.
    Plan(usize, Kind),
    /// Repeat an operation that was not answered.
    Again(usize, u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Submit,
    Amend,
    Cancel,
    Delete,
}

#[derive(Clone)]
struct Operation {
    no: u64,
    kind: Kind,
    event: Event,
}

/// What the application has seen of a graph in one incarnation.
#[derive(Clone, Default)]
pub(crate) struct Feed {
    pub seq: i64,
    pub outcomes: BTreeMap<(Name, u32), String>,
    pub settled: Option<u32>,
}

#[derive(Clone)]
pub(crate) struct AppGraph {
    pub id: Name,
    /// The definition that the graph should have now.
    pub want: BTreeMap<Name, TaskSpec>,
    pub plans: VecDeque<Kind>,
    operation: Option<Operation>,
    revision: u32,
    incarnation: i64,
    exists: bool,
    is_canceled: bool,
    retain_ms: i64,
    /// Generations that were started by `rerun`.
    reruns: BTreeSet<(i64, Name, u32)>,
}

#[derive(Clone, Default)]
pub(crate) struct App {
    pub graphs: Vec<AppGraph>,
    pub feeds: BTreeMap<(Name, i64), Feed>,
    /// Results from events, by graph and task. They survive the graph.
    results: BTreeMap<(Name, Name), Vec<Known>>,
    operations: u64,
}

impl App {
    pub fn is_idle(&self) -> bool {
        self.graphs
            .iter()
            .all(|graph| graph.operation.is_none() && graph.plans.is_empty())
    }
}

impl World<'_> {
    pub fn start_app(&mut self) {
        for no in 0..self.config.graphs {
            let retain_ms = if self.rng.chance(15) {
                1_000_000
            } else {
                80 * 86_400_000
            };
            self.app.graphs.push(AppGraph {
                id: numbered('g', no),
                want: BTreeMap::new(),
                plans: VecDeque::new(),
                operation: None,
                revision: 0,
                incarnation: 0,
                exists: false,
                is_canceled: false,
                retain_ms,
                reruns: BTreeSet::new(),
            });
            let start = self.rng.millis(60_000);
            self.after(start, Action::App(AppStep::Plan(no, Kind::Submit)));
            for _ in 0..self.config.edits {
                let range = if self.rng.chance(50) {
                    300_000
                } else {
                    2_000_000
                };
                let delay = 60_000 + self.rng.millis(range);
                self.after(delay, Action::App(AppStep::Plan(no, Kind::Amend)));
            }
        }
        if self.config.cancel {
            let delay = 60_000 + self.rng.millis(1_000_000);
            self.after(delay, Action::App(AppStep::Plan(0, Kind::Cancel)));
        }
        if self.config.recreate {
            let delay = 60_000 + self.rng.millis(1_000_000);
            let last = self.config.graphs - 1;
            for (kind, after) in [(Kind::Cancel, 0), (Kind::Delete, 1), (Kind::Submit, 2)] {
                self.after(delay + after, Action::App(AppStep::Plan(last, kind)));
            }
        }
    }

    pub fn app_step(&mut self, step: AppStep) {
        match step {
            AppStep::Plan(graph, kind) => {
                self.app.graphs[graph].plans.push_back(kind);
                self.next_operation(graph);
            }
            AppStep::Again(graph, no) => {
                if self.app.graphs[graph]
                    .operation
                    .as_ref()
                    .is_some_and(|op| op.no == no)
                {
                    self.send_operation(graph);
                }
            }
        }
    }

    /// Cancels the first graph once if its last open task is about to finish.
    pub fn last_report_sent(&mut self, id: &Name) {
        if !self.config.cancel_at_end || self.app.graphs[0].id != *id {
            return;
        }
        let graphs = &self.store.memory().graphs;
        let row = graphs
            .get(&graph_unit(id))
            .and_then(|data| data.graph.as_ref());
        if row.is_some_and(|row| row.open_tasks == 1) {
            self.config.cancel_at_end = false;
            self.after(0, Action::App(AppStep::Plan(0, Kind::Cancel)));
        }
    }

    /// The application continues after all units went back to an earlier state. It repeats the
    /// request that was not answered at that time.
    pub fn app_restored(&mut self) {
        for no in 0..self.app.graphs.len() {
            let unit = graph_unit(&self.app.graphs[no].id);
            let row = self
                .store
                .memory()
                .graphs
                .get(&unit)
                .and_then(|data| data.graph.clone());
            if let Some(row) = row {
                self.app.graphs[no].incarnation = row.incarnation;
            }
            self.app.graphs[no].reruns.clear();
            self.send_operation(no);
            self.next_operation(no);
        }
    }

    fn next_operation(&mut self, no: usize) {
        while self.app.graphs[no].operation.is_none() {
            let Some(kind) = self.app.graphs[no].plans.pop_front() else {
                return;
            };
            let event = match kind {
                Kind::Submit if self.app.graphs[no].exists => continue,
                Kind::Submit => self.submission(no),
                _ if !self.app.graphs[no].exists => continue,
                Kind::Amend if self.app.graphs[no].is_canceled => continue,
                Kind::Amend => self.amendment(no),
                Kind::Cancel => Event::Cancel,
                Kind::Delete => Event::Delete,
            };
            self.app.operations += 1;
            let operation = Operation {
                no: self.app.operations,
                kind,
                event,
            };
            self.app.graphs[no].operation = Some(operation);
            self.send_operation(no);
        }
    }

    fn send_operation(&mut self, no: usize) {
        let graph = &self.app.graphs[no];
        let Some(operation) = &graph.operation else {
            return;
        };
        let origin = Origin::App {
            graph: no,
            operation: operation.no,
        };
        let (number, event) = (operation.no, operation.event.clone());
        let unit = graph_unit(&graph.id);
        if self.strikes(self.config.faults.loss) {
            self.count("fault: lost");
        } else {
            let delay = self.rng.millis(200);
            self.after(delay, Action::Arrive(unit, Message::Graph(event), origin));
        }
        // Longer than a request, the time that a unit collects events, and the response.
        self.after(3_000, Action::App(AppStep::Again(no, number)));
    }

    pub fn app_answer(&mut self, no: usize, number: u64, reply: &Reply) {
        let graph = &mut self.app.graphs[no];
        let Some(mut operation) = graph.operation.take_if(|op| op.no == number) else {
            return;
        };
        match (operation.kind, reply) {
            (
                Kind::Submit,
                Reply::Applied {
                    incarnation,
                    revision,
                    ..
                },
            ) => {
                let Event::Submit(submission) = operation.event else {
                    return;
                };
                graph.want = submission
                    .tasks
                    .into_iter()
                    .map(|spec| (spec.key.clone(), spec))
                    .collect();
                graph.exists = true;
                graph.is_canceled = false;
                (graph.incarnation, graph.revision) = (*incarnation, *revision);
                if *revision != 1 {
                    self.fail(format!("a submission has the revision {revision}"));
                }
            }
            (Kind::Amend, Reply::Applied { revision, .. }) => {
                let Event::Amend(amendment) = operation.event else {
                    return;
                };
                let expected = graph.revision + 1;
                graph.revision = expected;
                for key in amendment.rerun {
                    graph.reruns.insert((graph.incarnation, key, expected));
                }
                for spec in amendment.put {
                    graph.want.insert(spec.key.clone(), spec);
                }
                for key in amendment.remove {
                    graph.want.remove(&key);
                }
                if *revision != expected {
                    self.fail(format!(
                        "an amendment has the revision {revision}, not {expected}"
                    ));
                }
            }
            (Kind::Cancel, Reply::State { state, .. }) => {
                graph.is_canceled = *state == GraphState::Canceled;
                if *state == GraphState::Active {
                    self.fail("a canceled graph is active");
                }
            }
            (Kind::Delete, Reply::State { .. }) => graph.exists = false,
            (
                kind,
                Reply::Rejected(Reject {
                    code: Code::NotFound,
                    ..
                }),
            ) => {
                graph.exists = false;
                if graph.retain_ms > 1_000_000 && kind != Kind::Delete {
                    self.fail("a graph has disappeared");
                }
            }
            (
                Kind::Submit,
                Reply::Rejected(Reject {
                    code: Code::GraphDeleting,
                    ..
                }),
            ) => {
                // A new number ends the repetition of the old request.
                self.app.operations += 1;
                operation.no = self.app.operations;
                let next = operation.no;
                self.app.graphs[no].operation = Some(operation);
                return self.after(5_000, Action::App(AppStep::Again(no, next)));
            }
            (kind, reply) => self.fail(format!("{kind:?} was answered with {reply:?}")),
        }
        self.next_operation(no);
    }

    fn spec(&mut self, no: usize, count: usize) -> TaskSpec {
        let kind = if self.rng.chance(5) {
            "bad"
        } else if self.rng.chance(20) {
            "const"
        } else {
            "job"
        };
        let mut after = Vec::new();
        for parent in 0..no {
            if self.rng.below(count.max(4)) < 2 {
                let on = if self.rng.chance(30) {
                    Condition::Settled
                } else {
                    Condition::Succeeded
                };
                after.push(Dependency {
                    key: numbered('k', parent),
                    on,
                });
            }
        }
        // The order must not matter.
        after.reverse();
        TaskSpec {
            key: numbered('k', no),
            kind: name(kind),
            pool: pool_name(self.rng.below(self.config.pools)),
            class: u8::try_from(self.rng.below(3)).unwrap_or(0),
            max_tries: if self.config.exact {
                100
            } else {
                1 + u32::try_from(self.rng.below(5)).unwrap_or(0)
            },
            max_attempts: if self.config.exact {
                1_000
            } else {
                1 + u32::try_from(self.rng.below(12)).unwrap_or(0)
            },
            delay_ms: self.delay(15),
            after,
            payload: self.payload(),
            known: None,
        }
    }

    fn delay(&mut self, percent: u32) -> Option<i64> {
        let delay = *self.rng.pick(&[1, 3_000, 400_000]);
        self.rng.chance(percent).then_some(delay)
    }

    /// Adds a result that the application has seen for this task, whether it still fits or not.
    fn add_known(&mut self, no: usize, spec: &mut TaskSpec) {
        let key = (self.app.graphs[no].id.clone(), spec.key.clone());
        let known = self.app.results.get(&key).cloned().unwrap_or_default();
        spec.known =
            (!known.is_empty() && self.rng.chance(70)).then(|| self.rng.pick(&known).clone());
    }

    fn payload(&mut self) -> stepwell_core::Bytes {
        self.rng.below(3).to_string().into_bytes().into()
    }

    fn submission(&mut self, no: usize) -> Event {
        let before: Vec<TaskSpec> = self.app.graphs[no].want.values().cloned().collect();
        let mut tasks: Vec<TaskSpec> = if !before.is_empty() && self.rng.chance(70) {
            // The same work again, for example because the graph was deleted.
            before
        } else {
            let count = 1 + self.rng.below(self.config.tasks);
            (0..count).map(|task| self.spec(task, count)).collect()
        };
        for spec in &mut tasks {
            if self.rng.chance(5) {
                spec.payload = self.payload();
            }
            self.add_known(no, spec);
        }
        Event::Submit(Submission {
            owner: numbered('o', no % 2),
            sink: Some(name("app")),
            retain_ms: self.app.graphs[no].retain_ms,
            tasks,
        })
    }

    fn amendment(&mut self, no: usize) -> Event {
        let want = self.app.graphs[no].want.clone();
        let mut put = Vec::new();
        for spec in want.values() {
            if !self.rng.chance(20) {
                continue;
            }
            let mut spec = spec.clone();
            if self.rng.chance(60) {
                spec.payload = self.payload();
            }
            if self.rng.chance(30) {
                spec.class = u8::try_from(self.rng.below(3)).unwrap_or(0);
            }
            if self.rng.chance(20) {
                spec.pool = pool_name(self.rng.below(self.config.pools));
            }
            if self.rng.chance(20) {
                spec.delay_ms = self.delay(50);
            }
            self.add_known(no, &mut spec);
            put.push(spec);
        }
        let mut remove: Vec<Name> = Vec::new();
        if want.len() > 1 && self.rng.chance(30) {
            let needed: BTreeSet<&Name> = want
                .values()
                .flat_map(|spec| spec.after.iter().map(|dep| &dep.key))
                .collect();
            let free: Vec<&Name> = want
                .keys()
                .filter(|key| !needed.contains(key) && put.iter().all(|spec| spec.key != **key))
                .collect();
            if !free.is_empty() {
                remove.push((*self.rng.pick(&free)).clone());
            }
        }
        let left: Vec<Name> = want
            .keys()
            .filter(|key| !remove.contains(key))
            .cloned()
            .collect();
        if self.rng.chance(40) {
            let key = numbered('n', self.rng.below(5));
            if !want.contains_key(&key) {
                let mut spec = self.spec(0, 1);
                spec.key = key;
                spec.after = left
                    .iter()
                    .filter(|_| self.rng.chance(30))
                    .map(|key| Dependency {
                        key: key.clone(),
                        on: Condition::Settled,
                    })
                    .collect();
                put.push(spec);
            }
        }
        let mut rerun = Vec::new();
        if !left.is_empty() && self.rng.chance(30) {
            rerun.push(self.rng.pick(&left).clone());
        }
        let base_revision = self.app.graphs[no].revision;
        Event::Amend(Amendment {
            base_revision,
            put,
            remove,
            rerun,
        })
    }

    /// A batch of events has arrived at the application.
    pub fn pushed(&mut self, graph: &GraphRef, events: &[EventRow]) {
        let unit = graph.unit();
        let incarnation = graph.incarnation;
        if self.strikes(self.config.faults.refuse) {
            self.count("push failed");
            let event = Event::FeedFailed { incarnation };
            return self.transmit(&Action::Arrive(unit, Message::Graph(event), Origin::Nobody));
        }
        let key = (graph.id.clone(), incarnation);
        let first = events.first().map_or(1, |event| event.seq);
        let mut feed = self.app.feeds.remove(&key).unwrap_or_else(|| Feed {
            seq: first - 1,
            ..Feed::default()
        });
        for event in events {
            if event.seq <= feed.seq {
                continue;
            }
            if event.seq != feed.seq + 1 {
                self.fail(format!("{unit}: event {} follows {}", event.seq, feed.seq));
            }
            feed.seq = event.seq;
            let body = String::from_utf8_lossy(&event.body).into_owned();
            if &*event.kind == "graph.settled" {
                let revision = body["{\"revision\":".len()..].split(',').next();
                feed.settled = revision.and_then(|text| text.parse().ok());
            }
            let (Some(task), Some(generation)) = (&event.task_key, event.generation) else {
                continue;
            };
            let outcome = (task.clone(), generation);
            if feed
                .outcomes
                .insert(outcome.clone(), event.kind.to_string())
                .is_some()
            {
                self.fail(format!("{unit}: two events for {outcome:?}"));
            }
            let result = known(&body);
            if body.contains("\"reused\":true") {
                self.count("reused");
                if feed.outcomes.keys().filter(|(key, _)| key == task).count() == 1 {
                    // This graph has never run the task.
                    self.count("reused from another graph");
                    let key = (graph.id.clone(), task.clone());
                    let seen = self.app.results.get(&key);
                    if !seen.is_some_and(|seen| result.as_ref().is_some_and(|r| seen.contains(r))) {
                        self.fail(format!(
                            "{unit}: {task} has a result that nobody has reported"
                        ));
                    }
                }
                let rerun = (incarnation, outcome.0, generation);
                if self
                    .app
                    .graphs
                    .iter()
                    .any(|g| g.id == graph.id && g.reruns.contains(&rerun))
                {
                    self.fail(format!(
                        "{unit}: {rerun:?} should run again, but was reused"
                    ));
                }
            }
            if let Some(result) = result {
                let key = (graph.id.clone(), task.clone());
                let results = self.app.results.entry(key).or_default();
                if !results.contains(&result) {
                    results.push(result);
                }
            }
        }
        let seq = feed.seq;
        self.app.feeds.insert(key, feed);
        let event = Event::FeedAcked { incarnation, seq };
        self.transmit(&Action::Arrive(unit, Message::Graph(event), Origin::Nobody));
    }
}

/// The result in the body of `task.succeeded`, as an application keeps it.
fn known(body: &str) -> Option<Known> {
    let rest = body.strip_prefix("{\"result\":")?;
    let (result, rest) = rest.rsplit_once(",\"digest\":\"")?;
    let (digest, rest) = rest.split_once("\",\"inputs_hash\":\"")?;
    let (inputs, _) = rest.split_once('"')?;
    Some(Known {
        result: result.as_bytes().to_vec().into(),
        digest: Hash::from_text(digest)?,
        inputs: Hash::from_text(inputs)?,
    })
}
