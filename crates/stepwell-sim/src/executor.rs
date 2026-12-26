//! Simulated executors. They follow the obligations in `docs/protocol.md`, but they can be slow,
//! crash, and report late.

use std::collections::{BTreeMap, BTreeSet};

use stepwell_core::Name;
use stepwell_core::graph::{
    Caller, Code, Dispatch, Event, Reject, Reply, Report, Started, admit_inputs,
};
use stepwell_core::hash::Hash;
use stepwell_core::model::{Outcome, TaskState};

use crate::world::{Action, Message, Origin, World, graph_unit, name};

#[derive(Clone, Copy, Debug)]
pub(crate) enum Tick {
    AskAgain,
    Guard,
    Heartbeat,
    Finish,
    Die,
    ReportLate,
    ReportAgain,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Starting,
    Working,
    Stopped,
    Reported,
}

struct Execution {
    dispatch: Dispatch,
    caller: Caller,
    phase: Phase,
    asked: u32,
    pool: Name,
    lease_end: i64,
    end: i64,
    heartbeat: i64,
    output: Option<String>,
    report: Option<Report>,
    reported: u32,
}

#[derive(Default)]
pub(crate) struct Executors {
    all: BTreeMap<usize, Execution>,
    count: usize,
    working: BTreeMap<Name, BTreeSet<usize>>,
    admitted: BTreeMap<(Name, i64, u32), usize>,
}

impl Executors {
    /// All executors stop at once.
    pub fn halt(&mut self) {
        self.all.clear();
        self.working.clear();
    }

    pub fn are_idle(&self) -> bool {
        self.working.values().all(BTreeSet::is_empty)
    }
}

/// What a task computes from its payload and its inputs.
pub(crate) fn output(
    kind: &str,
    payload: &str,
    inputs: &[(Name, TaskState, Option<Hash>)],
) -> String {
    let inputs: Vec<String> = inputs
        .iter()
        .map(|(key, state, digest)| {
            let digest = digest
                .filter(|_| *state == TaskState::Succeeded)
                .map(|d| d.to_text());
            format!("{key}={state}:{}", digest.unwrap_or_default())
        })
        .collect();
    format!(
        "\"{kind} {payload} {}\"",
        Hash::of_bytes(inputs.join(",").as_bytes()).to_text()
    )
}

/// Tasks of the kind `const` produce the same content for all inputs.
pub(crate) fn digest(kind: &str, output: &str) -> Hash {
    Hash::of_bytes(if kind == "const" {
        b"same"
    } else {
        output.as_bytes()
    })
}

impl World<'_> {
    pub fn dispatched(&mut self, dispatch: Dispatch) {
        let id = self.executors.count;
        self.executors.count += 1;
        let caller = Caller {
            incarnation: dispatch.graph.incarnation,
            task: dispatch.task.clone(),
            attempt: dispatch.attempt,
            executor: name(&format!("e{id}")),
        };
        self.executors.all.insert(
            id,
            Execution {
                pool: dispatch.route.clone(),
                dispatch,
                caller,
                phase: Phase::Starting,
                asked: 0,
                lease_end: 0,
                end: 0,
                heartbeat: 0,
                output: None,
                report: None,
                reported: 0,
            },
        );
        self.ask_to_start(id);
    }

    fn call(&mut self, id: usize, event: Event) {
        let Some(execution) = self.executors.all.get(&id) else {
            return;
        };
        let unit = graph_unit(&execution.dispatch.graph.id);
        let origin = Origin::Executor { id, sent: self.now };
        self.transmit(&Action::Arrive(unit, Message::Graph(event), origin));
    }

    fn ask_to_start(&mut self, id: usize) {
        let Some(execution) = self.executors.all.get_mut(&id) else {
            return;
        };
        if execution.phase != Phase::Starting || execution.asked == 3 {
            return;
        }
        execution.asked += 1;
        let event = Event::Start(execution.caller.clone());
        self.call(id, event);
        self.after(700, Action::Executor(id, Tick::AskAgain));
    }

    pub fn executor_answer(&mut self, id: usize, sent: i64, reply: Reply) {
        let Some(execution) = self.executors.all.get_mut(&id) else {
            return;
        };
        match reply {
            Reply::Started(started) => self.begin(id, sent, &started),
            Reply::Extended(lease) => {
                if execution.phase == Phase::Working {
                    // Answers can overtake each other.
                    execution.lease_end = execution.lease_end.max(sent + lease.lease_ms);
                }
            }
            Reply::Completed(_) => execution.phase = Phase::Reported,
            Reply::Rejected(Reject { code, .. }) => {
                let phase = execution.phase;
                match (phase, code) {
                    (Phase::Starting, Code::AlreadyStarted) => {
                        self.count("claimed: already_started");
                        self.stop(id, Phase::Reported);
                    }
                    (Phase::Starting, Code::AttemptOver) => {
                        self.count("over: start");
                        self.stop(id, Phase::Reported);
                    }
                    (Phase::Working, Code::AttemptOver) => {
                        self.count("over: heartbeat");
                        self.stop(id, Phase::Stopped);
                    }
                    (Phase::Stopped | Phase::Reported, _) => {}
                    (_, code) => self.fail(format!("an executor got {code:?}")),
                }
            }
            reply => self.fail(format!("an executor got {reply:?}")),
        }
    }

    fn stop(&mut self, id: usize, phase: Phase) {
        let Some(execution) = self.executors.all.get_mut(&id) else {
            return;
        };
        execution.phase = phase;
        if let Some(working) = self.executors.working.get_mut(&execution.pool) {
            working.remove(&id);
        }
    }

    fn begin(&mut self, id: usize, sent: i64, started: &Started) {
        let (now, lease) = (self.now, started.lease);
        let Some(execution) = self.executors.all.get_mut(&id) else {
            return;
        };
        if execution.phase != Phase::Starting {
            return;
        }
        let graph = execution.dispatch.graph.clone();
        let key = (
            graph.id.clone(),
            graph.incarnation,
            execution.caller.attempt,
        );
        let first = *self.executors.admitted.entry(key).or_insert(id);
        if first != id {
            return self.fail("two executors were admitted for one attempt");
        }
        execution.lease_end = sent + lease.lease_ms;
        execution.end = sent + lease.remaining_ms;
        execution.heartbeat = started.heartbeat_ms;
        if now >= execution.lease_end.min(execution.end) {
            return self.stop(id, Phase::Stopped);
        }
        // Read the inputs.
        let data = self
            .store
            .memory()
            .graphs
            .get(&graph_unit(&graph.id))
            .cloned();
        let caller = &execution.caller;
        let Some(data) = data else {
            return self.stop(id, Phase::Reported);
        };
        let task = data.task(&caller.task);
        let attempt = task.and_then(|task| data.attempts.get(&(task.task_no, caller.attempt)));
        if admit_inputs(data.graph.as_ref(), attempt, caller, now).is_err() {
            return self.stop(id, Phase::Stopped);
        }
        let (Some(task), Some(attempt)) = (task, attempt) else {
            return;
        };
        let inputs: Vec<_> = data
            .deps(task.task_no)
            .into_iter()
            .map(|dep| (dep.key, dep.state, dep.digest))
            .collect();
        let payload = String::from_utf8_lossy(&data.bodies[&task.task_no].payload).into_owned();
        execution.output = Some(output(&task.kind, &payload, &inputs));
        execution.phase = Phase::Working;
        execution.pool = attempt.pool_id.clone();
        let (pool, lease_end, end) = (
            execution.pool.clone(),
            execution.lease_end.min(execution.end),
            execution.end,
        );
        let working = self.executors.working.entry(pool.clone()).or_default();
        working.insert(id);
        let (used, limit) = (working.len(), self.limits[&pool] as usize);
        if used > limit {
            return self.fail(format!(
                "{used} executors work for {pool}, which has {limit} slots"
            ));
        }
        self.after(lease_end - now, Action::Executor(id, Tick::Guard));
        self.after(started.heartbeat_ms, Action::Executor(id, Tick::Heartbeat));
        self.count(if started.heartbeat_ms > 20_000 {
            "lease: long"
        } else {
            "lease: short"
        });
        if self.strikes(self.config.faults.death) {
            let delay = self.rng.millis(50_000);
            return self.after(delay, Action::Executor(id, Tick::Die));
        }
        let duration = if self.strikes(self.config.faults.slow) {
            if self.rng.chance(50) {
                end - sent - 1
            } else {
                self.rng.millis(900_000)
            }
        } else {
            self.rng.millis(40_000)
        };
        self.after(duration, Action::Executor(id, Tick::Finish));
    }

    pub fn executor_tick(&mut self, id: usize, tick: Tick) {
        let now = self.now;
        let Some(execution) = self.executors.all.get(&id) else {
            return;
        };
        let working = execution.phase == Phase::Working;
        match tick {
            Tick::AskAgain => self.ask_to_start(id),
            Tick::Guard if working => {
                let limit = execution.lease_end.min(execution.end);
                if now < limit {
                    return self.after(limit - now, Action::Executor(id, Tick::Guard));
                }
                self.stop(id, Phase::Stopped);
                if self.rng.chance(80) {
                    let delay = self.rng.millis(400_000);
                    self.after(delay, Action::Executor(id, Tick::ReportLate));
                }
            }
            Tick::Heartbeat if working => {
                let event = Event::Heartbeat(execution.caller.clone());
                let pause = execution.heartbeat;
                self.call(id, event);
                self.after(pause, Action::Executor(id, Tick::Heartbeat));
            }
            Tick::Die if working => {
                self.count("fault: executor died");
                self.stop(id, Phase::Reported);
            }
            Tick::Finish if working => {
                self.stop(id, Phase::Stopped);
                let report = self.outcome(id);
                self.report(id, report);
            }
            Tick::ReportLate if execution.report.is_none() => {
                if *execution.dispatch.kind != *"bad" {
                    self.count("late success");
                    let report = self.success(id);
                    self.report(id, report);
                }
            }
            Tick::ReportAgain if execution.phase == Phase::Stopped => {
                if let Some(report) = execution.report.clone() {
                    self.report(id, report);
                }
            }
            _ => {}
        }
    }

    fn success(&self, id: usize) -> Report {
        let execution = &self.executors.all[&id];
        let output = execution.output.clone().unwrap_or_default();
        Report::Succeeded {
            digest: (*execution.dispatch.kind == *"const")
                .then(|| digest(&execution.dispatch.kind, &output)),
            result: output.into_bytes().into(),
        }
    }

    fn outcome(&mut self, id: usize) -> Report {
        let kind = self.executors.all[&id].dispatch.kind.clone();
        let class = if *kind == *"bad" {
            Outcome::Permanent
        } else if self.outage.contains(&self.now) {
            Outcome::Unavailable
        } else if self.strikes(self.config.faults.failure) {
            *self.rng.pick(&[
                Outcome::Transient,
                Outcome::Transient,
                Outcome::Transient,
                Outcome::Throttled,
                Outcome::Throttled,
                Outcome::Unavailable,
                Outcome::Unavailable,
                Outcome::Unavailable,
                Outcome::Unavailable,
                Outcome::Operator,
            ])
        } else {
            return self.success(id);
        };
        let retry_after_ms = if self.rng.chance(20) { 5_000 } else { 0 };
        Report::Failed {
            class,
            message: "simulated \"error\"".into(),
            retry_after_ms,
        }
    }

    fn report(&mut self, id: usize, report: Report) {
        let Some(execution) = self.executors.all.get_mut(&id) else {
            return;
        };
        if execution.reported == 10 && !self.calm {
            return;
        }
        execution.reported += 1;
        execution.report = Some(report.clone());
        let event = Event::Complete(execution.caller.clone(), report);
        self.call(id, event);
        self.after(1_000, Action::Executor(id, Tick::ReportAgain));
    }
}
