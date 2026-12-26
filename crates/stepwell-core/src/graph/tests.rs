//! Tests of single transitions, named after the rows of the tables in `docs/core.md`.

use super::*;
use crate::constants::{
    ACCEPT_MARGIN, FOLLOW_UP_BYTES, FOLLOW_UP_ROWS, LATE_TIMER, MAX_PAYLOAD, RESOLVE_BATCH,
    SHORT_ATTEMPT, SLOT_MARGIN, START_WINDOW, heartbeat, lease,
};
use crate::memory::{Committed, Data, GraphData, transact};
use crate::message::{Grant, GraphRef, Offer};
use crate::model::{AttemptState, Condition, GraphState, Outcome, TaskState};
use crate::{Context, Millis, Name, Step, Unit, UnitId};

const NOW: Millis = 1_000_000_000_000;
/// Longest time of an attempt.
const LIMIT: Millis = 600_000;
const LEASE: Millis = lease(LIMIT);

fn name(text: &str) -> Name {
    Name::new(text).unwrap()
}

/// A graph with a clock.
struct Bench {
    data: GraphData,
    now: Millis,
    slot: i64,
    limit: Millis,
}

fn spec(key: &str, after: &[(&str, Condition)]) -> TaskSpec {
    TaskSpec {
        key: name(key),
        kind: name("job"),
        pool: name("p"),
        class: 2,
        max_tries: 2,
        max_attempts: 1_000,
        delay_ms: None,
        after: after
            .iter()
            .map(|(key, on)| Dependency {
                key: name(key),
                on: *on,
            })
            .collect(),
        payload: (*b"1").into(),
        known: None,
    }
}

fn submission(tasks: Vec<TaskSpec>) -> Submission {
    Submission {
        owner: name("o"),
        sink: Some(name("app")),
        retain_ms: 1_000,
        tasks,
    }
}

fn caller(task: &str, attempt: u32) -> Caller {
    Caller {
        incarnation: NOW,
        task: name(task),
        attempt,
        executor: name("e"),
    }
}

fn success(result: &str) -> Report {
    Report::Succeeded {
        result: result.as_bytes().into(),
        digest: None,
    }
}

fn failure(class: Outcome) -> Report {
    Report::Failed {
        class,
        message: "no".into(),
        retry_after_ms: 0,
    }
}

impl Bench {
    fn new(tasks: Vec<TaskSpec>) -> Self {
        let mut bench = Self {
            data: GraphData::default(),
            now: NOW,
            slot: 0,
            limit: LIMIT,
        };
        let reply = bench.reply(Event::Submit(submission(tasks)));
        assert!(
            matches!(
                reply,
                Reply::Applied {
                    revision: 1,
                    replayed: false,
                    ..
                }
            ),
            "{reply:?}"
        );
        bench
    }

    fn run(&mut self, event: Event) -> Committed<Graph> {
        self.run_together(vec![event])
    }

    /// Runs events in one transaction.
    fn run_together(&mut self, events: Vec<Event>) -> Committed<Graph> {
        self.run_in(Context::new(self.now, 7, 1), events)
    }

    fn run_in(&mut self, context: Context, events: Vec<Event>) -> Committed<Graph> {
        let id = UnitId::graph(name("n"), name("g"));
        transact(&mut self.data, id, events, context)
    }

    fn reply(&mut self, event: Event) -> Reply {
        self.run(event).replies.remove(0)
    }

    fn code(&mut self, event: Event) -> Code {
        match self.reply(event) {
            Reply::Rejected(reject) => reject.code,
            reply => panic!("not refused: {reply:?}"),
        }
    }

    fn offer(&self, slot: i64) -> Event {
        let graph = GraphRef {
            namespace: name("n"),
            id: name("g"),
            incarnation: NOW,
        };
        Event::Grant(Grant {
            graph,
            pool: name("p"),
            acked_seq: 0,
            route: name("r"),
            max_attempt_ms: self.limit,
            offers: vec![Offer {
                slot,
                class: 2,
                expires_at: self.now + START_WINDOW + self.limit + SLOT_MARGIN,
            }],
        })
    }

    /// Grants a slot and returns the number of the attempt.
    fn grant(&mut self) -> u32 {
        self.slot += 1;
        let event = self.offer(self.slot);
        let commands = self.run(event).commands;
        let attempt = commands.into_iter().find_map(|command| match command {
            Command::Dispatch(dispatch) => Some(dispatch.attempt),
            _ => None,
        });
        attempt.expect("a ready task gets the slot")
    }

    /// Grants a slot and starts the attempt.
    fn begin(&mut self, task: &str) -> u32 {
        let attempt = self.grant();
        let reply = self.reply(Event::Start(caller(task, attempt)));
        assert!(matches!(reply, Reply::Started(_)), "{reply:?}");
        attempt
    }

    fn state(&self, task: &str) -> TaskState {
        self.data.task(task).unwrap().state
    }

    fn attempt(&self, task: &str, attempt: u32) -> AttemptState {
        self.data.attempts[&(self.data.task(task).unwrap().task_no, attempt)].state
    }

    fn graph(&self) -> GraphState {
        self.data.graph.as_ref().unwrap().state
    }

    fn outcome(&self, slot: i64) -> Option<Outcome> {
        self.data.slots[&(name("p"), slot)].outcome
    }

    fn last_event(&self) -> String {
        let (_, event) = self.data.events.last_key_value().unwrap();
        format!("{} {}", event.kind, String::from_utf8_lossy(&event.body))
    }

    fn complete(&mut self, task: &str, attempt: u32, report: Report) -> Completed {
        match self.reply(Event::Complete(caller(task, attempt), report)) {
            Reply::Completed(completed) => completed,
            reply => panic!("{reply:?}"),
        }
    }

    fn accepted(&mut self, task: &str, attempt: u32, report: Report) {
        assert_eq!(self.complete(task, attempt, report), Ok(()));
    }

    fn amend(&mut self, put: Vec<TaskSpec>, remove: &[&str], rerun: &[&str]) -> Reply {
        let base_revision = self.data.graph.as_ref().unwrap().revision;
        self.reply(Event::Amend(Amendment {
            base_revision,
            put,
            remove: remove.iter().map(|key| name(key)).collect(),
            rerun: rerun.iter().map(|key| name(key)).collect(),
        }))
    }
}

#[test]
fn an_empty_graph_settles_at_once() {
    let bench = Bench::new(Vec::new());
    assert_eq!(bench.graph(), GraphState::Settled);
    assert!(
        bench
            .last_event()
            .starts_with("graph.settled {\"revision\":1,")
    );
}

/// A task with a delay in milliseconds.
fn delayed(key: &str, after: &[(&str, Condition)], delay: Millis) -> TaskSpec {
    TaskSpec {
        delay_ms: Some(delay),
        ..spec(key, after)
    }
}

#[test]
fn a_task_waits_for_its_delay_after_its_dependencies() {
    let after = [("a", Condition::Succeeded)];
    let mut bench = Bench::new(vec![spec("a", &[]), delayed("b", &after, 5_000)]);
    let attempt = bench.begin("a");
    bench.now += 1_000;
    let done = Event::Complete(caller("a", attempt), success("1"));
    let committed = bench.run(done);
    assert_eq!(bench.state("b"), TaskState::RetryWait);
    assert_eq!(committed.wake_at, Some(NOW + 6_000));
    // The pool does not hear of the task yet.
    let waiting = committed.commands.iter().find_map(|command| match command {
        Command::SendReport(report) => Some(report.waiting.clone()),
        _ => None,
    });
    assert_eq!(waiting, Some(Vec::new()));
    bench.now = NOW + 5_999;
    bench.run(Event::Timer);
    assert_eq!(bench.state("b"), TaskState::RetryWait);
    bench.now = NOW + 6_000;
    bench.run(Event::Timer);
    assert_eq!(bench.state("b"), TaskState::Ready);
    // The wait for a slot begins now, and a retry does not wait for the delay again.
    assert_eq!(bench.data.task("b").unwrap().ready_at, Some(NOW + 6_000));
    let attempt = bench.begin("b");
    bench.accepted("b", attempt, failure(Outcome::Operator));
    assert_eq!(bench.state("b"), TaskState::Ready);
    // Another generation waits again.
    bench.amend(Vec::new(), &[], &["b"]);
    assert_eq!(bench.state("b"), TaskState::RetryWait);
}

#[test]
fn a_new_delay_counts_from_the_same_moment() {
    let mut bench = Bench::new(vec![delayed("a", &[], 5_000), delayed("b", &[], 5_000)]);
    bench.now += 2_000;
    bench.amend(vec![delayed("a", &[], 9_000), spec("b", &[])], &[], &[]);
    let wake_at = |bench: &Bench, key| bench.data.task(key).unwrap().wake_at;
    assert_eq!(wake_at(&bench, "a"), Some(NOW + 9_000));
    assert_eq!(
        wake_at(&bench, "b"),
        Some(NOW),
        "without a delay, it is due"
    );
    assert_eq!(bench.data.task("a").unwrap().generation, 1);
    bench.run(Event::Timer);
    assert_eq!(bench.state("a"), TaskState::RetryWait);
    assert_eq!(bench.state("b"), TaskState::Ready);
    // A task that has started already is not affected.
    bench.begin("b");
    bench.amend(vec![delayed("b", &[], 9_000)], &[], &[]);
    assert_eq!(bench.state("b"), TaskState::Running);
}

#[test]
fn a_reused_result_does_not_wait() {
    let mut bench = Bench::new(vec![delayed("a", &[], 5_000)]);
    bench.now += 5_000;
    bench.run(Event::Timer);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("1"));
    let mut other = delayed("a", &[], 5_000);
    other.payload = (*b"2").into();
    bench.amend(vec![other], &[], &[]);
    assert_eq!(bench.state("a"), TaskState::RetryWait);
    bench.amend(vec![delayed("a", &[], 5_000)], &[], &[]);
    bench.run(Event::Timer);
    assert_eq!(bench.state("a"), TaskState::Succeeded);
}

#[test]
fn a_canceled_graph_does_not_wait_for_delays() {
    let mut bench = Bench::new(vec![delayed("a", &[], 5_000)]);
    bench.run(Event::Cancel);
    assert_eq!(bench.graph(), GraphState::Canceled);
    assert_eq!(bench.state("a"), TaskState::Canceled);
}

#[test]
fn a_repeated_submission_is_recognized_even_after_an_amendment() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    bench.amend(vec![spec("b", &[])], &[], &[]);
    let again = bench.reply(Event::Submit(submission(vec![spec("a", &[])])));
    assert_eq!(
        again,
        Reply::Applied {
            incarnation: NOW,
            revision: 2,
            replayed: true
        }
    );
    let other = Event::Submit(submission(vec![spec("b", &[])]));
    assert_eq!(bench.code(other), Code::GraphExists);
}

#[test]
fn an_invalid_graph_leaves_no_rows() {
    let mut bench = Bench {
        data: GraphData::default(),
        now: NOW,
        slot: 0,
        limit: LIMIT,
    };
    let settled = Condition::Settled;
    for tasks in [
        vec![spec("a", &[("a", settled)])],
        vec![spec("a", &[("b", settled)]), spec("b", &[("a", settled)])],
        vec![spec("a", &[("missing", settled)])],
        vec![spec("a", &[]), spec("a", &[])],
        vec![
            spec("b", &[]),
            spec("a", &[("b", settled), ("b", Condition::Succeeded)]),
        ],
    ] {
        assert_eq!(
            bench.code(Event::Submit(submission(tasks))),
            Code::InvalidGraph
        );
        assert_eq!(bench.data, GraphData::default());
    }
}

#[test]
fn limits_of_a_task_are_checked() {
    let mut bench = Bench::new(Vec::new());
    for (change, code) in [
        (
            (|task| task.class = 10) as fn(&mut TaskSpec),
            Code::InvalidRequest,
        ),
        (|task| task.max_tries = 0, Code::InvalidRequest),
        (|task| task.max_tries = 101, Code::InvalidRequest),
        (|task| task.max_attempts = 0, Code::InvalidRequest),
        (|task| task.max_attempts = 1_001, Code::InvalidRequest),
        (|task| task.delay_ms = Some(0), Code::InvalidRequest),
        (
            |task| task.delay_ms = Some(31_536_000_001),
            Code::InvalidRequest,
        ),
        (
            |task| task.payload = vec![b'1'; 65_537].into(),
            Code::TooLarge,
        ),
    ] {
        let mut task = spec("a", &[]);
        change(&mut task);
        assert!(matches!(bench.amend(vec![task], &[], &[]), Reply::Rejected(r) if r.code == code));
    }
}

#[test]
fn a_graph_has_at_most_20000_tasks_and_32_pools() {
    let mut bench = Bench::new(Vec::new());
    let many = (0..20_001).map(|no| spec(&format!("t{no}"), &[])).collect();
    assert!(
        matches!(bench.amend(many, &[], &[]), Reply::Rejected(r) if r.code == Code::InvalidGraph)
    );
    let pools = |count| {
        (0..count)
            .map(|no| TaskSpec {
                pool: name(&format!("p{no}")),
                ..spec(&format!("t{no}"), &[])
            })
            .collect::<Vec<_>>()
    };
    assert!(matches!(
        bench.amend(pools(33), &[], &[]),
        Reply::Rejected(_)
    ));
    assert!(matches!(
        bench.amend(pools(32), &[], &[]),
        Reply::Applied { .. }
    ));
}

#[test]
fn an_amendment_needs_the_current_revision() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let change = |base_revision, key: &str| {
        Event::Amend(Amendment {
            base_revision,
            put: vec![spec(key, &[])],
            remove: Vec::new(),
            rerun: Vec::new(),
        })
    };
    assert_eq!(bench.code(change(2, "b")), Code::RevisionConflict);
    assert_eq!(bench.code(change(0, "b")), Code::RevisionConflict);
    assert!(matches!(
        bench.reply(change(1, "b")),
        Reply::Applied {
            replayed: false,
            ..
        }
    ));
    assert!(matches!(
        bench.reply(change(1, "b")),
        Reply::Applied { replayed: true, .. }
    ));
    assert_eq!(bench.code(change(1, "c")), Code::RevisionConflict);
}

#[test]
fn invalid_amendments_change_nothing() {
    let mut bench = Bench::new(vec![
        spec("a", &[]),
        spec("b", &[("a", Condition::Settled)]),
    ]);
    let before = bench.data.clone();
    for (put, remove, rerun) in [
        (vec![], vec!["a"], vec![]),
        (vec![], vec!["x"], vec![]),
        (vec![], vec![], vec!["x"]),
        (vec![spec("b", &[])], vec!["b"], vec![]),
        (vec![], vec!["b"], vec!["b"]),
        (
            vec![spec("a", &[("b", Condition::Settled)])],
            vec![],
            vec![],
        ),
    ] {
        let reply = bench.amend(put, &remove, &rerun);
        assert!(
            matches!(&reply, Reply::Rejected(r) if r.code == Code::InvalidGraph),
            "{reply:?}"
        );
        assert_eq!(bench.data, before);
    }
}

#[test]
fn only_affected_tasks_run_again_and_equal_results_stop_the_change() {
    let chain = |payload: &str| {
        let mut first = spec("a", &[]);
        first.payload = payload.as_bytes().into();
        first
    };
    let mut bench = Bench::new(vec![
        chain("1"),
        spec("b", &[("a", Condition::Succeeded)]),
        spec("other", &[]),
    ]);
    // Slots go to ready tasks in submission order.
    for task in ["a", "b", "other"] {
        let attempt = bench.begin(task);
        assert_eq!(bench.complete(task, attempt, success("\"same\"")), Ok(()));
        if task == "a" {
            // `b` was submitted before `other`, so it is first in line now.
            assert_eq!(bench.state("b"), TaskState::Ready);
        }
    }
    assert_eq!(bench.graph(), GraphState::Settled);
    bench.amend(vec![chain("2")], &[], &[]);
    assert_eq!(bench.graph(), GraphState::Active);
    assert_eq!(bench.state("other"), TaskState::Succeeded);
    assert_eq!(bench.state("b"), TaskState::Blocked);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("\"same\""));
    // The digest of `a` did not change, so `b` keeps its result without an attempt.
    assert_eq!(bench.state("b"), TaskState::Succeeded);
    assert_eq!(bench.data.task("b").unwrap().generation, 2);
    assert_eq!(bench.graph(), GraphState::Settled);
    let reused = bench.data.events.values().rev().nth(1).unwrap();
    assert!(String::from_utf8_lossy(&reused.body).contains("\"reused\":true,\"timing\":null"));
}

#[test]
fn a_result_from_before_is_used_only_for_the_same_inputs() {
    let on = Condition::Succeeded;
    let mut first = Bench::new(vec![spec("a", &[]), spec("b", &[("a", on)])]);
    let attempt = first.begin("a");
    first.accepted("a", attempt, success("1"));
    let attempt = first.begin("b");
    first.accepted("b", attempt, success("2"));
    let known = |key: &str, after: &[(&str, Condition)], payload: &[u8]| {
        let row = first.data.task(key).unwrap();
        TaskSpec {
            payload: payload.into(),
            known: Some(Known {
                result: first.data.bodies[&row.task_no].result.clone().unwrap(),
                digest: row.result_digest.unwrap(),
                inputs: row.result_hash.unwrap(),
            }),
            ..spec(key, after)
        }
    };
    let same = vec![known("a", &[], b"1"), known("b", &[("a", on)], b"1")];
    let mut bench = Bench::new(same.clone());
    assert_eq!(bench.graph(), GraphState::Settled);
    assert_eq!(bench.data.task("b").unwrap().attempts, 0);
    // The results belong to the request.
    assert!(matches!(
        bench.reply(Event::Submit(submission(same.clone()))),
        Reply::Applied { replayed: true, .. }
    ));
    let plain = vec![spec("a", &[]), spec("b", &[("a", on)])];
    assert_eq!(
        bench.code(Event::Submit(submission(plain))),
        Code::GraphExists
    );

    // Another payload does not fit the result.
    let mut bench = Bench::new(vec![known("a", &[], b"9"), known("b", &[("a", on)], b"1")]);
    assert_eq!(bench.state("a"), TaskState::Ready);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("1"));
    assert_eq!(bench.state("b"), TaskState::Succeeded);

    // An amendment that goes back to an earlier definition can bring its result.
    bench.amend(vec![known("a", &[], b"1")], &[], &[]);
    assert_eq!(bench.graph(), GraphState::Settled);
    // `rerun` is stronger, and an unchanged definition keeps what it has.
    bench.amend(vec![known("a", &[], b"9")], &[], &["a"]);
    assert_eq!(bench.state("a"), TaskState::Ready);
}

const WAIT: Report = Report::Waiting {
    check_after_ms: 90_000,
};

/// The attempts that a transaction offers to executors.
fn dispatched(committed: &Committed<Graph>) -> Vec<u32> {
    let commands = committed.commands.iter();
    commands
        .filter_map(|command| match command {
            Command::Dispatch(dispatch) => Some(dispatch.attempt),
            _ => None,
        })
        .collect()
}

#[test]
fn a_waiting_task_keeps_its_slot_and_its_deadline() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let first = bench.begin("a");
    let deadline = NOW + LIMIT;
    bench.now += 10_000;
    let committed = bench.run(Event::Complete(caller("a", first), WAIT));
    assert_eq!(dispatched(&committed), []);
    // A repeated report gets the same answer, and a later one cannot take the slot away.
    bench.accepted("a", first, WAIT);
    let late = bench.complete("a", first, success("1"));
    assert_eq!(late, Err(Reason::AttemptOver));
    assert_eq!(bench.outcome(1), None);
    assert_eq!(bench.attempt("a", first), AttemptState::Waited);

    // An early timer does not dispatch the attempt.
    let second = first + 1;
    bench.now += 1;
    assert_eq!(dispatched(&bench.run(Event::Timer)), []);
    bench.now = NOW + 100_000;
    assert_eq!(dispatched(&bench.run(Event::Timer)), [second]);
    let reply = bench.reply(Event::Start(caller("a", second)));
    let Reply::Started(started) = reply else {
        panic!("{reply:?}");
    };
    assert_eq!(started.attempts, 1, "a look is not another attempt");
    assert_eq!(bench.now + started.lease.remaining_ms, deadline);
    bench.now += 5_000;
    bench.accepted("a", second, success("1"));
    assert_eq!(bench.outcome(1), Some(Outcome::Succeeded));
    // The time runs from the beginning of the job.
    let event = bench.data.events.values().rev().nth(1).unwrap();
    let body = String::from_utf8_lossy(&event.body).into_owned();
    assert!(
        body.contains("\"attempts\":1,\"tries\":0,\"wait_ms\":0,\"run_ms\":105000"),
        "{body}"
    );
}

#[test]
fn news_wake_a_waiting_task() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[])]);
    let wake = |bench: &mut Bench, task: &str| bench.reply(Event::Wake(name(task)));
    assert_eq!(wake(&mut bench, "a"), Reply::Woken(false));
    assert_eq!(bench.code(Event::Wake(name("c"))), Code::NotFound);
    let first = bench.begin("a");
    bench.accepted("a", first, WAIT);
    let committed = bench.run(Event::Wake(name("a")));
    assert_eq!(committed.replies, [Reply::Woken(true)]);
    assert_eq!(dispatched(&committed), [first + 1]);
    // The next request finds that an executor is about to look.
    let again = bench.run(Event::Wake(name("a")));
    assert_eq!(dispatched(&again), []);
    assert_eq!(again.replies, [Reply::Woken(true)]);

    // News that come before the executor has reported are not lost.
    bench.reply(Event::Start(caller("a", first + 1)));
    assert_eq!(wake(&mut bench, "a"), Reply::Woken(true));
    let committed = bench.run(Event::Complete(caller("a", first + 1), WAIT));
    assert_eq!(dispatched(&committed), [first + 2]);
    bench.reply(Event::Start(caller("a", first + 2)));
    bench.accepted("a", first + 2, success("1"));
    assert_eq!(wake(&mut bench, "a"), Reply::Woken(false));
}

#[test]
fn a_job_outside_that_never_ends_reaches_the_time_limit() {
    let mut only = spec("a", &[]);
    (only.max_tries, only.max_attempts) = (1, 1);
    let mut bench = Bench::new(vec![only]);
    let first = bench.begin("a");
    let long = Report::Waiting {
        check_after_ms: Millis::MAX,
    };
    bench.accepted("a", first, long);
    bench.now += LIMIT;
    bench.run(Event::Timer);
    assert_eq!(bench.state("a"), TaskState::Failed);
    assert_eq!(bench.outcome(1), Some(Outcome::Timeout));
    let event = bench.data.events.values().rev().nth(1).unwrap();
    let body = String::from_utf8_lossy(&event.body).into_owned();
    assert!(body.contains("did not finish within 600 s"), "{body}");
}

#[test]
fn a_waiting_task_can_be_canceled_and_amended() {
    for cancel in [true, false] {
        let mut bench = Bench::new(vec![spec("a", &[])]);
        let first = bench.begin("a");
        bench.accepted("a", first, WAIT);
        if cancel {
            bench.reply(Event::Cancel);
        } else {
            bench.amend(vec![], &[], &["a"]);
        }
        assert_eq!(bench.attempt("a", first + 1), AttemptState::Superseded);
        assert_eq!(bench.outcome(1), Some(Outcome::Interrupted));
        assert_eq!(
            bench.reply(Event::Wake(name("a"))),
            Reply::Woken(false),
            "canceled: {cancel}"
        );
    }
}

#[test]
fn a_job_outside_keeps_its_slot_while_there_are_no_executors() {
    let mut only = spec("a", &[]);
    only.max_attempts = 1;
    let mut bench = Bench::new(vec![only]);
    bench.limit = 3_600_000;
    let first = bench.begin("a");
    bench.accepted("a", first, WAIT);
    let mut offers = Vec::new();
    for _ in 0..12 {
        bench.now = Data::<Graph>::wake_at(&bench.data).unwrap();
        for attempt in dispatched(&bench.run(Event::Timer)) {
            assert_eq!(attempt, first + 1);
            offers.push((bench.now - NOW) / 1_000);
        }
        // The timer also repeats reports and pushes, which nobody answers here.
        let link = bench.data.links.get_mut("p").unwrap();
        (link.acked_seq, link.wake_at) = (link.seq, None);
        bench.data.graph.as_mut().unwrap().feed_wake_at = None;
    }
    assert_eq!(offers[..6], [90, 120, 180, 300, 600, 900]);
    assert_eq!(bench.state("a"), TaskState::Granted);
    assert_eq!(bench.outcome(1), None);
    // An engine that was away for long offers it as well.
    let mut bench = Bench::new(vec![spec("a", &[])]);
    bench.limit = 3_600_000;
    let first = bench.begin("a");
    bench.accepted("a", first, WAIT);
    bench.now += 90_000 + 2 * START_WINDOW;
    assert_eq!(dispatched(&bench.run(Event::Timer)), [first + 1]);
}

#[test]
fn somebody_looks_after_a_job_before_its_time_is_over() {
    for (limit, last) in [(LIMIT, 540_000), (3_600_000, 3_300_000), (60_000, 54_000)] {
        let mut bench = Bench::new(vec![spec("a", &[])]);
        bench.limit = limit;
        let first = bench.begin("a");
        let long = Report::Waiting {
            check_after_ms: Millis::MAX,
        };
        bench.accepted("a", first, long.clone());
        bench.now = NOW + last;
        assert_eq!(dispatched(&bench.run(Event::Timer)), [first + 1]);
        bench.reply(Event::Start(caller("a", first + 1)));
        // Nobody looks a second time.
        bench.accepted("a", first + 1, long);
        bench.now = NOW + limit;
        assert_eq!(dispatched(&bench.run(Event::Timer)), []);
        assert_eq!(bench.outcome(1), Some(Outcome::Timeout));
    }
}

#[test]
fn a_rerun_does_not_reuse_the_result() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("1"));
    bench.amend(vec![], &[], &["a"]);
    assert_eq!(bench.state("a"), TaskState::Ready);
}

#[test]
fn a_change_of_priority_settles_again_without_running() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("1"));
    let mut urgent = spec("a", &[]);
    urgent.class = 0;
    bench.amend(vec![urgent], &[], &[]);
    assert_eq!(
        (bench.graph(), bench.state("a")),
        (GraphState::Settled, TaskState::Succeeded)
    );
    assert!(
        bench
            .last_event()
            .starts_with("graph.settled {\"revision\":2,")
    );
}

#[test]
fn a_removed_and_added_task_never_repeats_a_generation_or_a_number() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[])]);
    let first = bench.data.task("a").unwrap().clone();
    bench.amend(vec![], &["a"], &[]);
    bench.amend(vec![spec("a", &[])], &[], &[]);
    let second = bench.data.task("a").unwrap();
    assert!(second.generation > first.generation && second.task_no > first.task_no);
}

#[test]
fn a_failed_dependency_skips_tasks_that_need_its_success() {
    let mut bench = Bench::new(vec![
        spec("a", &[]),
        spec("needs", &[("a", Condition::Succeeded)]),
        spec("waits", &[("a", Condition::Settled)]),
        spec("last", &[("needs", Condition::Settled)]),
    ]);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, failure(Outcome::Permanent));
    assert_eq!(bench.state("a"), TaskState::Failed);
    assert_eq!(bench.state("needs"), TaskState::Skipped);
    assert_eq!(bench.state("waits"), TaskState::Ready);
    assert_eq!(bench.state("last"), TaskState::Ready);
}

#[test]
fn only_one_executor_is_admitted() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    let other = Caller {
        executor: name("f"),
        ..caller("a", attempt)
    };
    assert_eq!(
        bench.code(Event::Start(other.clone())),
        Code::AlreadyStarted
    );
    assert_eq!(
        bench.code(Event::Complete(other, success("1"))),
        Code::NotStarted
    );
    bench.now += 1_000;
    let Reply::Started(again) = bench.reply(Event::Start(caller("a", attempt))) else {
        panic!("the same executor may ask again")
    };
    assert_eq!(again.lease.lease_ms, LEASE - 1_000);
    assert_eq!(again.lease.remaining_ms, 599_000);
    assert_eq!(bench.data.task("a").unwrap().attempts, 1);
}

#[test]
fn nobody_can_start_after_the_window_or_with_an_old_incarnation() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.grant();
    let old = Caller {
        incarnation: NOW - 1,
        ..caller("a", attempt)
    };
    assert_eq!(bench.code(Event::Start(old)), Code::AttemptOver);
    assert_eq!(
        bench.code(Event::Start(caller("a", attempt + 1))),
        Code::AttemptOver
    );
    bench.now += START_WINDOW;
    assert_eq!(
        bench.code(Event::Start(caller("a", attempt))),
        Code::AttemptOver
    );
}

#[test]
fn an_attempt_that_nobody_starts_costs_no_try() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.grant();
    for (wait, dispatches) in [(30_000, 1), (60_000, 1), (120_000, 1)] {
        bench.now += wait;
        let commands = bench.run(Event::Timer).commands;
        let sent = commands
            .iter()
            .filter(|c| matches!(c, Command::Dispatch(_)))
            .count();
        assert_eq!(sent, dispatches);
    }
    bench.now = NOW + START_WINDOW;
    bench.run(Event::Timer);
    assert_eq!(bench.state("a"), TaskState::Ready);
    assert_eq!(bench.data.task("a").unwrap().tries, 0);
    assert_eq!(bench.outcome(1), Some(Outcome::Unused));
    // It never started, so nobody can report a result, and nothing is left of it.
    assert!(bench.data.attempts.is_empty());
    let report = success("1");
    assert_eq!(
        bench.complete("a", attempt, report),
        Err(Reason::Superseded)
    );
    assert_eq!(
        bench.code(Event::Start(caller("a", attempt))),
        Code::AttemptOver
    );
}

#[test]
fn heartbeats_extend_the_lease_up_to_the_deadline() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    while bench.now < NOW + 570_000 {
        bench.now += 30_000;
        let reply = bench.reply(Event::Heartbeat(caller("a", attempt), None));
        let Reply::Extended(lease) = reply else {
            panic!("{reply:?}")
        };
        assert_eq!(lease.remaining_ms, NOW + 600_000 - bench.now);
        assert_eq!(lease.lease_ms, LEASE.min(lease.remaining_ms));
    }
    bench.now = NOW + 600_000;
    assert_eq!(
        bench.code(Event::Heartbeat(caller("a", attempt), None)),
        Code::AttemptOver
    );
}

#[test]
fn a_long_attempt_has_a_longer_lease() {
    for (limit, expected, interval) in [
        (30_000, 30_000, 20_000),
        (SHORT_ATTEMPT, 60_000, 20_000),
        (SHORT_ATTEMPT + 1, 180_000, 60_000),
        (24 * 3_600_000, 180_000, 60_000),
    ] {
        let mut bench = Bench::new(vec![spec("a", &[])]);
        bench.limit = limit;
        let attempt = bench.grant();
        // A repeated start gets the same interval.
        for passed in [0, 1_000] {
            bench.now = NOW + passed;
            let Reply::Started(started) = bench.reply(Event::Start(caller("a", attempt))) else {
                panic!("the attempt was not started")
            };
            assert_eq!(started.heartbeat_ms, interval);
            assert_eq!(started.lease.lease_ms, expected - passed);
        }
        bench.now = NOW + 20_000;
        let Reply::Extended(lease) = bench.reply(Event::Heartbeat(caller("a", attempt), None))
        else {
            panic!("the lease was not extended")
        };
        assert_eq!(lease.lease_ms, expected.min(limit - 20_000));
        bench.now += lease.lease_ms - 1;
        bench.run(Event::Timer);
        assert_eq!(bench.attempt("a", attempt), AttemptState::Running);
        bench.now += 1;
        bench.run(Event::Timer);
        assert_eq!(bench.attempt("a", attempt), AttemptState::Lost);
    }
}

#[test]
fn a_lease_ends_before_the_pool_reuses_the_slot() {
    for limit in [1_000, SHORT_ATTEMPT, SHORT_ATTEMPT + 1, 24 * 3_600_000] {
        let mut bench = Bench::new(vec![spec("a", &[])]);
        bench.limit = limit;
        // The last moments at which the slot is accepted and the attempt is started.
        let offer = bench.offer(1);
        let expires_at = NOW + START_WINDOW + limit + SLOT_MARGIN;
        bench.now += ACCEPT_MARGIN;
        bench.run(offer);
        bench.now += START_WINDOW - 1;
        let mut reply = bench.reply(Event::Start(caller("a", 1)));
        let mut end = 0;
        while let Reply::Started(Started { lease: next, .. }) | Reply::Extended(next) = reply {
            end = bench.now + next.lease_ms;
            assert!(end + SLOT_MARGIN - ACCEPT_MARGIN <= expires_at + 1);
            bench.now = end - next.lease_ms.min(1);
            if next.lease_ms <= 1 {
                break;
            }
            reply = bench.reply(Event::Heartbeat(caller("a", 1), None));
        }
        assert_eq!(end, NOW + ACCEPT_MARGIN + START_WINDOW - 1 + limit);
    }
}

#[test]
fn two_heartbeats_can_get_lost() {
    for limit in [SHORT_ATTEMPT, SHORT_ATTEMPT + 1] {
        assert!(3 * heartbeat(limit) <= lease(limit));
        // A consumer of a queue runs for 15 minutes and has 32 calls.
        let longest = limit.max(15 * 60_000 * i64::from(limit > SHORT_ATTEMPT));
        assert_eq!(longest / heartbeat(limit), 15);
    }
}

#[test]
fn a_lost_attempt_costs_a_try_and_its_late_result_is_accepted() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let first = bench.begin("a");
    bench.now += LEASE;
    bench.run(Event::Timer);
    assert_eq!(bench.attempt("a", first), AttemptState::Lost);
    assert_eq!(bench.state("a"), TaskState::RetryWait);
    assert_eq!(bench.data.task("a").unwrap().tries, 1);
    assert_eq!(bench.outcome(1), Some(Outcome::Lost));
    bench.now += 60_000;
    bench.run(Event::Timer);
    let second = bench.begin("a");
    assert_eq!(bench.complete("a", first, success("1")), Ok(()));
    assert_eq!(bench.state("a"), TaskState::Succeeded);
    assert_eq!(bench.attempt("a", second), AttemptState::Superseded);
    // The second executor may still be working, so its slot stays in use until it reports.
    assert_eq!(bench.outcome(2), None);
    assert_eq!(
        bench.complete("a", second, success("2")),
        Err(Reason::TaskFinished)
    );
    assert_eq!(bench.outcome(2), Some(Outcome::Succeeded));
    assert_eq!(
        bench.data.bodies[&1].result.as_deref(),
        Some(b"1".as_slice())
    );
}

#[test]
fn a_late_failure_is_ignored() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    bench.now += LEASE;
    bench.run(Event::Timer);
    let late = bench.complete("a", attempt, failure(Outcome::Permanent));
    assert_eq!(late, Err(Reason::AttemptOver));
    assert_eq!(bench.state("a"), TaskState::RetryWait);
}

#[test]
fn repeated_reports_get_the_same_answer() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[])]);
    let attempt = bench.begin("a");
    for _ in 0..2 {
        assert_eq!(bench.complete("a", attempt, success("1")), Ok(()));
    }
    let attempt = bench.begin("b");
    for _ in 0..2 {
        assert_eq!(
            bench.complete("b", attempt, failure(Outcome::Transient)),
            Ok(())
        );
        assert_eq!(bench.data.task("b").unwrap().tries, 1);
    }
}

#[test]
fn error_classes_decide_about_tries_and_the_next_state() {
    for (class, tries, state) in [
        (Outcome::Transient, 1, TaskState::RetryWait),
        (Outcome::Throttled, 0, TaskState::RetryWait),
        (Outcome::Unavailable, 0, TaskState::RetryWait),
        (Outcome::Operator, 0, TaskState::Ready),
        (Outcome::Permanent, 1, TaskState::Failed),
        (Outcome::Interrupted, 0, TaskState::Ready),
        (Outcome::Timeout, 1, TaskState::RetryWait),
    ] {
        let mut bench = Bench::new(vec![spec("a", &[])]);
        let attempt = bench.begin("a");
        assert_eq!(bench.complete("a", attempt, failure(class)), Ok(()));
        let task = bench.data.task("a").unwrap();
        assert_eq!((task.tries, task.state), (tries, state), "{class}");
        assert_eq!(bench.outcome(1), Some(class));
    }
}

#[test]
fn a_task_fails_after_its_last_try() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    for state in [TaskState::RetryWait, TaskState::Failed] {
        let attempt = bench.begin("a");
        bench.accepted("a", attempt, failure(Outcome::Transient));
        assert_eq!(bench.state("a"), state);
        bench.now += 60_000;
        bench.run(Event::Timer);
    }
    let failed = bench
        .data
        .events
        .values()
        .find(|event| &*event.kind == "task.failed")
        .unwrap();
    let body = String::from_utf8_lossy(&failed.body);
    assert!(
        body.contains(r#""error":{"class":"transient","message":"no"}"#),
        "{body}"
    );
    assert!(body.contains(r#""attempts":2,"tries":2"#), "{body}");
}

#[test]
fn a_task_fails_after_its_last_attempt_of_any_class() {
    for class in [
        Outcome::Unavailable,
        Outcome::Throttled,
        Outcome::Operator,
        Outcome::Interrupted,
    ] {
        let mut task = spec("a", &[]);
        task.max_attempts = 3;
        let mut bench = Bench::new(vec![task]);
        for number in 1..=3 {
            assert_ne!(bench.state("a"), TaskState::Failed, "{class} {number}");
            if bench.state("a") == TaskState::RetryWait {
                bench.now += 600_000;
                bench.run(Event::Timer);
            }
            let attempt = bench.begin("a");
            bench.accepted("a", attempt, failure(class));
        }
        assert_eq!(bench.state("a"), TaskState::Failed);
        let task = bench.data.task("a").unwrap();
        assert_eq!((task.attempts, task.tries), (3, 0));
        let error = bench.data.bodies[&task.task_no].error.clone().unwrap();
        let text =
            format!(r#"{{"class":"{class}","message":"attempt 3 was the last one allowed: no"}}"#);
        assert_eq!(*error, *text);
    }
}

#[test]
fn an_attempt_survives_when_the_engine_was_away() {
    let mut only = spec("a", &[]);
    (only.max_tries, only.max_attempts) = (1, 2);
    let mut bench = Bench::new(vec![only]);
    let attempt = bench.begin("a");
    // The executor could not extend its lease, and may be about to report.
    bench.now += LEASE + LATE_TIMER + 1;
    bench.run(Event::Timer);
    assert_eq!(bench.attempt("a", attempt), AttemptState::Running);
    assert_eq!(bench.data.slots[&(name("p"), 1)].released_seq, None);
    let end = bench.data.task("a").unwrap().wake_at.unwrap();
    assert_eq!(end, bench.now + LEASE);
    let mut other = Bench {
        data: bench.data.clone(),
        ..bench
    };
    bench.accepted("a", attempt, success("1"));
    assert_eq!(bench.state("a"), TaskState::Succeeded);
    // If it does not, it has stopped.
    other.now = end;
    other.run(Event::Timer);
    assert_eq!(other.state("a"), TaskState::Failed);
    assert_eq!(other.outcome(1), Some(Outcome::Lost));
}

#[test]
fn an_attempt_whose_time_ended_while_the_engine_was_away_costs_no_try() {
    let mut only = spec("a", &[]);
    only.max_tries = 1;
    let mut bench = Bench::new(vec![only]);
    let attempt = bench.begin("a");
    bench.now += LIMIT;
    bench.run(Event::Timer);
    assert_eq!(bench.attempt("a", attempt), AttemptState::Lost);
    assert_eq!(bench.outcome(1), Some(Outcome::Interrupted));
    assert_eq!(bench.state("a"), TaskState::Ready);
    assert_eq!(bench.data.task("a").unwrap().tries, 0);
    // The result can still arrive.
    bench.accepted("a", attempt, success("1"));
    assert_eq!(bench.state("a"), TaskState::Succeeded);
}

#[test]
fn only_the_first_attempt_tells_how_long_a_task_was_ready() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let waits = |committed: Committed<Graph>| -> Vec<Option<Millis>> {
        let notes = committed.notes.into_iter();
        let waits = notes.filter_map(|note| match note {
            Note::Started { wait_ms, .. } => Some(wait_ms),
            _ => None,
        });
        waits.collect()
    };
    bench.now += 5_000;
    let first = bench.grant();
    let start = |attempt| Event::Start(caller("a", attempt));
    assert_eq!(waits(bench.run(start(first))), [Some(5_000)]);
    bench.accepted("a", first, failure(Outcome::Interrupted));
    let second = bench.grant();
    assert_eq!(waits(bench.run(start(second))), [None]);
}

#[test]
fn an_attempt_that_reaches_its_time_limit_is_told_apart_from_a_lost_one() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    while bench.now < NOW + 570_000 {
        bench.now += 30_000;
        bench.reply(Event::Heartbeat(caller("a", attempt), None));
    }
    bench.now = NOW + 600_000;
    bench.run(Event::Timer);
    assert_eq!(bench.attempt("a", attempt), AttemptState::Lost);
    let row = bench.data.attempts.values().next().unwrap();
    assert_eq!(row.error_class, Some(Outcome::Timeout));
    assert_eq!(bench.outcome(1), Some(Outcome::Timeout));
    assert_eq!(bench.data.task("a").unwrap().tries, 1);
}

#[test]
fn the_requested_delay_is_a_lower_bound() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    let report = |retry_after_ms| Report::Failed {
        class: Outcome::Throttled,
        message: "429".into(),
        retry_after_ms,
    };
    bench.accepted("a", attempt, report(90_000));
    assert_eq!(bench.data.task("a").unwrap().wake_at, Some(NOW + 90_000));
    bench.now += 90_000;
    bench.run(Event::Timer);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, report(i64::MAX));
    assert_eq!(
        bench.data.task("a").unwrap().wake_at,
        Some(bench.now + 3_600_000)
    );
}

#[test]
fn an_amendment_stops_a_running_attempt() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    let mut changed = spec("a", &[]);
    changed.payload = (*b"2").into();
    bench.amend(vec![changed], &[], &[]);
    assert_eq!(bench.state("a"), TaskState::Ready);
    assert_eq!(bench.outcome(1), None, "the executor may still be working");
    assert_eq!(
        bench.code(Event::Heartbeat(caller("a", attempt), None)),
        Code::AttemptOver
    );
    assert_eq!(
        bench.complete("a", attempt, success("1")),
        Err(Reason::Superseded)
    );
    assert_eq!(bench.outcome(1), Some(Outcome::Succeeded));
    assert_eq!(bench.state("a"), TaskState::Ready);
}

#[test]
fn the_slot_of_a_stopped_attempt_is_returned_when_its_lease_ends() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[])]);
    bench.begin("a");
    bench.amend(vec![], &["a"], &[]);
    bench.now += LEASE;
    bench.run(Event::Timer);
    assert_eq!(bench.outcome(1), Some(Outcome::Lost));
}

#[test]
fn a_repeated_or_late_grant_is_ignored() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[])]);
    let event = bench.offer(5);
    bench.run(event.clone());
    let before = bench.data.clone();
    bench.run(event);
    let late = bench.offer(4);
    bench.run(late);
    assert_eq!(bench.data, before);
}

#[test]
fn a_grant_that_comes_too_late_is_returned() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let event = bench.offer(1);
    bench.now += 60_001;
    bench.run(event);
    assert_eq!(bench.outcome(1), Some(Outcome::Unused));
    assert_eq!(bench.state("a"), TaskState::Ready);
}

#[test]
fn a_grant_for_an_earlier_graph_is_answered_with_gone() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let Event::Grant(mut grant) = bench.offer(1) else {
        unreachable!()
    };
    grant.graph.incarnation -= 1;
    let before = bench.data.clone();
    let commands = bench.run(Event::Grant(grant)).commands;
    assert!(
        matches!(&commands[..], [Command::SendGone(gone)] if gone.graph.incarnation == NOW - 1)
    );
    assert_eq!(bench.data, before);
}

#[test]
fn canceling_returns_unstarted_slots_and_waits_for_running_ones() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[]), spec("c", &[])]);
    let attempt = bench.begin("a");
    bench.grant();
    bench.reply(Event::Cancel);
    assert_eq!(bench.graph(), GraphState::Canceled);
    assert_eq!(
        (bench.outcome(1), bench.outcome(2)),
        (None, Some(Outcome::Unused))
    );
    assert_eq!(bench.last_event(), "graph.canceled {\"revision\":1}");
    assert_eq!(
        bench.complete("a", attempt, success("1")),
        Err(Reason::GraphCanceled)
    );
    let reply = bench.amend(vec![spec("d", &[])], &[], &[]);
    assert!(matches!(reply, Reply::Rejected(r) if r.code == Code::GraphCanceled));
}

#[test]
fn a_graph_is_deleted_after_its_pools_have_confirmed() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    assert_eq!(bench.code(Event::Delete), Code::GraphActive);
    bench.reply(Event::Cancel);
    let commands = bench.run(Event::Delete).commands;
    let Some(Command::SendReport(report)) = commands.into_iter().next() else {
        panic!("the pool has to know")
    };
    assert!(report.closed);
    let submit = Event::Submit(submission(vec![spec("a", &[])]));
    assert_eq!(bench.code(submit), Code::GraphDeleting);
    assert_eq!(bench.code(Event::Cancel), Code::NotFound);
    let Event::Grant(mut grant) = bench.offer(1) else {
        unreachable!()
    };
    (grant.acked_seq, grant.offers) = (report.seq, Vec::new());
    bench.run(Event::Grant(grant));
    assert_eq!(bench.data, GraphData::default());
}

#[test]
fn a_settled_graph_expires_after_its_events_were_acknowledged() {
    let mut bench = Bench::new(Vec::new());
    bench.now += 5_000;
    bench.run(Event::Timer);
    assert_eq!(bench.graph(), GraphState::Settled);
    bench.run(Event::FeedAcked {
        incarnation: NOW,
        seq: 1,
    });
    assert_eq!(Data::<Graph>::wake_at(&bench.data), Some(NOW + 1_000));
    bench.run(Event::Timer);
    assert_eq!(bench.data, GraphData::default());
}

#[test]
fn events_are_pushed_one_batch_at_a_time() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[]), spec("c", &[])]);
    let pushed = |committed: Committed<Graph>| -> Vec<i64> {
        let mut batches = committed
            .commands
            .into_iter()
            .filter_map(|command| match command {
                Command::PushEvents { events, .. } => Some(events.iter().map(|e| e.seq).collect()),
                _ => None,
            });
        batches.next().unwrap_or_default()
    };
    let attempt = bench.begin("a");
    let first = bench.run(Event::Complete(caller("a", attempt), success("1")));
    assert_eq!(pushed(first), [1]);
    let attempt = bench.begin("b");
    let second = bench.run(Event::Complete(caller("b", attempt), success("1")));
    assert_eq!(
        pushed(second),
        [0i64; 0],
        "the first batch is still on its way"
    );
    bench.run(Event::FeedFailed { incarnation: NOW });
    bench.now += 2_000;
    let repeated = bench.run(Event::Timer);
    assert_eq!(pushed(repeated), [1, 2]);
    let next = bench.run(Event::FeedAcked {
        incarnation: NOW,
        seq: 1,
    });
    assert_eq!(pushed(next), [2]);
    bench.run(Event::FeedAcked {
        incarnation: NOW,
        seq: 2,
    });
    assert_eq!(bench.data.graph.as_ref().unwrap().feed_wake_at, None);
    assert!(bench.data.events.is_empty());
}

#[test]
fn acknowledgments_of_clients_are_checked() {
    let mut bench = Bench::new(Vec::new());
    let ack = |incarnation, seq| Event::Ack { incarnation, seq };
    assert_eq!(bench.code(ack(NOW + 1, 1)), Code::IncarnationChanged);
    assert_eq!(bench.code(ack(NOW, 2)), Code::InvalidRequest);
    assert_eq!(bench.reply(ack(NOW, 1)), Reply::Done);
    assert_eq!(
        bench.reply(ack(NOW, 0)),
        Reply::Done,
        "an earlier number changes nothing"
    );
}

#[test]
fn recovery_starts_a_new_incarnation() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.begin("a");
    bench.now += 10;
    bench.run(Event::Recover);
    assert_eq!(bench.data.graph.as_ref().unwrap().incarnation, NOW + 10);
    assert_eq!(bench.state("a"), TaskState::Ready);
    assert_eq!(bench.data.task("a").unwrap().tries, 0);
    assert!(bench.data.slots.is_empty());
    let link = &bench.data.links[&name("p")];
    assert_eq!((link.seq, link.acked_seq, link.last_slot), (1, 0, 0));
    assert_eq!(
        bench.code(Event::Heartbeat(caller("a", attempt), None)),
        Code::AttemptOver
    );
}

#[test]
fn many_ready_tasks_move_to_the_next_transactions() {
    let mut tasks = vec![spec("a", &[])];
    tasks.extend((0..2_500).map(|no| spec(&format!("t{no}"), &[("a", Condition::Settled)])));
    let mut bench = Bench::new(tasks);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("1"));
    let ready = |bench: &Bench| bench.data.counts()[1] as usize;
    let limit = FOLLOW_UP_ROWS + RESOLVE_BATCH;
    let mut before = ready(&bench);
    assert!(before <= limit, "{before} are ready at once");
    let mut rounds = 0;
    while ready(&bench) < 2_500 {
        bench.now += 1;
        bench.run(Event::Timer);
        rounds += 1;
        assert!(rounds < 5, "{} are ready", ready(&bench));
        assert!(ready(&bench) - before <= limit);
        before = ready(&bench);
    }
}

/// Every task of `wide` waits for `a`, and a task of its own waits for each of them. All have
/// succeeded, and `a` runs again. Returns its attempt.
fn wide_chains(wide: usize) -> (Bench, u32) {
    let mut tasks = vec![spec("a", &[])];
    for no in 0..wide {
        tasks.push(spec(&format!("b{no}"), &[("a", Condition::Succeeded)]));
        let parent = format!("b{no}");
        tasks.push(spec(&format!("c{no}"), &[(&parent, Condition::Succeeded)]));
    }
    let keys: Vec<Name> = tasks.iter().map(|task| task.key.clone()).collect();
    let mut bench = Bench::new(tasks);
    for key in keys {
        let attempt = bench.begin(&key);
        bench.accepted(&key, attempt, success("1"));
    }
    bench.amend(Vec::new(), &[], &["a"]);
    let attempt = bench.begin("a");
    (bench, attempt)
}

#[test]
fn a_task_that_a_timer_names_again_is_stored_before_its_dependents_are_resolved() {
    // A completed task and a timer name the same 300 dependents. That is more than one batch.
    let (mut bench, attempt) = wide_chains(300);
    let done = Event::Complete(caller("a", attempt), success("1"));
    bench.run_together(vec![done, Event::Timer]);
    while bench.graph() == GraphState::Active {
        bench.run(Event::Timer);
    }
    let count = |state| bench.data.counts()[state as usize];
    assert_eq!(count(TaskState::Skipped), 0);
    assert_eq!(count(TaskState::Succeeded), 601);
}

fn save(number: u32, value: &str) -> Save {
    let value = value.as_bytes().into();
    Save { number, value }
}

impl Bench {
    /// Starts the next attempt and returns it with the checkpoint that it gets.
    fn resume(&mut self) -> (u32, Option<Save>) {
        self.now += 60_000;
        self.run(Event::Timer);
        let attempt = self.grant();
        let reply = self.reply(Event::Start(caller("a", attempt)));
        let Reply::Started(started) = reply else {
            panic!("{reply:?}")
        };
        (attempt, started.checkpoint)
    }
}

#[test]
fn the_next_attempt_gets_the_newest_checkpoint() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let (first, checkpoint) = bench.resume();
    assert_eq!(checkpoint, None);
    for (number, value) in [(1, "1"), (3, "3"), (2, "2"), (3, "4")] {
        let event = Event::Heartbeat(caller("a", first), Some(save(number, value)));
        assert!(matches!(bench.reply(event), Reply::Extended(_)));
    }
    bench.accepted("a", first, failure(Outcome::Transient));
    let (second, checkpoint) = bench.resume();
    assert_eq!(checkpoint, Some(save(3, "3")));
    // The first attempt is over.
    let late = Event::Heartbeat(caller("a", first), Some(save(9, "9")));
    assert_eq!(bench.code(late), Code::AttemptOver);
    // Its executor asks again and still gets the last one.
    bench.reply(Event::Heartbeat(caller("a", second), Some(save(4, "4"))));
    let Reply::Started(again) = bench.reply(Event::Start(caller("a", second))) else {
        panic!("the same executor may ask again")
    };
    assert_eq!(again.checkpoint, Some(save(4, "4")));
}

#[test]
fn a_checkpoint_ends_with_its_generation() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let (attempt, _) = bench.resume();
    bench.reply(Event::Heartbeat(caller("a", attempt), Some(save(1, "1"))));
    let amendment = Amendment {
        base_revision: 1,
        put: Vec::new(),
        remove: Vec::new(),
        rerun: vec![name("a")],
    };
    bench.reply(Event::Amend(amendment));
    let (attempt, checkpoint) = bench.resume();
    assert_eq!(checkpoint, None);
    // The numbers start again.
    bench.reply(Event::Heartbeat(caller("a", attempt), Some(save(1, "2"))));
    let no = bench.data.task("a").unwrap().task_no;
    let stored = bench.data.bodies[&no].checkpoint.as_ref().unwrap();
    assert_eq!((stored.generation, stored.number), (2, 1));
    bench.accepted("a", attempt, success("1"));
    assert_eq!(bench.data.bodies[&no].checkpoint, None);
}

#[test]
fn a_batch_gives_the_same_result_as_single_events() {
    let tasks = || {
        let mut tasks: Vec<TaskSpec> = (0..6).map(|no| spec(&format!("t{no}"), &[])).collect();
        let parents: Vec<String> = (0..6).map(|no| format!("t{no}")).collect();
        let after: Vec<(&str, Condition)> = parents
            .iter()
            .map(|key| (key.as_str(), Condition::Succeeded))
            .collect();
        tasks.push(spec("last", &after));
        tasks
    };
    let (mut one, mut many) = (Bench::new(tasks()), Bench::new(tasks()));
    let mut events = Vec::new();
    for no in 0..6 {
        let key = format!("t{no}");
        let attempt = one.begin(&key);
        assert_eq!(many.begin(&key), attempt);
        events.push(Event::Complete(caller(&key, attempt), success("1")));
    }
    for event in events.clone() {
        one.run(event);
    }
    let id = UnitId::graph(name("n"), name("g"));
    let committed = transact(&mut many.data, id, events, Context::new(NOW, 7, 1));
    assert_eq!(committed.replies, vec![Reply::Completed(Ok(())); 6]);
    let reports = committed
        .commands
        .iter()
        .filter(|c| matches!(c, Command::SendReport(_)));
    assert_eq!(reports.count(), 1, "one report covers all changes");
    assert_eq!(one.data.tasks, many.data.tasks);
    assert_eq!(one.data.events, many.data.events);
    assert_eq!(many.state("last"), TaskState::Ready);
}

#[test]
fn a_timer_leaves_tasks_that_were_loaded_without_their_attempts() {
    let children = ["b", "c", "d", "e"];
    let mut tasks = vec![spec("a", &[])];
    tasks.extend(children.map(|key| spec(key, &[("a", Condition::Succeeded)])));
    let mut bench = Bench::new(tasks);
    let first = bench.begin("a");
    bench.accepted("a", first, success("1"));
    for _ in children {
        bench.grant();
    }
    // The executor did not get the answer and repeats its report, which loads all dependents.
    bench.now += 30_000;
    let mut context = Context::new(bench.now, 7, 1);
    context.timer_rows = 2;
    let repeated = Event::Complete(caller("a", first), success("1"));
    let mut dispatched = 0;
    for events in [vec![repeated, Event::Timer], vec![Event::Timer]] {
        let is_due = |wake_at: Option<Millis>| wake_at.is_some_and(|at| at <= context.now);
        assert!(is_due(Data::<Graph>::wake_at(&bench.data)));
        let commands = bench.run_in(context, events).commands;
        let is_dispatch = |command: &&Command| matches!(command, Command::Dispatch(_));
        dispatched += commands.iter().filter(is_dispatch).count();
    }
    assert_eq!(dispatched, 4);
    assert!(Data::<Graph>::wake_at(&bench.data).is_some_and(|at| at > bench.now));
}

#[test]
fn a_graph_settles_before_it_is_canceled_or_deleted() {
    // The end of the first task skips the second one in a follow-up.
    let tasks = || vec![spec("a", &[]), spec("b", &[("a", Condition::Succeeded)])];
    for event in [Event::Cancel, Event::Delete] {
        let mut separate = Bench::new(tasks());
        let attempt = separate.begin("a");
        let mut together = Bench::new(tasks());
        together.begin("a");
        let done = Event::Complete(caller("a", attempt), failure(Outcome::Permanent));
        separate.run(done.clone());
        assert_eq!(separate.graph(), GraphState::Settled);
        let expected = separate.reply(event.clone());
        let replies = together.run_together(vec![done, event]).replies;
        assert_eq!(format!("{:?}", replies[1]), format!("{expected:?}"));
        assert_eq!(together.graph(), separate.graph());
        assert_eq!(together.state("b"), TaskState::Skipped);
        assert_eq!(together.last_event(), separate.last_event());
    }
}

/// Tasks `t0`, `t1`, … have succeeded with results of 64 KiB, and `a`, which all of them read, runs
/// again. Returns its attempt.
fn large_results(count: usize) -> (Bench, u32) {
    let mut tasks = vec![spec("a", &[])];
    tasks.extend((0..count).map(|no| spec(&format!("t{no}"), &[("a", Condition::Settled)])));
    let mut bench = Bench::new(tasks);
    let attempt = bench.begin("a");
    bench.accepted("a", attempt, success("1"));
    for no in 0..count {
        let key = format!("t{no}");
        let attempt = bench.begin(&key);
        bench.accepted(&key, attempt, success(&"1".repeat(MAX_PAYLOAD)));
    }
    let mut first = spec("a", &[]);
    first.payload = (*b"2").into();
    bench.amend(vec![first], &[], &[]);
    let attempt = bench.begin("a");
    (bench, attempt)
}

/// Handles an event, and returns the bytes of results that were read and of events that were
/// written.
fn measure(bench: &mut Bench, event: Event) -> (usize, usize) {
    let id = UnitId::graph(name("n"), name("g"));
    let mut unit = Graph::new(id, vec![event], Context::new(bench.now, 7, 1));
    let mut rows = Rows::default();
    let (mut read, mut written) = (0, 0);
    loop {
        let (changes, loads) = match unit.step(rows) {
            Step::Load { changes, loads } => (changes, Some(loads)),
            Step::Commit { changes, .. } => (changes, None),
        };
        for change in &changes {
            if let Change::InsertEvent(event) = change {
                written += event.body.len();
            }
        }
        Data::<Graph>::write(&mut bench.data, changes);
        let Some(loads) = loads else {
            return (read, written);
        };
        rows = bench.data.load(&loads);
        read += rows.results.iter().map(|(_, r)| r.len()).sum::<usize>();
    }
}

#[test]
fn many_reused_results_move_to_the_next_transactions() {
    let count = 2 * FOLLOW_UP_BYTES / MAX_PAYLOAD + 10;
    let (mut bench, attempt) = large_results(count);
    let last = bench.data.events.last_key_value().map(|(seq, _)| *seq);
    let mut event = Event::Complete(caller("a", attempt), success("1"));
    let mut transactions = 0;
    while bench.graph() == GraphState::Active {
        let (read, written) = measure(&mut bench, event);
        assert!(read <= FOLLOW_UP_BYTES + MAX_PAYLOAD, "{read} bytes read");
        assert!(
            written <= FOLLOW_UP_BYTES + 100 * 1024,
            "{written} bytes written"
        );
        let waiting = bench.data.tasks.values();
        let mut waiting = waiting.filter(|task| task.state == TaskState::Blocked);
        assert!(waiting.all(|task| task.wake_at == Some(NOW)));
        transactions += 1;
        assert!(transactions <= 3, "{:?}", bench.data.counts());
        event = Event::Timer;
    }
    assert_eq!(transactions, 3);
    // Every task has finished once with its old result, and none ran again.
    let events = bench.data.events.range(last.unwrap() + 1..);
    let reused = events
        .filter(|(_, event)| {
            event
                .body
                .windows(13)
                .any(|part| part == b"\"reused\":true")
        })
        .count();
    assert_eq!(reused, count);
}

#[test]
fn results_are_read_only_if_the_inputs_are_the_same() {
    let (mut bench, attempt) = large_results(3);
    let changed = Event::Complete(caller("a", attempt), success("2"));
    let (read, _) = measure(&mut bench, changed);
    assert_eq!(read, 0);
    assert_eq!(bench.state("t2"), TaskState::Ready);
}

#[test]
fn a_graph_reuses_results_before_it_is_canceled_or_deleted() {
    for event in [Event::Cancel, Event::Delete] {
        let (mut separate, attempt) = large_results(3);
        let (mut together, _) = large_results(3);
        let done = Event::Complete(caller("a", attempt), success("1"));
        separate.run(done.clone());
        assert_eq!(separate.graph(), GraphState::Settled);
        let expected = separate.reply(event.clone());
        let replies = together.run_together(vec![done, event]).replies;
        assert_eq!(format!("{:?}", replies[1]), format!("{expected:?}"));
        assert_eq!(together.graph(), separate.graph());
        assert_eq!(together.state("t2"), TaskState::Succeeded);
        assert_eq!(together.data.events, separate.data.events);
    }
}

/// The changes of a transaction that write a task, and whether they move its timer.
fn task_writes(bench: &mut Bench, event: Event) -> Vec<(u32, bool)> {
    let id = UnitId::graph(name("n"), name("g"));
    let mut unit = Graph::new(id, vec![event], Context::new(bench.now, 7, 1));
    let mut rows = Rows::default();
    let mut writes = Vec::new();
    loop {
        let step = unit.step(rows);
        let (changes, loads) = match step {
            Step::Load { changes, loads } => (changes, Some(loads)),
            Step::Commit { changes, .. } => (changes, None),
        };
        writes.extend(changes.iter().filter_map(|change| match change {
            Change::UpdateTask { row, timer } => Some((row.task_no, *timer)),
            _ => None,
        }));
        bench.data.write(changes);
        match loads {
            Some(loads) => rows = bench.data.load(&loads),
            None => return writes,
        }
    }
}

#[test]
fn heartbeats_do_not_move_the_timer() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    let attempt = bench.grant();
    let wake_at = |bench: &Bench| bench.data.task("a").unwrap().wake_at.unwrap() - NOW;
    assert_eq!(wake_at(&bench), 30_000);
    let start = Event::Start(caller("a", attempt));
    assert_eq!(task_writes(&mut bench, start), [(1, false)]);
    assert_eq!(wake_at(&bench), 30_000);
    // The timer comes too early once and then looks at the end of the lease.
    bench.now = NOW + 30_000;
    assert_eq!(task_writes(&mut bench, Event::Timer), [(1, true)]);
    assert_eq!(wake_at(&bench), LEASE);
    for beat in [60_000, 120_000, 170_000] {
        bench.now = NOW + beat;
        let heartbeat = Event::Heartbeat(caller("a", attempt), None);
        assert_eq!(task_writes(&mut bench, heartbeat), []);
    }
    bench.now = NOW + LEASE;
    assert_eq!(task_writes(&mut bench, Event::Timer), [(1, true)]);
    assert_eq!(wake_at(&bench), 170_000 + LEASE);
    bench.now = NOW + 170_000 + LEASE;
    bench.run(Event::Timer);
    assert_eq!(bench.attempt("a", attempt), AttemptState::Lost);
}

#[test]
fn an_attempt_that_is_shorter_than_the_start_window_moves_the_timer() {
    let mut bench = Bench::new(vec![spec("a", &[])]);
    bench.limit = 5_000;
    bench.begin("a");
    assert_eq!(bench.data.task("a").unwrap().wake_at, Some(NOW + 5_000));
}

#[test]
fn a_dependent_that_becomes_ready_is_written_once() {
    let succeeded = Condition::Succeeded;
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[("a", succeeded)])]);
    let attempt = bench.begin("a");
    let report = Event::Complete(caller("a", attempt), success("1"));
    assert_eq!(task_writes(&mut bench, report), [(1, true), (2, false)]);
    assert_eq!(bench.state("b"), TaskState::Ready);
}

#[test]
fn a_dependent_that_reuses_its_result_is_written_once() {
    let (mut bench, attempt) = large_results(2);
    let report = Event::Complete(caller("a", attempt), success("1"));
    let writes: Vec<u32> = task_writes(&mut bench, report)
        .iter()
        .map(|(no, _)| *no)
        .collect();
    assert_eq!(writes, [1, 2, 3]);
    assert_eq!(bench.state("t1"), TaskState::Succeeded);
}

/// Handles an event. Returns the loads of each step and all changes.
fn trace(bench: &mut Bench, event: Event) -> (Vec<Vec<Load>>, Vec<Change>) {
    let id = UnitId::graph(name("n"), name("g"));
    let mut unit = Graph::new(id, vec![event], Context::new(bench.now, 7, 1));
    let mut rows = Rows::default();
    let (mut steps, mut all) = (Vec::new(), Vec::new());
    loop {
        let (changes, loads, is_last) = match unit.step(rows) {
            Step::Load { changes, loads } => (changes, loads, false),
            Step::Commit { changes, loads, .. } => (changes, loads, true),
        };
        all.extend(changes.iter().cloned());
        bench.data.write(changes);
        rows = bench.data.load(&loads);
        steps.push(loads);
        if is_last {
            unit.last_commands(rows);
            return (steps, all);
        }
    }
}

#[test]
fn the_graph_and_its_links_are_written_once() {
    let next = |no: u32| (format!("t{no}"), Condition::Succeeded);
    let mut tasks = vec![spec("t0", &[])];
    tasks.extend((1..100).map(|no| {
        let (key, on) = next(no - 1);
        spec(&format!("t{no}"), &[(&key, on)])
    }));
    for report in [success("1"), failure(Outcome::Permanent)] {
        let mut bench = Bench::new(tasks.clone());
        let attempt = bench.begin("t0");
        let (_, changes) = trace(&mut bench, Event::Complete(caller("t0", attempt), report));
        let links = changes.iter().filter(|c| matches!(c, Change::PutLink(_)));
        let graphs = changes
            .iter()
            .filter(|c| matches!(c, Change::UpdateGraph(_)));
        assert_eq!((links.count(), graphs.count()), (1, 1));
    }
}

#[test]
fn a_report_is_built_from_rows_that_are_read_with_the_commit() {
    let mut bench = Bench::new(vec![spec("a", &[]), spec("b", &[]), spec("c", &[])]);
    let attempt = bench.begin("a");
    let event = Event::Complete(caller("a", attempt), success("1"));
    let (steps, _) = trace(&mut bench, event);
    let [first, last] = &steps[..] else {
        panic!("{steps:?}")
    };
    assert!(matches!(first[..], [Load::Graph, Load::Attempt { .. }]));
    // The sink is still busy with the events before.
    assert!(matches!(last[..], [Load::Reports { .. }]), "{last:?}");
}

#[test]
fn only_a_success_reads_the_dependents_at_once() {
    let mut bench = Bench::new(vec![
        spec("a", &[]),
        spec("b", &[("a", Condition::Succeeded)]),
    ]);
    let attempt = bench.begin("a");
    for (report, expected) in [
        (WAIT, false),
        (failure(Outcome::Transient), false),
        (success("1"), true),
    ] {
        let mut copy = Bench {
            data: bench.data.clone(),
            ..bench
        };
        let event = Event::Complete(caller("a", attempt), report);
        let (steps, _) = trace(&mut copy, event);
        let is_read = |load: &Load| {
            let at_once = matches!(load, Load::Attempt { dependents, .. } if *dependents);
            at_once || matches!(load, Load::Dependents(_))
        };
        assert_eq!(steps.iter().flatten().any(is_read), expected);
    }
}

#[test]
fn a_final_failure_and_a_success_in_one_transaction_reach_their_dependents() {
    let mut bench = Bench::new(vec![
        spec("a", &[]),
        spec("b", &[]),
        spec("after-a", &[("a", Condition::Settled)]),
        spec("after-b", &[("b", Condition::Succeeded)]),
    ]);
    let (a, b) = (bench.begin("a"), bench.begin("b"));
    let committed = bench.run_together(vec![
        Event::Complete(caller("a", a), failure(Outcome::Permanent)),
        Event::Complete(caller("b", b), success("1")),
    ]);
    assert_eq!(
        committed.replies,
        [Reply::Completed(Ok(())), Reply::Completed(Ok(()))]
    );
    assert_eq!(bench.state("after-a"), TaskState::Ready);
    assert_eq!(bench.state("after-b"), TaskState::Ready);
}
