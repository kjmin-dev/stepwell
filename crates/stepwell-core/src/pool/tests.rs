//! Tests of single transitions, named after the rules in `docs/core.md`.

use super::*;
use crate::memory::{Committed, transact};

const NOW: Millis = 1_000_000_000_000;

fn name(text: &str) -> Name {
    Name::new(text).unwrap()
}

/// A pool with a clock, and what each graph would report.
struct Bench {
    rows: Rows,
    now: Millis,
    graphs: BTreeMap<String, Report>,
}

impl Bench {
    fn new(capacity: u32, reserved: &[(u8, u32)]) -> Self {
        let mut bench = Self {
            rows: Rows::default(),
            now: NOW,
            graphs: BTreeMap::new(),
        };
        bench.configure(capacity, reserved);
        bench
    }

    fn configure(&mut self, capacity: u32, reserved: &[(u8, u32)]) {
        let reply = self.run(Event::Configure(Settings {
            route: name("r"),
            capacity,
            max_attempt_ms: 60_000,
            reserved: reserved.to_vec(),
        }));
        assert!(
            matches!(reply.replies[0], Reply::Status(_)),
            "{:?}",
            reply.replies
        );
    }

    fn run(&mut self, event: Event) -> Committed<Pool> {
        let id = UnitId::pool(name("n"), name("p"));
        transact(
            &mut self.rows,
            id,
            vec![event],
            Context::new(self.now, 7, 1),
        )
    }

    fn pool(&self) -> &PoolRow {
        self.rows.pool.as_ref().unwrap()
    }

    /// The graph changes its report and sends it. Offered slots count as accepted.
    fn report(&mut self, graph: &str, change: impl FnOnce(&mut Report)) -> Vec<Grant> {
        let report = self.graphs.entry(graph.into()).or_insert_with(|| Report {
            graph: GraphRef {
                namespace: name("n"),
                id: name(graph),
                incarnation: NOW,
            },
            pool: name("p"),
            owner: name(graph.split('.').next().unwrap()),
            seq: 0,
            waiting: Vec::new(),
            held: Vec::new(),
            released: Vec::new(),
            closed: false,
        });
        report.seq += 1;
        change(report);
        let report = report.clone();
        let committed = self.run(Event::Report(report));
        committed
            .commands
            .into_iter()
            .map(|Command::SendGrant(grant)| grant)
            .collect()
    }

    fn wait(&mut self, graph: &str, class: u8, count: u32) {
        self.report(graph, |report| report.waiting = vec![(class, count)]);
    }

    fn slots(&self, graph: &str) -> Vec<i64> {
        let own = self
            .rows
            .slots
            .iter()
            .filter(|(_, slot)| *slot.graph_id == *graph);
        own.map(|(no, _)| *no).collect()
    }

    /// The graph uses a slot and returns it.
    fn finish(&mut self, graph: &str, slot: i64, outcome: Outcome) {
        self.report(graph, |report| report.released = vec![(slot, outcome)]);
    }

    /// One graph that always waits gets slots one after the other, each with this outcome.
    fn series(&mut self, count: u32, outcome: Outcome) {
        for _ in 0..count {
            let slot = *self.slots("g").last().expect("a slot was granted");
            self.finish("g", slot, outcome);
        }
    }
}

#[test]
fn settings_are_checked() {
    let valid = Settings {
        route: name("r"),
        capacity: 4,
        max_attempt_ms: 1_000,
        reserved: vec![(0, 3)],
    };
    assert_eq!(valid.check(), Ok(()));
    for change in [
        (|s| s.capacity = 1_001) as fn(&mut Settings),
        |s| s.capacity = 3,
        |s| s.capacity = 0,
        |s| s.max_attempt_ms = 999,
        |s| s.max_attempt_ms = 86_400_001,
        |s| s.reserved = vec![(10, 1)],
        |s| s.reserved = vec![(0, 0)],
        |s| s.reserved = vec![(0, 1), (0, 1)],
        |s| s.reserved = vec![(0, 2), (1, 2)],
    ] {
        let mut settings = valid.clone();
        change(&mut settings);
        assert!(settings.check().is_err(), "{settings:?}");
    }
}

#[test]
fn a_pool_never_grants_more_than_its_capacity() {
    let mut bench = Bench::new(3, &[]);
    bench.wait("g", 0, 10);
    assert_eq!(bench.slots("g"), [1, 2, 3]);
    bench.wait("h", 0, 10);
    assert_eq!(bench.slots("h"), []);
    bench.configure(1, &[]);
    bench.finish("g", 1, Outcome::Succeeded);
    assert_eq!(
        bench.rows.slots.len(),
        2,
        "a lower capacity waits for returned slots"
    );
}

#[test]
fn an_unknown_pool_reports_that_it_does_not_exist() {
    let mut rows = Rows::default();
    let id = UnitId::pool(name("n"), name("p"));
    let events = vec![Event::Stop, Event::Timer];
    let committed = transact(&mut rows, id, events, Context::new(NOW, 0, 1));
    assert_eq!(committed.replies, [Reply::NotFound, Reply::NotFound]);
    assert_eq!(rows, Rows::default());
}

#[test]
fn owners_take_turns_and_new_ones_start_at_the_end() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("a", 0, 9);
    bench.wait("b", 0, 9);
    bench.wait("c", 0, 9);
    let mut order = String::new();
    while order.len() < 8 {
        let (slot, row) = bench.rows.slots.first_key_value().unwrap();
        let (slot, graph) = (*slot, row.graph_id.to_string());
        order += &graph;
        if order == "aabc" {
            bench.wait("d", 0, 9);
        }
        bench.finish(&graph, slot, Outcome::Succeeded);
    }
    // The first slot was granted to `a` before anyone else was waiting.
    assert_eq!(order, "aabcabcd");
}

#[test]
fn an_owner_with_many_graphs_gets_one_share() {
    let mut bench = Bench::new(8, &[]);
    bench.configure(0, &[]);
    for graph in ["a.1", "a.2", "a.3", "b.1"] {
        bench.now += 1;
        bench.wait(graph, 0, 100);
    }
    bench.configure(8, &[]);
    assert_eq!(bench.slots("b.1").len(), 4);
    assert_eq!(
        bench.slots("a.1").len(),
        4,
        "the graph that has waited longest comes first"
    );
}

#[test]
fn urgent_classes_come_first_and_reserved_slots_stay_free() {
    let mut bench = Bench::new(4, &[(0, 1), (1, 1)]);
    bench.wait("bulk", 5, 100);
    assert_eq!(bench.slots("bulk").len(), 2);
    bench.wait("mid", 1, 100);
    assert_eq!(
        bench.slots("mid").len(),
        1,
        "the slot of class 0 stays free"
    );
    bench.wait("top", 0, 100);
    assert_eq!(bench.slots("top").len(), 1);
    let slot = bench.slots("bulk")[0];
    bench.finish("bulk", slot, Outcome::Succeeded);
    assert_eq!(bench.slots("top").len(), 2, "class 0 may use every slot");
}

#[test]
fn an_old_report_changes_nothing_but_is_answered() {
    let mut bench = Bench::new(2, &[]);
    bench.wait("g", 0, 1);
    let mut old = bench.graphs["g"].clone();
    bench.report("g", |report| {
        (report.held, report.waiting) = (vec![1], Vec::new());
    });
    let before = bench.rows.clone();
    old.seq = 1;
    let committed = bench.run(Event::Report(old));
    let [Command::SendGrant(grant)] = &committed.commands[..] else {
        panic!("no answer")
    };
    assert_eq!((grant.acked_seq, grant.offers.len()), (2, 0));
    assert_eq!(bench.rows, before);
}

#[test]
fn a_new_incarnation_replaces_everything_of_the_old_one() {
    let mut bench = Bench::new(2, &[]);
    bench.wait("g", 0, 5);
    let old = bench.graphs["g"].clone();
    let fresh = |report: &mut Report| {
        report.graph.incarnation += 1;
        (report.seq, report.waiting) = (1, vec![(3, 1)]);
    };
    bench.report("g", fresh);
    assert_eq!(bench.slots("g"), [3]);
    assert_eq!(bench.rows.demand.len(), 1);
    let before = bench.rows.clone();
    let late = Report { seq: 99, ..old };
    assert_eq!(bench.run(Event::Report(late)).commands, []);
    assert_eq!(bench.rows, before);
}

#[test]
fn gone_deletes_only_graphs_up_to_its_incarnation() {
    let mut bench = Bench::new(2, &[]);
    bench.wait("g", 0, 5);
    let gone = |incarnation| {
        let graph = GraphRef {
            namespace: name("n"),
            id: name("g"),
            incarnation,
        };
        Event::Gone(Gone {
            graph,
            pool: name("p"),
        })
    };
    bench.run(gone(NOW - 1));
    assert_eq!(bench.slots("g").len(), 2);
    bench.run(gone(NOW));
    assert!(bench.rows.slots.is_empty() && bench.rows.demand.is_empty());
    assert!(bench.rows.graphs.is_empty() && bench.rows.turns.is_empty());
}

#[test]
fn a_closed_graph_leaves_no_rows() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("g", 0, 1);
    let grants = bench.report("g", |report| {
        (report.waiting, report.closed) = (Vec::new(), true);
        report.released = vec![(1, Outcome::Unused)];
    });
    assert_eq!(grants[0].acked_seq, 2);
    assert!(bench.rows.graphs.is_empty() && bench.rows.slots.is_empty());
}

#[test]
fn offers_are_repeated_until_they_are_confirmed() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("g", 0, 1);
    bench.now += OFFER_REPEAT;
    let committed = bench.run(Event::Timer);
    let [Command::SendGrant(grant)] = &committed.commands[..] else {
        panic!("no repetition")
    };
    assert_eq!(grant.offers[0].slot, 1);
    bench.report("g", |report| {
        (report.held, report.waiting) = (vec![1], Vec::new());
    });
    assert_eq!(bench.rows.slots[&1].wake_at, None);
}

#[test]
fn a_slot_expires_if_its_graph_is_silent() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("g", 0, 1);
    bench.report("g", |report| report.held = vec![1]);
    bench.now += START_WINDOW + 60_000 + SLOT_MARGIN;
    let committed = bench.run(Event::Timer);
    assert!(matches!(&committed.notes[..], [Note::Expired { .. }]));
    assert_eq!(
        bench.slots("g"),
        [2],
        "the graph still waits, so it gets another slot"
    );
}

#[test]
fn throttling_reduces_the_limit_and_time_restores_it() {
    let mut bench = Bench::new(20, &[]);
    bench.wait("g", 0, 100);
    bench.finish("g", 1, Outcome::Throttled);
    bench.finish("g", 2, Outcome::Throttled);
    assert_eq!(
        bench.pool().working,
        14,
        "at most one reduction in five seconds"
    );
    bench.now += 5_000;
    bench.finish("g", 3, Outcome::Throttled);
    assert_eq!(bench.pool().working, 9);
    let mut limits = Vec::new();
    while bench.pool().recover_at.is_some() {
        bench.now += 30_000;
        bench.run(Event::Timer);
        limits.push(bench.pool().working);
    }
    assert_eq!(limits, (10..=20).collect::<Vec<_>>());
}

#[test]
fn a_changed_capacity_respects_the_recovery() {
    let mut bench = Bench::new(10, &[]);
    bench.wait("g", 0, 100);
    bench.finish("g", 1, Outcome::Throttled);
    bench.configure(20, &[]);
    assert_eq!(bench.pool().working, 7);
    bench.configure(0, &[]);
    bench.now += 5_000;
    bench.finish("g", 2, Outcome::Throttled);
    assert_eq!(bench.pool().working, 0, "never more than the capacity");
}

#[test]
fn the_circuit_breaker_opens_probes_and_closes() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("g", 0, 100);
    bench.series(9, Outcome::Unavailable);
    assert_eq!(bench.pool().state, PoolState::Open);
    bench.series(1, Outcome::Unavailable);
    assert_eq!(bench.pool().state, PoolState::Tripped);
    assert!(bench.rows.slots.is_empty());
    for pause in [30_000, 60_000, 120_000, 240_000, 300_000, 300_000] {
        assert_eq!(bench.pool().state_until, Some(bench.now + pause));
        bench.now += pause;
        bench.run(Event::Timer);
        assert_eq!(bench.pool().state, PoolState::Probing);
        assert_eq!(bench.rows.slots.len(), 1);
        bench.series(1, Outcome::Unavailable);
        assert_eq!(bench.pool().state, PoolState::Tripped);
    }
    bench.now += 300_000;
    bench.run(Event::Timer);
    bench.series(1, Outcome::Lost);
    assert_eq!(
        bench.pool().state,
        PoolState::Probing,
        "a lost attempt says nothing"
    );
    bench.series(1, Outcome::Succeeded);
    assert_eq!(
        (bench.pool().state, bench.pool().failures),
        (PoolState::Open, 0)
    );
}

#[test]
fn a_success_resets_the_failures() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("g", 0, 100);
    for _ in 0..3 {
        bench.series(9, Outcome::Unavailable);
        bench.series(1, Outcome::Succeeded);
    }
    assert_eq!(bench.pool().state, PoolState::Open);
}

#[test]
fn a_stopped_pool_ignores_outcomes_from_before_it_was_resumed() {
    let mut bench = Bench::new(3, &[]);
    bench.wait("g", 0, 100);
    bench.finish("g", 1, Outcome::Operator);
    assert_eq!(bench.pool().state, PoolState::Stopped);
    bench.finish("g", 2, Outcome::Succeeded);
    assert_eq!(bench.pool().state, PoolState::Stopped);
    assert_eq!(bench.slots("g"), [3], "a stopped pool grants nothing");
    bench.run(Event::Resume);
    assert_eq!(bench.slots("g"), [3, 4, 5]);
    bench.finish("g", 3, Outcome::Operator);
    assert_eq!(
        bench.pool().state,
        PoolState::Open,
        "slot 3 is older than the resumption"
    );
    bench.finish("g", 4, Outcome::Operator);
    assert_eq!(bench.pool().state, PoolState::Stopped);
}

#[test]
fn recovery_keeps_only_the_settings() {
    let mut bench = Bench::new(2, &[(0, 1)]);
    bench.wait("g", 0, 5);
    let (pool, classes) = (bench.pool().clone(), bench.rows.classes.clone());
    bench.run(Event::Recover);
    let expected = Rows {
        pool: Some(pool),
        classes,
        ..Rows::default()
    };
    assert_eq!(bench.rows, expected);
}
