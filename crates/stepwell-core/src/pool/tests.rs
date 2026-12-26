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
    /// The next configuration contains this limit.
    max_per_owner: Option<u32>,
    /// The next configuration contains this rate.
    rate: Option<Rate>,
}

impl Bench {
    fn new(capacity: u32, reserved: &[(u8, u32)]) -> Self {
        let mut bench = Self {
            rows: Rows::default(),
            now: NOW,
            graphs: BTreeMap::new(),
            max_per_owner: None,
            rate: None,
        };
        bench.configure(capacity, reserved);
        bench
    }

    /// A pool in which one owner may have at most `limit` slots.
    fn limited(capacity: u32, limit: u32, reserved: &[(u8, u32)]) -> Self {
        let mut bench = Self::new(capacity, reserved);
        bench.max_per_owner = Some(limit);
        bench.configure(capacity, reserved);
        bench
    }

    fn configure(&mut self, capacity: u32, reserved: &[(u8, u32)]) {
        let reply = self.run(Event::Configure(Settings {
            route: name("r"),
            capacity,
            max_attempt_ms: 60_000,
            reserved: reserved.to_vec(),
            max_per_owner: self.max_per_owner,
            rate: self.rate,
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
                incarnation: self.now,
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

    /// The graph confirms all of its slots.
    fn hold(&mut self, graph: &str) {
        let held = self.slots(graph);
        self.report(graph, |report| report.held = held);
    }

    /// Lets time pass until the timer is due, and runs it.
    fn wake(&mut self) {
        let at = self.rows.wake_at().expect("the pool has a timer");
        assert!(at > self.now, "the timer would run again at once");
        self.now = at;
        self.run(Event::Timer);
    }

    /// Ten attempts of `g` fail together, which trips the pool. Its other attempts go on.
    fn trip(&mut self) {
        let slots = self.slots("g");
        self.report("g", |report| {
            report.held = slots[10..].to_vec();
            report.released = slots[..10]
                .iter()
                .map(|slot| (*slot, Outcome::Unavailable))
                .collect();
        });
        assert_eq!(self.pool().state, PoolState::Tripped);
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
        max_per_owner: Some(1_000),
        rate: Some(Rate {
            slots: 1_000_000,
            per_ms: 1_000,
        }),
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
        |s| s.max_per_owner = Some(0),
        |s| s.max_per_owner = Some(1_001),
        |s| s.rate.as_mut().unwrap().slots = 0,
        |s| s.rate.as_mut().unwrap().slots = 1_000_001,
        |s| s.rate.as_mut().unwrap().per_ms = 999,
        |s| s.rate.as_mut().unwrap().per_ms = 86_400_001,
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
    assert_eq!(bench.slots("a.1").len(), 4, "the oldest graph comes first");
}

#[test]
fn the_oldest_graph_of_an_owner_comes_first_even_if_it_waits_again() {
    let mut bench = Bench::new(1, &[]);
    bench.wait("a.old", 0, 1);
    // Its last task will be tried again later, so nothing waits for now.
    bench.report("a.old", |report| {
        report.waiting = Vec::new();
        report.released = vec![(1, Outcome::Transient)];
    });
    bench.now += 1;
    bench.wait("a.new", 0, 100);
    assert_eq!(bench.slots("a.new"), [2]);
    bench.now += 1;
    bench.wait("a.old", 0, 1);
    bench.finish("a.new", 2, Outcome::Succeeded);
    assert_eq!(bench.slots("a.old"), [3]);
    assert_eq!(bench.slots("a.new"), []);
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
fn an_owner_gets_no_more_slots_than_its_limit() {
    let mut bench = Bench::limited(10, 4, &[]);
    bench.wait("a", 0, 100);
    assert_eq!(bench.slots("a"), [1, 2, 3, 4]);
    bench.hold("a");
    assert_eq!(bench.slots("a").len(), 4, "the other slots stay free");
    bench.wait("b", 0, 100);
    bench.wait("c", 0, 100);
    assert_eq!((bench.slots("b").len(), bench.slots("c").len()), (4, 2));
    bench.finish("a", 1, Outcome::Succeeded);
    assert_eq!(bench.slots("a"), [2, 3, 4, 11], "a returned slot is free");
}

/// A pool with many slots that grants at most `slots` of them in 20 seconds.
fn slow(slots: u32) -> Bench {
    let mut bench = Bench::new(100, &[]);
    bench.rate = Some(Rate {
        slots,
        per_ms: 20_000,
    });
    bench.configure(100, &[]);
    bench
}

#[test]
fn a_pool_grants_no_more_slots_in_a_period_than_its_rate() {
    let mut bench = slow(3);
    bench.wait("a", 0, 2);
    assert_eq!(bench.slots("a"), [1, 2]);
    assert_eq!(bench.pool().rate_until, None, "nobody waits");
    bench.now += 5_500;
    bench.wait("b", 0, 9);
    assert_eq!(bench.slots("b"), [3]);
    let used = |bench: &Bench| bench.rows.status().unwrap().rate(bench.now).unwrap().1;
    assert_eq!(used(&bench), 3);
    // The parts are a second long, and the first two slots belong to the part of `NOW`.
    let next = NOW + 21_000;
    assert_eq!(bench.pool().rate_until, Some(next));
    bench.finish("a", 1, Outcome::Succeeded);
    assert_eq!(bench.slots("b"), [3], "a returned slot does not help");
    bench.now = next - 1;
    bench.run(Event::Timer);
    assert_eq!(bench.slots("b"), [3]);
    bench.now = next;
    bench.run(Event::Timer);
    assert_eq!(
        (bench.slots("a"), bench.slots("b")),
        (vec![2, 4], vec![3, 5])
    );
    assert_eq!(bench.pool().rate_until, Some(NOW + 26_000));
    assert_eq!(bench.rows.rates.len(), 2, "the first part is forgotten");
}

#[test]
fn a_rate_can_be_changed_and_removed() {
    let mut bench = slow(2);
    bench.wait("a", 0, 9);
    assert_eq!(bench.slots("a").len(), 2);
    bench.rate = Some(Rate {
        slots: 5,
        per_ms: 60_000,
    });
    bench.configure(100, &[]);
    assert_eq!(bench.slots("a").len(), 5, "the first two count as well");
    bench.rate = None;
    bench.configure(100, &[]);
    assert_eq!(bench.slots("a").len(), 9);
    assert_eq!(bench.pool().rate_until, None);
    assert!(bench.rows.rates.is_empty());
    assert_eq!(bench.rows.status().unwrap().rate(bench.now), None);
}

#[test]
fn a_shorter_period_counts_the_slots_of_the_longer_one() {
    let mut bench = Bench::new(100, &[]);
    bench.rate = Some(Rate {
        slots: 1_000,
        per_ms: 3_600_000,
    });
    bench.configure(100, &[]);
    bench.now += 100_000;
    bench.wait("a", 0, 20);
    assert_eq!(bench.slots("a").len(), 20);
    bench.now += 1_000;
    bench.wait("b", 0, 20);
    // The slots of an hour are counted together for three minutes.
    bench.rate = Some(Rate {
        slots: 50,
        per_ms: 60_000,
    });
    bench.configure(100, &[]);
    bench.wait("c", 0, 20);
    assert_eq!(bench.slots("c").len(), 10);
    let used = bench.rows.status().unwrap().rate(bench.now).unwrap().1;
    assert_eq!(used, 50);
    bench.now += 59_000;
    bench.wait("d", 0, 5);
    assert_eq!(bench.slots("d"), []);
    bench.now += 4_000;
    bench.run(Event::Timer);
    assert_eq!(bench.slots("d").len(), 5);
}

#[test]
fn urgent_classes_get_the_slots_of_a_rate_first() {
    let mut bench = slow(2);
    bench.wait("a", 5, 9);
    bench.wait("b", 0, 1);
    assert_eq!((bench.slots("a").len(), bench.slots("b").len()), (2, 0));
    bench.now = NOW + 21_000;
    bench.run(Event::Timer);
    assert_eq!((bench.slots("a").len(), bench.slots("b").len()), (3, 1));
}

#[test]
fn a_clock_that_was_wrong_does_not_block_a_pool_with_a_rate() {
    let mut bench = slow(1);
    bench.now = NOW + 400 * 86_400_000;
    bench.wait("a", 0, 1);
    assert_eq!(bench.slots("a").len(), 1);
    bench.now = NOW;
    bench.wait("b", 0, 1);
    assert_eq!(bench.slots("b").len(), 1);
}

#[test]
fn the_limit_covers_all_graphs_and_classes_of_an_owner() {
    let mut bench = Bench::limited(10, 3, &[]);
    bench.wait("a.1", 0, 2);
    bench.wait("a.2", 5, 100);
    bench.wait("a.3", 0, 100);
    let slots = |bench: &Bench| ["a.1", "a.2", "a.3"].map(|graph| bench.slots(graph).len());
    assert_eq!(slots(&bench), [2, 1, 0]);
    bench.hold("a.1");
    let gone = Gone {
        graph: bench.graphs["a.1"].graph.clone(),
        pool: name("p"),
    };
    bench.run(Event::Gone(gone));
    assert_eq!(slots(&bench), [0, 1, 2]);
}

#[test]
fn an_owner_at_its_limit_keeps_its_turn() {
    let mut bench = Bench::limited(2, 1, &[]);
    for owner in ["a", "b", "c", "d"] {
        bench.wait(owner, 0, 9);
    }
    let turn = bench.rows.turns[&name("a")];
    let mut order = String::new();
    for _ in 0..4 {
        let (slot, graph) = bench
            .rows
            .slots
            .iter()
            .map(|(no, slot)| (*no, slot.graph_id.to_string()))
            .find(|(_, graph)| graph != "a")
            .unwrap();
        order += &graph;
        bench.finish(&graph, slot, Outcome::Succeeded);
    }
    assert_eq!(order, "bbcd");
    assert_eq!(bench.rows.turns[&name("a")], turn);
    bench.finish("a", 1, Outcome::Succeeded);
    assert_eq!(bench.slots("a").len(), 1, "it is still the first in line");
}

#[test]
fn an_owner_at_its_limit_blocks_no_other_class() {
    let mut bench = Bench::limited(6, 2, &[(0, 3)]);
    bench.wait("a", 0, 100);
    bench.wait("b", 5, 100);
    bench.wait("c", 6, 100);
    assert_eq!(bench.slots("a").len(), 2);
    assert_eq!(bench.slots("b").len(), 2);
    assert_eq!(bench.slots("c").len(), 1, "a slot stays free for class 0");
    bench.wait("d", 0, 100);
    assert_eq!(bench.slots("d").len(), 1);
}

#[test]
fn a_changed_limit_applies_to_new_slots() {
    let mut bench = Bench::new(6, &[]);
    bench.wait("a", 0, 100);
    bench.max_per_owner = Some(4);
    bench.configure(6, &[]);
    assert_eq!(bench.slots("a").len(), 6, "running attempts go on");
    for (slot, left) in [(1, 5), (2, 4), (3, 4)] {
        bench.finish("a", slot, Outcome::Succeeded);
        assert_eq!(bench.slots("a").len(), left);
    }
    bench.max_per_owner = None;
    bench.configure(6, &[]);
    assert_eq!(bench.slots("a").len(), 6);
}

#[test]
fn the_limit_holds_while_a_pool_recovers() {
    let mut bench = Bench::limited(20, 12, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    bench.max_per_owner = Some(2);
    bench.configure(20, &[]);
    bench.wake();
    assert_eq!(bench.slots("g").len(), 2, "no trial for this owner");
    bench.wait("h", 0, 1_000);
    assert_eq!(bench.slots("h").len(), 1);
    bench.hold("h");
    bench.wake();
    assert_eq!(bench.slots("h").len(), 2);
    let trial = bench.slots("h")[0];
    bench.finish("h", trial, Outcome::Throttled);
    assert_eq!(bench.pool().state, PoolState::Open);
    assert_eq!((bench.slots("g").len(), bench.slots("h").len()), (2, 2));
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
fn long_trials_let_the_pool_grow_until_it_is_open() {
    let mut bench = Bench::new(100, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    for slot in bench.slots("g") {
        bench.finish("g", slot, Outcome::Succeeded);
    }
    assert_eq!(bench.pool().state, PoolState::Tripped);
    let start = bench.now;
    let mut steps = Vec::new();
    for _ in 0..8 {
        bench.wake();
        steps.push(((bench.now - start) / 1_000, bench.slots("g").len()));
        bench.hold("g");
    }
    let expected = [
        (30, 1),
        (90, 2),
        (150, 4),
        (210, 8),
        (270, 16),
        (330, 32),
        (390, 64),
        (450, 100),
    ];
    assert_eq!(steps, expected);
    assert_eq!(bench.pool().state, PoolState::Open);
    // No trial has proven anything yet, so one failure is enough.
    let trial = bench.slots("g")[0];
    bench.finish("g", trial, Outcome::Unavailable);
    assert_eq!(bench.pool().state, PoolState::Tripped);
    assert_eq!(bench.pool().state_until, Some(bench.now + 60_000));
}

#[test]
fn an_older_attempt_that_succeeds_ends_probing() {
    let mut bench = Bench::new(100, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    let older = bench.slots("g");
    bench.finish("g", older[0], Outcome::Succeeded);
    assert_eq!(bench.pool().state, PoolState::Tripped);
    bench.wake();
    assert_eq!(bench.slots("g").len(), 90, "89 older attempts and a trial");
    bench.finish("g", older[1], Outcome::Operator);
    assert_eq!(bench.pool().state, PoolState::Probing);
    bench.finish("g", older[2], Outcome::Succeeded);
    assert_eq!(bench.pool().state, PoolState::Open);
    assert_eq!(bench.pool().failures, 0);
    assert_eq!(bench.slots("g").len(), 100);
}

#[test]
fn an_older_attempt_that_fails_delays_the_next_trials() {
    let mut bench = Bench::new(20, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    let older = bench.slots("g")[0];
    bench.wake();
    bench.hold("g");
    assert_eq!(bench.slots("g").len(), 11);
    bench.now += 50_000;
    bench.finish("g", older, Outcome::Unavailable);
    assert_eq!(bench.pool().state, PoolState::Probing);
    assert_eq!(bench.rows.wake_at(), Some(bench.now + 60_000));
    assert_eq!(bench.slots("g").len(), 10);
    bench.wake();
    assert_eq!(bench.slots("g").len(), 11);
}

#[test]
fn trials_that_were_not_confirmed_delay_the_next_ones() {
    let mut bench = Bench::new(20, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    for slot in bench.slots("g") {
        bench.finish("g", slot, Outcome::Lost);
    }
    bench.wake();
    let start = bench.now;
    while bench.now < start + 120_000 {
        bench.wake();
        assert_eq!(bench.slots("g").len(), 1);
    }
    bench.hold("g");
    assert_eq!(bench.slots("g").len(), 2, "the wait was over long ago");
}

#[test]
fn trials_that_prove_nothing_start_the_wait_again() {
    for outcome in [Outcome::Lost, Outcome::Unused] {
        let mut bench = Bench::new(20, &[]);
        bench.wait("g", 0, 1_000);
        bench.trip();
        for slot in bench.slots("g") {
            bench.finish("g", slot, Outcome::Lost);
        }
        for _ in 0..3 {
            bench.wake();
            bench.hold("g");
        }
        assert_eq!(bench.slots("g").len(), 4);
        bench.now += 59_000;
        let trials = bench.slots("g");
        bench.finish("g", trials[0], outcome);
        bench.now += 59_000;
        bench.hold("g");
        assert_eq!(bench.slots("g").len(), 3);
        bench.wake();
        assert_eq!(bench.slots("g").len(), 6);
    }
}

#[test]
fn the_wait_for_more_trials_ends_without_waiting_tasks() {
    let mut bench = Bench::new(20, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    for slot in bench.slots("g") {
        bench.finish("g", slot, Outcome::Lost);
    }
    bench.wake();
    bench.hold("g");
    bench.wait("g", 0, 0);
    bench.wake();
    assert_eq!(bench.pool().state, PoolState::Probing);
    assert_eq!(bench.pool().state_until, None);
    bench.wait("h", 0, 5);
    assert_eq!(bench.slots("h").len(), 1, "one trial allows one more");
}

#[test]
fn only_the_first_trial_ignores_reserved_slots() {
    let mut bench = Bench::new(12, &[(0, 11)]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    for slot in bench.slots("g") {
        bench.finish("g", slot, Outcome::Lost);
    }
    bench.wait("g", 0, 0);
    bench.wait("bulk", 5, 1_000);
    bench.wake();
    assert_eq!(bench.slots("bulk").len(), 1);
    bench.hold("bulk");
    bench.wake();
    assert_eq!(bench.slots("bulk").len(), 1);
    bench.wait("top", 0, 1_000);
    assert_eq!(bench.slots("top").len(), 1);
}

#[test]
fn trials_still_count_after_one_of_them_has_opened_the_pool() {
    let mut bench = Bench::new(40, &[]);
    bench.wait("g", 0, 1_000);
    bench.trip();
    for slot in bench.slots("g") {
        bench.finish("g", slot, Outcome::Lost);
    }
    for _ in 0..5 {
        bench.wake();
        bench.hold("g");
    }
    let trials = bench.slots("g");
    assert_eq!(trials.len(), 16);
    bench.finish("g", trials[0], Outcome::Succeeded);
    assert_eq!(bench.pool().state, PoolState::Open);
    for trial in &trials[1..11] {
        assert_eq!(bench.pool().state, PoolState::Open);
        bench.finish("g", *trial, Outcome::Unavailable);
    }
    assert_eq!(bench.pool().state, PoolState::Tripped);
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
    // This graph has neither demand nor slots.
    bench.wait("idle", 0, 0);
    let (pool, classes) = (bench.pool().clone(), bench.rows.classes.clone());
    bench.run(Event::Recover);
    let expected = Rows {
        pool: Some(pool),
        classes,
        ..Rows::default()
    };
    assert_eq!(bench.rows, expected);
}

#[test]
fn a_graph_that_does_not_answer_gets_no_further_slots() {
    let mut bench = Bench::new(10, &[]);
    bench.wait("live", 2, 1_000);
    bench.hold("live");
    bench.wait("silent", 2, 1_000);
    let mut most = 0;
    for _ in 0..240 {
        bench.now += 5_000;
        if bench.rows.wake_at().is_some_and(|at| at <= bench.now) {
            bench.run(Event::Timer);
        }
        let slot = bench.slots("live")[0];
        bench.finish("live", slot, Outcome::Succeeded);
        bench.hold("live");
        most = most.max(bench.slots("silent").len());
    }
    // Every second slot of the first minute, although the owners take turns for longer.
    assert_eq!(most, 7);
}

#[test]
fn a_graph_that_answers_again_gets_slots() {
    let mut bench = Bench::new(2, &[]);
    bench.wait("g", 2, 10);
    bench.now += OFFER_AGE;
    bench.run(Event::Timer);
    let late = bench.slots("g");
    bench.report("g", |report| {
        report.released = late.iter().map(|slot| (*slot, Outcome::Unused)).collect();
    });
    let slots = bench.slots("g");
    assert!(slots.len() == 2 && slots[0] > late[1], "{slots:?}");
}

#[test]
fn an_offer_without_an_answer_is_no_trial() {
    let mut bench = Bench::new(12, &[]);
    bench.wait("g", 2, 12);
    bench.hold("g");
    bench.wait("silent", 2, 1);
    bench.trip();
    bench.report("g", |report| report.waiting = Vec::new());
    bench.wake();
    assert_eq!(bench.pool().state, PoolState::Probing);
    assert_eq!(bench.slots("silent").len(), 1);
    bench.wait("live", 2, 10);
    assert_eq!(bench.slots("live"), [0; 0]);
    let from = bench.now;
    while bench.slots("live").is_empty() {
        bench.wake();
    }
    assert!(bench.now - from <= PROBE_STEP, "{} ms", bench.now - from);
}

#[test]
fn a_throttled_pool_reduces_its_reserved_slots_in_proportion() {
    let mut bench = Bench::new(15, &[(0, 3), (1, 4)]);
    bench.wait("bulk", 5, 1_000);
    assert_eq!(bench.slots("bulk").len(), 15 - 7);
    while bench.pool().working > 1 {
        bench.now += REDUCTION_PAUSE;
        let slot = bench.slots("bulk")[0];
        bench.finish("bulk", slot, Outcome::Throttled);
    }
    for slot in bench.slots("bulk") {
        bench.finish("bulk", slot, Outcome::Succeeded);
    }
    assert_eq!(bench.slots("bulk").len(), 1);
}
