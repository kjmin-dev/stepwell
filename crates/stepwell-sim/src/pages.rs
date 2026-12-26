//! A graph with large results, for comparing how databases read them.

use std::collections::BTreeMap;

use stepwell_core::constants::{FOLLOW_UP_BYTES, MAX_PAYLOAD, PAGE_BYTES, PUSH_TIMEOUT};
use stepwell_core::graph::{
    Amendment, Caller, Command, Dependency, Event, Graph, Reply, Report, Submission, TaskSpec,
};
use stepwell_core::memory::Committed;
use stepwell_core::message::{Grant, GraphRef, Offer};
use stepwell_core::model::{Condition, Outcome};
use stepwell_core::view::{ITEM_OVERHEAD, Query, View};
use stepwell_core::{Context, Millis, Name, UnitId};

use crate::store::{Database, Shadow, Store};

const NOW: Millis = 1_000_000_000_000;
/// Tasks with a result or an error.
const PARTS: usize = 150;

fn name(text: &str) -> Name {
    Name::new(text).expect("the name is valid")
}

fn part(no: usize) -> Name {
    name(&format!("part-{no:03}"))
}

/// The results of the first parts fill one page to the last byte. Then follow results of all sizes
/// and errors.
fn report(no: usize) -> Report {
    const FULL: usize = 16;
    let len = match no {
        0..FULL => PAGE_BYTES / FULL - ITEM_OVERHEAD,
        _ if no % 7 == 0 => {
            return Report::Failed {
                class: Outcome::Permanent,
                message: "é".repeat(1_000).into(),
                retry_after_ms: 0,
            };
        }
        _ => [1, MAX_PAYLOAD, 32 * 1024, 300, 60_000][no % 5],
    };
    Report::Succeeded {
        result: vec![b'1'; len].into(),
        digest: None,
    }
}

struct Pages<D> {
    store: Shadow<D>,
    id: UnitId,
    now: Millis,
    slot: i64,
}

impl<D: Database> Pages<D> {
    fn run(&mut self, events: Vec<Event>) -> Committed<Graph> {
        let context = Context::new(self.now, 7, 1);
        let committed = self.store.graph(&self.id, events, context, false);
        for reply in &committed.replies {
            assert!(!matches!(reply, Reply::Rejected(_)), "{reply:?}");
        }
        committed
    }

    fn caller(task: Name, attempt: u32) -> Caller {
        Caller {
            incarnation: NOW,
            task,
            attempt,
            executor: name("e"),
        }
    }

    /// Grants slots and starts all attempts.
    fn start(&mut self, count: usize) -> BTreeMap<Name, Caller> {
        let slots = (0..count).map(|_| {
            self.slot += 1;
            self.slot
        });
        let offers = slots.map(|slot| Offer {
            slot,
            class: 0,
            expires_at: i64::MAX,
        });
        let grant = Grant {
            graph: GraphRef {
                namespace: self.id.namespace.clone(),
                id: self.id.name.clone(),
                incarnation: NOW,
            },
            pool: name("p"),
            acked_seq: 0,
            route: name("r"),
            max_attempt_ms: 600_000,
            offers: offers.collect(),
        };
        let commands = self.run(vec![Event::Grant(grant)]).commands;
        let callers: BTreeMap<Name, Caller> = commands
            .into_iter()
            .filter_map(|command| match command {
                Command::Dispatch(sent) => Some((sent.task, sent.attempt)),
                _ => None,
            })
            .map(|(task, attempt)| (task.clone(), Self::caller(task, attempt)))
            .collect();
        assert_eq!(callers.len(), count, "every slot is used");
        self.run(callers.values().cloned().map(Event::Start).collect());
        callers
    }

    fn finish_root(&mut self) -> Committed<Graph> {
        let root = self.start(1).remove("root").expect("the root is ready");
        self.run(vec![Event::Complete(
            root,
            Report::Succeeded {
                result: (*b"1").into(),
                digest: None,
            },
        )])
    }

    /// Reads all pages of a list. `next` returns the query after a page.
    fn walk(&mut self, mut query: Query, next: impl Fn(&Query, &View) -> Option<Query>) -> usize {
        let mut count = 1;
        loop {
            let view = self.store.view(&self.id, &query);
            match next(&query, &view) {
                Some(following) => query = following,
                None => return count,
            }
            count += 1;
        }
    }

    /// Reads all lists with pages of different lengths.
    fn read(&mut self, reader: &Caller) {
        for limit in [500, 20, 3] {
            let inputs = Query::Inputs {
                caller: reader.clone(),
                after: None,
                limit,
                now: self.now,
            };
            let pages = self.walk(inputs, |query, view| {
                let View::Inputs(page) = view else {
                    panic!("{view:?}")
                };
                let mut query = query.clone();
                if let Query::Inputs { after, .. } = &mut query {
                    *after = page.items.last().map(|input| input.dep.key.clone());
                }
                page.has_more.then_some(query)
            });
            assert!(limit < 500 || pages > 3, "the results need several pages");
            let tasks = Query::Tasks {
                state: None,
                after: 0,
                limit,
            };
            self.walk(tasks, |query, view| {
                let View::Tasks(page) = view else {
                    panic!("{view:?}")
                };
                let mut query = query.clone();
                if let Query::Tasks { after, .. } = &mut query {
                    *after = page.items.last().map_or(0, |item| item.task.task_no);
                }
                page.has_more.then_some(query)
            });
            self.walk(Query::Events { after: 0, limit }, |_, view| {
                let View::Events(_, events) = view else {
                    panic!("{view:?}")
                };
                let after = events.last()?.seq;
                Some(Query::Events { after, limit })
            });
        }
    }

    /// Pushes all events.
    fn push(&mut self) {
        let mut event = Event::Timer;
        let mut batches = 0;
        loop {
            let commands = self.run(vec![event]).commands;
            let last = commands.iter().find_map(|command| match command {
                Command::PushEvents { events, .. } => events.last(),
                _ => None,
            });
            let Some(last) = last else { break };
            batches += 1;
            event = Event::FeedAcked {
                incarnation: NOW,
                seq: last.seq,
            };
        }
        assert!(batches > 3, "the events need several batches");
    }
}

/// Runs a graph with several megabytes of results, reads every list page by page, pushes the
/// events, and lets an amendment reuse the results. Every answer is compared with the storage in
/// memory.
///
/// # Panics
///
/// If the database behaves differently.
pub fn compare_pages<D: Database>(database: D) -> D {
    let after = |key: Name, on| Dependency { key, on };
    let spec = |key: Name, after: Vec<Dependency>, payload: &[u8]| TaskSpec {
        key,
        kind: name("job"),
        pool: name("p"),
        class: 0,
        max_tries: 5,
        max_attempts: 50,
        delay_ms: None,
        after,
        payload: payload.into(),
        known: None,
    };
    let mut tasks = vec![spec(name("root"), vec![], b"1")];
    let of_root = || vec![after(name("root"), Condition::Succeeded)];
    tasks.extend((0..PARTS).map(|no| spec(part(no), of_root(), b"1")));
    let parts = (0..PARTS).map(|no| after(part(no), Condition::Settled));
    tasks.push(spec(name("all"), parts.collect(), b"1"));

    let mut pages = Pages {
        store: Shadow::new(database),
        id: UnitId::graph(name("n"), name("g")),
        now: NOW,
        slot: 0,
    };
    pages.run(vec![Event::Submit(Submission {
        owner: name("o"),
        sink: Some(name("app")),
        retain_ms: 1_000,
        tasks,
    })]);
    pages.finish_root();
    let callers = pages.start(PARTS);
    let reports: Vec<Event> = (0..PARTS)
        .map(|no| Event::Complete(callers[&part(no)].clone(), report(no)))
        .collect();
    for some in reports.chunks(30) {
        pages.run(some.to_vec());
    }
    let reader = pages
        .start(1)
        .remove("all")
        .expect("the last task is ready");
    pages.read(&reader);
    pages.now += PUSH_TIMEOUT;
    pages.push();

    // The first task runs again with the same result, so all results are still valid.
    pages.run(vec![Event::Amend(Amendment {
        base_revision: 1,
        put: vec![spec(name("root"), vec![], b"2")],
        remove: Vec::new(),
        rerun: Vec::new(),
    })]);
    let mut wake_at = pages.finish_root().wake_at;
    let mut transactions = 1;
    while wake_at.is_some_and(|at| at <= pages.now) {
        wake_at = pages.run(vec![Event::Timer]).wake_at;
        transactions += 1;
    }
    let is_result = |no: &usize| matches!(report(*no), Report::Succeeded { .. });
    let bytes: usize = (0..PARTS)
        .filter(is_result)
        .map(|no| len(&report(no)))
        .sum();
    assert!(
        bytes > FOLLOW_UP_BYTES && transactions > 1,
        "{bytes} {transactions}"
    );
    pages.store.finish();
    pages.store.into_database()
}

fn len(report: &Report) -> usize {
    match report {
        Report::Succeeded { result, .. } => result.len(),
        Report::Failed { .. } | Report::Waiting { .. } => 0,
    }
}
