//! How many bytes the queries for large values read.
#![cfg(feature = "rusqlite")]

use std::cell::Cell;

use stepwell_core::constants::{MAX_PAYLOAD, PAGE_BYTES};
use stepwell_core::graph::{Caller, Dependency, Event, Graph, Load, Rows, Submission, TaskSpec};
use stepwell_core::model::{Condition, TaskState};
use stepwell_core::view::{Page, Query, View};
use stepwell_core::{Context, Name, UnitId};
use stepwell_sqlite::schema::{self, Kind};
use stepwell_sqlite::statement::Sql;
use stepwell_sqlite::{Connection, Row, Stored, Value, transact, view};

const DEPENDENCIES: usize = 2_000;
const RESULT: usize = 32 * 1024;

/// Counts the rows and the bytes of all values that a query returns.
struct Counting {
    db: rusqlite::Connection,
    rows: Cell<usize>,
    bytes: Cell<usize>,
}

impl Connection for Counting {
    type Error = rusqlite::Error;

    fn execute(&self, sql: Sql, params: &[Value<'_>]) -> rusqlite::Result<()> {
        Connection::execute(&self.db, sql, params)
    }

    fn query(
        &self,
        sql: Sql,
        params: &[Value<'_>],
        each: &mut dyn FnMut(&dyn Row),
    ) -> rusqlite::Result<()> {
        Connection::query(&self.db, sql, params, &mut |row| {
            let len = |column| match row.blob(column) {
                Ok(Some(value)) => value.len(),
                _ => 0,
            };
            self.rows.set(self.rows.get() + 1);
            self.bytes
                .set(self.bytes.get() + (0..20).map(len).sum::<usize>());
            each(row);
        })
    }
}

fn name(text: &str) -> Name {
    Name::new(text).unwrap()
}

/// A task that reads the results of many others is running.
fn collecting() -> Counting {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    schema::open(&db, Kind::Graph).unwrap();
    let spec = |key: Name, after| TaskSpec {
        key,
        kind: name("k"),
        pool: name("p"),
        class: 0,
        max_tries: 5,
        max_attempts: 50,
        delay_ms: None,
        after,
        payload: (*b"1").into(),
        known: None,
    };
    let part = |no| name(&format!("part-{no}"));
    let mut tasks: Vec<_> = (0..DEPENDENCIES)
        .map(|no| spec(part(no), Vec::new()))
        .collect();
    let after = (0..DEPENDENCIES).map(|no| Dependency {
        key: part(no),
        on: Condition::Settled,
    });
    tasks.push(spec(name("all"), after.collect()));
    let submit = Event::Submit(Submission {
        owner: name("o"),
        sink: None,
        retain_ms: 0,
        tasks,
    });
    let id = UnitId::graph(name("n"), name("g"));
    transact::<Graph, _>(&db, id, vec![submit], Context::new(1_000, 7, 1)).unwrap();
    db.execute_batch(&format!(
        "UPDATE task SET state = 5 WHERE task_no <= {DEPENDENCIES};
         UPDATE task SET state = 3, last_attempt = 1 WHERE task_key = 'all';
         UPDATE task_body SET result = zeroblob({RESULT}) WHERE task_no <= {DEPENDENCIES};
         INSERT INTO attempt SELECT task_no, 1, 1, 1, 1, 'p', 1, 'e', 1000, 1000, 99999, 99999,
           NULL, NULL, 0 FROM task WHERE task_key = 'all';
         INSERT INTO event SELECT task_no, 1000, 'task.succeeded', task_key, 1, zeroblob({RESULT})
           FROM task WHERE task_no <= {DEPENDENCIES};"
    ))
    .unwrap();
    Counting {
        db,
        rows: Cell::new(0),
        bytes: Cell::new(0),
    }
}

/// Reads a list to its end. Returns the number of pages and of items.
fn walk(db: &Counting, first: Query, next: impl Fn(&View) -> (usize, Option<Query>)) -> [usize; 2] {
    let (mut pages, mut items) = (0, 0);
    let mut query = Some(first);
    while let Some(now) = query {
        let (count, following) = next(&view(db, &now).unwrap());
        pages += 1;
        items += count;
        query = following;
    }
    [pages, items]
}

/// A page reads one item more than it returns, and a few rows without large values.
fn check(db: &Counting, list: &str, [pages, items]: [usize; 2]) {
    let (rows, bytes) = (db.rows.take(), db.bytes.take());
    println!("{list}: {items} items on {pages} pages: read {rows} rows and {bytes} bytes");
    assert_eq!(items, DEPENDENCIES, "{list}");
    assert!(rows <= items + 5 * pages, "{list}: {rows} rows");
    let small = 400 * rows;
    assert!(
        bytes <= (items + pages) * RESULT + small,
        "{list}: {bytes} bytes"
    );
}

fn cut<T, Q>(page: &Page<T>, next: impl Fn(&T) -> Q) -> (usize, Option<Q>) {
    let last = page.items.last().filter(|_| page.has_more);
    (page.items.len(), last.map(next))
}

#[test]
fn a_page_reads_only_what_it_returns() {
    let db = collecting();
    let limit = 500;
    let inputs = |after| Query::Inputs {
        caller: Caller {
            incarnation: 1_000,
            task: name("all"),
            attempt: 1,
            executor: name("e"),
        },
        after,
        limit,
        now: 2_000,
    };
    let count = walk(&db, inputs(None), |view| match view {
        View::Inputs(page) => cut(page, |input| inputs(Some(input.dep.key.clone()))),
        view => panic!("{view:?}"),
    });
    check(&db, "inputs", count);

    let tasks = |after| Query::Tasks {
        state: Some(TaskState::Succeeded),
        after,
        limit,
    };
    let count = walk(&db, tasks(0), |view| match view {
        View::Tasks(page) => cut(page, |item| tasks(item.task.task_no)),
        view => panic!("{view:?}"),
    });
    check(&db, "tasks", count);

    let events = |after| Query::Events { after, limit };
    let count = walk(&db, events(0), |view| match view {
        View::Events(_, list) => (list.len(), list.last().map(|event| events(event.seq))),
        view => panic!("{view:?}"),
    });
    check(&db, "events", count);
}

#[test]
fn a_transaction_loads_only_the_results_and_events_that_it_uses() {
    let db = collecting();
    let load = |load: Load| -> Rows { Graph::load(&db, &[load]).unwrap() };
    let events = load(Load::Events { limit: 100 }).events;
    assert_eq!(events.len(), PAGE_BYTES / RESULT);
    assert!(db.bytes.take() <= PAGE_BYTES + MAX_PAYLOAD);
    let tasks = (1..=500).collect();
    let bytes = 10 * RESULT - 1;
    let results = load(Load::Results { tasks, bytes }).results;
    assert_eq!(
        results.iter().map(|(no, _)| *no).collect::<Vec<_>>(),
        (1..=10).collect::<Vec<_>>()
    );
    assert!(db.bytes.take() <= 11 * RESULT);
}
