//! Opening and migrating databases, and the plans of frequent queries.
#![cfg(feature = "rusqlite")]

use std::cell::{Cell, RefCell};

use rusqlite::{Connection, StatementStatus};
use stepwell_core::graph::{Caller, Graph, Load};
use stepwell_core::model::TaskState;
use stepwell_core::pool::{self, Pool};
use stepwell_core::view::Query;
use stepwell_core::{Name, UnitId, UnitKind};
use stepwell_sqlite::schema::{self, Kind, SCHEMA};
use stepwell_sqlite::{Error, Row, Stored, Value, catalog};

const KINDS: [Kind; 3] = [Kind::Graph, Kind::Pool, Kind::Catalog];

fn versions(db: &Connection) -> (i64, i64) {
    let sql = "SELECT schema_version, compatible_from FROM meta";
    db.query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
}

#[test]
fn opening_twice_changes_nothing() {
    for kind in KINDS {
        let db = Connection::open_in_memory().unwrap();
        schema::open(&db, kind).unwrap();
        let before = db.total_changes();
        schema::open(&db, kind).unwrap();
        assert_eq!(versions(&db), (SCHEMA, 1));
        assert_eq!(db.total_changes(), before);
    }
}

#[test]
fn a_second_version_is_applied_and_still_works_with_the_first_release() {
    for kind in KINDS {
        let mut list = schema::versions(kind).to_vec();
        list.push((
            SCHEMA + 1,
            1,
            "CREATE TABLE extra (a INTEGER) STRICT; ALTER TABLE meta ADD COLUMN note TEXT",
        ));
        let db = Connection::open_in_memory().unwrap();
        schema::open(&db, kind).unwrap();
        schema::open_with(&db, &list, SCHEMA + 1).unwrap();
        assert_eq!(versions(&db), (SCHEMA + 1, 1));
        // The previous release opens the migrated database without changing it.
        schema::open(&db, kind).unwrap();
        assert_eq!(versions(&db), (SCHEMA + 1, 1));
    }
}

#[test]
fn an_incompatible_newer_database_is_refused_without_a_change() {
    let db = Connection::open_in_memory().unwrap();
    schema::open(&db, Kind::Graph).unwrap();
    db.execute(
        "UPDATE meta SET schema_version = 9, compatible_from = 8",
        [],
    )
    .unwrap();
    let before = db.total_changes();
    let error = schema::open(&db, Kind::Graph).unwrap_err();
    assert!(matches!(error, Error::Outdated { compatible_from: 8 }));
    assert_eq!(db.total_changes(), before);
}

/// Records the plan of every query.
struct Explain {
    db: Connection,
    plans: RefCell<Vec<String>>,
}

impl stepwell_sqlite::Connection for Explain {
    type Error = rusqlite::Error;

    fn execute(&self, sql: &str, params: &[Value<'_>]) -> rusqlite::Result<()> {
        self.query(sql, params, &mut |_| {})
    }

    fn query(
        &self,
        sql: &str,
        params: &[Value<'_>],
        each: &mut dyn FnMut(&dyn Row),
    ) -> rusqlite::Result<()> {
        let explain = format!("EXPLAIN QUERY PLAN {sql}");
        stepwell_sqlite::Connection::query(&self.db, &explain, params, &mut |row| {
            let step = row.text(3).unwrap_or_default();
            self.plans.borrow_mut().push(format!("{step} <- {sql}"));
        })?;
        stepwell_sqlite::Connection::query(&self.db, sql, params, each)
    }
}

fn explain(kind: Kind) -> Explain {
    let db = Connection::open_in_memory().unwrap();
    schema::open(&db, kind).unwrap();
    Explain {
        db,
        plans: RefCell::default(),
    }
}

#[test]
fn frequent_queries_search_an_index() {
    let db = explain(Kind::Graph);
    let name = |text: &str| Name::new(text).unwrap();
    db.db
        .execute_batch(&format!(
            "INSERT INTO graph VALUES (1, 'n', 'g', 1, 'o', NULL, 0, 1, 1, 2, 2, 1, 0, 0, NULL, 1, NULL, 1);
             INSERT INTO task VALUES (1, 'a', 'k', 'p', 0, 5, 50, x'01{zeros}', 1, 3, 0, 0, 1, 1, 1, 5, NULL, NULL, NULL);
             INSERT INTO task_body VALUES (1, x'31', NULL, NULL, x'31', 1, 1);
             INSERT INTO attempt VALUES (1, 1, 1, 1, 1, 'p', 1, 'e', 1, 1, 9, 9, NULL, NULL, 0);",
            zeros = "00".repeat(32)
        ))
        .unwrap();
    let loads = [
        Load::Graph,
        Load::Revision(1),
        Load::Attempt {
            task: name("a"),
            attempt: 1,
            body: true,
            checkpoint: true,
            dependents: true,
        },
        Load::Dependents(vec![1, 2]),
        Load::Resolve(vec![1]),
        Load::Results {
            tasks: vec![1],
            bytes: 10,
        },
        Load::Ready {
            pool: name("p"),
            classes: vec![(0, 3)],
        },
        Load::Due { now: 9, limit: 10 },
        Load::Reports {
            pools: vec![name("p")],
            cap: 10,
        },
        Load::Events { limit: 10 },
    ];
    Graph::load(&db, &loads).unwrap();
    Graph::wake_at(&db).unwrap();
    let queries = [
        Query::Tasks {
            state: Some(TaskState::Running),
            after: 0,
            limit: 10,
        },
        Query::Task(name("a")),
        Query::Events {
            after: 0,
            limit: 10,
        },
        Query::Inputs {
            caller: Caller {
                incarnation: 1,
                task: name("a"),
                attempt: 1,
                executor: name("e"),
            },
            after: None,
            limit: 10,
            now: 1,
        },
    ];
    for query in queries {
        stepwell_sqlite::view(&db, &query).unwrap();
    }
    // These tables have at most one row for each pool, slot, graph, or class.
    let small = [
        "SCAN graph",
        "SCAN pool_link",
        "SCAN graph_slot",
        "SCAN s",
        "SCAN json_each",
        // The rows of one page.
        "SCAN c <-",
        "SCAN k <-",
        "SCAN found",
    ];
    for plan in db
        .plans
        .borrow()
        .iter()
        .filter(|plan| plan.starts_with("SCAN"))
    {
        let is_small = small.iter().any(|table| plan.starts_with(table));
        let is_ordered = plan.contains("USING COVERING INDEX") || plan.starts_with("SCAN event");
        let is_constant = plan.contains("CONSTANT ROW") || plan.starts_with("SCAN (");
        assert!(is_small || is_ordered || is_constant, "{plan}");
    }
    for index in ["task_ready", "task_wake", "edge_parent"] {
        let is_used = db.plans.borrow().iter().any(|plan| plan.contains(index));
        assert!(is_used, "{index} is not used");
    }
}

/// Counts the steps of the virtual machine of SQLite, which grow with the rows that are read.
struct Steps {
    db: Connection,
    steps: Cell<i32>,
}

impl stepwell_sqlite::Connection for Steps {
    type Error = rusqlite::Error;

    fn execute(&self, sql: &str, params: &[Value<'_>]) -> rusqlite::Result<()> {
        stepwell_sqlite::Connection::execute(&self.db, sql, params)
    }

    fn query(
        &self,
        sql: &str,
        params: &[Value<'_>],
        each: &mut dyn FnMut(&dyn Row),
    ) -> rusqlite::Result<()> {
        stepwell_sqlite::Connection::query(&self.db, sql, params, each)?;
        let steps = self
            .db
            .prepare_cached(sql)?
            .get_status(StatementStatus::VmStep);
        self.steps.set(self.steps.get() + steps);
        Ok(())
    }
}

#[test]
fn a_report_reads_only_as_many_ready_tasks_as_it_counts() {
    let steps = |tasks: u32| {
        let db = Connection::open_in_memory().unwrap();
        schema::open(&db, Kind::Graph).unwrap();
        // Classes 2, 5, and 9 in the pool, and others in other pools.
        db.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) \
             INSERT INTO task SELECT i, 't' || i, 'k', CASE i % 5 WHEN 0 THEN 'a' WHEN 1 THEN 'z' \
             ELSE 'p' END, CASE i % 5 WHEN 2 THEN 2 WHEN 3 THEN 5 WHEN 4 THEN 9 ELSE 0 END, \
             5, 50, x'01', 1, 1, 0, 0, 0, NULL, 1, NULL, NULL, NULL, NULL FROM n",
            [tasks],
        )
        .unwrap();
        let db = Steps {
            db,
            steps: Cell::new(0),
        };
        let pool = Name::new("p").unwrap();
        let load = Load::Reports {
            pools: vec![pool.clone(), Name::new("none").unwrap()],
            cap: 10,
        };
        let rows = Graph::load(&db, &[load]).unwrap();
        let expected = [2, 5, 9].map(|class| (pool.clone(), class, 10));
        assert_eq!(rows.ready_counts, expected);
        db.steps.get()
    };
    assert_eq!(steps(100), steps(20_000));
}

#[test]
fn the_catalog_finds_units_that_are_overdue() {
    let db = explain(Kind::Catalog);
    let name = |text: &str| Name::new(text).unwrap();
    let entry = |graph: &str, incarnation| catalog::Entry {
        graph: name(graph),
        incarnation,
        owner: name("o"),
    };
    catalog::put_graph(&db, "n", &entry("a", 1), 1_000).unwrap();
    catalog::put_graph(&db, "n", &entry("b", 1), 2_000).unwrap();
    catalog::put_pool(&db, "n", "p", 1_500).unwrap();
    let due = |now| {
        let units = catalog::due(&db, now, 10).unwrap();
        units
            .into_iter()
            .map(|(unit, _)| unit.name.to_string())
            .collect::<Vec<_>>()
            .join(" ")
    };
    assert_eq!(due(1_000), "");
    assert_eq!(due(2_000 + catalog::GRACE), "a p b");
    let first = catalog::due(&db, 1_000 + catalog::GRACE, 10)
        .unwrap()
        .remove(0)
        .0;
    assert_eq!(first.kind, UnitKind::Graph);
    let next = catalog::next_check(400_000, Some(900_000));
    assert_eq!(next, 1_200_000);
    catalog::set_check(&db, &first, Some(1), next).unwrap();
    assert_eq!(due(2_000 + catalog::GRACE), "p b");
    // An amendment brings the check forward again.
    catalog::put_graph(&db, "n", &entry("a", 1), 10_000).unwrap();
    assert_eq!(due(10_000 + catalog::GRACE), "p b a");
    catalog::remove_graph(&db, "n", "b", 0, 1_000_000).unwrap();
    assert_eq!(
        catalog::graphs(&db, "n", "", 10).unwrap().len(),
        2,
        "a later graph stays"
    );
    catalog::hide_graph(&db, "n", "b", 0).unwrap();
    assert_eq!(catalog::graphs(&db, "n", "", 10).unwrap().len(), 2);
    catalog::hide_graph(&db, "n", "b", 1).unwrap();
    assert_eq!(catalog::graphs(&db, "n", "", 10).unwrap(), [entry("a", 1)]);
    assert_eq!(
        catalog::all(&db).unwrap().len(),
        3,
        "the sweep still finds a graph that is being deleted"
    );
    catalog::remove_graph(&db, "n", "b", 1, 1_000_000).unwrap();
    assert_eq!(catalog::graphs(&db, "n", "", 10).unwrap(), [entry("a", 1)]);
    assert_eq!(catalog::pools(&db, "n", "", 10).unwrap(), [name("p")]);
    assert_eq!(catalog::all(&db).unwrap().len(), 2);
    for (graph, incarnation) in [("d", 7), ("c", 9), ("b", 8)] {
        catalog::put_graph(&db, "n", &entry(graph, incarnation), 1).unwrap();
    }
    let ages = catalog::by_age(&db).unwrap();
    let ages: Vec<&str> = ages.iter().map(|unit| unit.name.as_str()).collect();
    assert_eq!(ages, ["a", "d", "b", "c"]);
}

#[test]
fn a_pool_loads_only_the_graphs_that_matter() {
    let db = explain(Kind::Pool);
    db.db
        .execute_batch(
            "INSERT INTO pool VALUES (1, 'n', 'p', 'r', 1, 1, 1000, NULL, 0, NULL, 0, NULL, NULL, 1, 1, 1);
             INSERT INTO pool_graph VALUES ('idle', 1, 1), ('sender', 1, 1), ('waits', 1, 1);
             INSERT INTO demand VALUES ('waits', 0, 'o', 1);",
        )
        .unwrap();
    let graphs = vec![Name::new("sender").unwrap()];
    for (graphs, expected) in [
        (Some(graphs), vec!["sender", "waits"]),
        (None, vec!["idle", "sender", "waits"]),
    ] {
        let rows = Pool::load(&db, &[pool::Load::Everything { graphs }]).unwrap();
        let names: Vec<&str> = rows.graphs.keys().map(Name::as_str).collect();
        assert_eq!(names, expected);
    }
}

#[test]
fn an_announced_graph_is_not_forgotten() {
    let db = explain(Kind::Catalog);
    let name = |text: &str| Name::new(text).unwrap();
    let entry = |owner: &str, incarnation| catalog::Entry {
        graph: name("a"),
        incarnation,
        owner: name(owner),
    };
    let unit = UnitId::graph(name("n"), name("a"));
    let announce = |owner, at| catalog::announce_graph(&db, &unit, owner, at).unwrap();
    let put = |owner, incarnation, announced_at| {
        catalog::put_graph(&db, "n", &entry(owner, incarnation), announced_at).unwrap();
    };
    let remove = |up_to, now| catalog::remove_graph(&db, "n", "a", up_to, now).unwrap();
    let listed = || catalog::graphs(&db, "n", "", 10).unwrap();
    announce("first", 1_000);
    put("first", 1_001, 1_000);
    // A repeated submission leaves no trace.
    announce("first", 1_500);
    put("first", 1_001, 1_500);
    // A submission of somebody else does not change the owner as long as it is not stored.
    announce("first", 1_600);
    announce("second", 2_000);
    assert_eq!(listed(), [entry("first", 1_001)]);
    // The end of an earlier submission does not hide the new one.
    put("first", 1_001, 1_600);
    // The first graph is deleted while the second submission is on its way.
    remove(1_001, 2_001);
    assert_eq!(listed(), []);
    put("second", 2_002, 2_000);
    remove(1_001, 2_003);
    assert_eq!(listed(), [entry("second", 2_002)]);
    remove(2_002, 2_004);
    assert_eq!(listed(), []);
    // A submission that was refused leaves an entry, which the sweep removes later.
    let is_entered = || !catalog::all(&db).unwrap().is_empty();
    announce("third", 3_000);
    remove(3_000, 3_001);
    assert!(is_entered());
    assert_eq!(listed(), []);
    remove(3_000, 3_000 + catalog::GRACE);
    assert!(!is_entered());
    // If the host stops before it enters a graph, the sweep does it.
    announce("fourth", 4_000);
    assert_eq!(listed(), []);
    catalog::set_check(&db, &unit, Some(4_001), 5_000).unwrap();
    assert_eq!(listed(), [entry("fourth", 4_001)]);
}
