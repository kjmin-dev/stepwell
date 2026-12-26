//! Runs the simulator on SQLite and compares every transaction with the storage in memory.

use std::collections::HashMap;

use rusqlite::Connection;
use stepwell_core::graph::{self, Graph};
use stepwell_core::memory::{Committed, GraphData, PoolData};
use stepwell_core::pool::{self, Pool};
use stepwell_core::view::{Query, View};
use stepwell_core::{Context, Unit, UnitId, UnitKind};
use stepwell_sim::{Config, Database, Shadow, compare_pages, run_on};
use stepwell_sqlite::schema::{self, Kind};
use stepwell_sqlite::{Stored, transact};

/// One database in memory for each unit.
#[derive(Default)]
struct Databases(HashMap<UnitId, Connection>);

impl Databases {
    fn get(&mut self, id: &UnitId) -> &mut Connection {
        self.0.entry(id.clone()).or_insert_with(|| {
            let db = Connection::open_in_memory().unwrap();
            let kind = match id.kind {
                UnitKind::Graph => Kind::Graph,
                UnitKind::Pool => Kind::Pool,
            };
            schema::open(&db, kind).unwrap();
            db
        })
    }

    fn run<U: Stored>(
        &mut self,
        id: &UnitId,
        events: Vec<<U as Unit>::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<U> {
        let db = self.get(id);
        if rollback {
            let transaction = db.transaction().unwrap();
            transact::<U, _>(&*transaction, id.clone(), events.clone(), context).unwrap();
            transaction.rollback().unwrap();
        }
        let transaction = db.transaction().unwrap();
        let committed = transact(&*transaction, id.clone(), events, context).unwrap();
        transaction.commit().unwrap();
        committed
    }
}

impl Database for Databases {
    fn graph(
        &mut self,
        id: &UnitId,
        events: Vec<graph::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Graph> {
        self.run(id, events, context, rollback)
    }

    fn pool(
        &mut self,
        id: &UnitId,
        events: Vec<pool::Event>,
        context: Context,
        rollback: bool,
    ) -> Committed<Pool> {
        self.run(id, events, context, rollback)
    }

    fn graph_data(&mut self, id: &UnitId) -> GraphData {
        stepwell_sqlite::dump_graph(self.get(id)).unwrap()
    }

    fn view(&mut self, id: &UnitId, query: &Query) -> View {
        let transaction = self.get(id).transaction().unwrap();
        stepwell_sqlite::view(&*transaction, query).unwrap()
    }

    fn pool_data(&mut self, id: &UnitId) -> PoolData {
        stepwell_sqlite::dump_pool(self.get(id)).unwrap()
    }
}

#[test]
fn sqlite_behaves_like_the_storage_in_memory() {
    let next = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= 400 {
                        break;
                    }
                    let config = Config::from_seed(seed).without_restore();
                    let mut store = Shadow::new(Databases::default());
                    if let Err(failure) = run_on(&config, &mut store) {
                        panic!("{failure}");
                    }
                }
            });
        }
    });
}

#[test]
fn pages_of_large_results_are_the_same_as_in_memory() {
    compare_pages(Databases::default());
}
