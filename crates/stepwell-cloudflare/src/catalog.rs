//! The objects that know which graphs and pools exist.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use stepwell_core::{Millis, Name, UnitId, UnitKind};
use stepwell_host::ApiError;
use stepwell_host::response::Response as Answer;
use stepwell_protocol::{ErrorCode, GraphEntry};
use stepwell_sqlite::catalog::{self, Entry};
use stepwell_sqlite::schema::{self, Kind};
use worker::{DurableObject, Env, Request, Response, State, durable_object, wasm_bindgen};

use crate::call::{Message, call_unit, now, respond};
use crate::config::Config;
use crate::database::Database;
use crate::unit::Woken;

/// Units that one sweep wakes in one part of the catalog.
const SWEEP: u32 = 500;
/// Units that are woken at the same time.
const PARALLEL: usize = 20;

/// What is stored about a graph.
#[derive(Clone, Debug)]
pub struct Entered {
    /// 0 for a submission that is only announced.
    pub incarnation: Millis,
    /// When the submission was announced.
    pub announced_at: Millis,
    /// Nothing for a pool.
    pub owner: Option<Name>,
}

/// The body of a message to the catalog.
#[derive(Serialize, Deserialize)]
struct Body {
    pool: bool,
    namespace: String,
    name: String,
    incarnation: Millis,
    announced_at: Millis,
    owner: Option<String>,
}

/// The body of a query.
#[derive(Serialize, Deserialize)]
pub struct List {
    pub after: String,
    pub limit: u32,
}

pub fn encode(id: &UnitId, entered: &Entered) -> Vec<u8> {
    let body = Body {
        pool: id.kind == UnitKind::Pool,
        namespace: id.namespace.to_string(),
        name: id.name.to_string(),
        incarnation: entered.incarnation,
        announced_at: entered.announced_at,
        owner: entered.owner.as_ref().map(ToString::to_string),
    };
    serde_json::to_vec(&body).unwrap_or_default()
}

/// A part of the catalog.
#[durable_object]
pub struct CatalogUnit {
    state: State,
    env: Env,
    /// When units were entered in the last minutes. A sweep that was waiting for the answer of
    /// such a unit does not know what has changed.
    entered: RefCell<HashMap<UnitId, Millis>>,
}

fn failed(error: impl std::fmt::Display) -> ApiError {
    worker::console_error!("the catalog has failed: {error}");
    ApiError::new(
        ErrorCode::Internal,
        "storage has failed; the log contains the reason",
    )
}

impl DurableObject for CatalogUnit {
    fn new(state: State, env: Env) -> Self {
        let database = Database(state.storage().sql());
        let opened = state.storage().transaction_sync(|| {
            schema::open(&database, Kind::Catalog)
                .map_err(|error| worker::Error::RustError(error.to_string()))
        });
        if let Err(error) = opened {
            worker::console_error!("the catalog cannot be opened: {error}");
        }
        Self {
            state,
            env,
            entered: RefCell::default(),
        }
    }

    async fn fetch(&self, request: Request) -> worker::Result<Response> {
        respond(self.answer(request).await)
    }
}

impl CatalogUnit {
    async fn answer(&self, mut request: Request) -> Result<Answer, ApiError> {
        let database = Database(self.state.storage().sql());
        let namespace = request.headers().get(crate::call::NAMESPACE).ok().flatten();
        let namespace = namespace.unwrap_or_default();
        let bytes = request.bytes().await.map_err(failed)?;
        match request.path().as_str() {
            "/internal/enter" => {
                let body: Body = serde_json::from_slice(&bytes).map_err(failed)?;
                let name = |text: &str| Name::new(text).map_err(failed);
                let (namespace, unit) = (name(&body.namespace)?, name(&body.name)?);
                self.enter(if body.pool {
                    UnitId::pool(namespace, unit)
                } else {
                    UnitId::graph(namespace, unit)
                });
                if body.pool {
                    catalog::put_pool(&database, &body.namespace, &body.name, now())
                        .map_err(failed)?;
                } else if body.incarnation == 0 {
                    let unit = UnitId::graph(name(&body.namespace)?, name(&body.name)?);
                    let owner = body.owner.as_deref().unwrap_or_default();
                    catalog::announce_graph(&database, &unit, owner, body.announced_at)
                        .map_err(failed)?;
                } else {
                    let entry = Entry {
                        graph: name(&body.name)?,
                        incarnation: body.incarnation,
                        owner: name(body.owner.as_deref().unwrap_or_default())?,
                    };
                    catalog::put_graph(&database, &body.namespace, &entry, body.announced_at)
                        .map_err(failed)?;
                }
                Ok(Answer::empty(204))
            }
            "/internal/remove" => {
                let body: Body = serde_json::from_slice(&bytes).map_err(failed)?;
                let (namespace, name) = (&body.namespace, &body.name);
                catalog::remove_graph(&database, namespace, name, body.incarnation, now())
                    .map_err(failed)?;
                Ok(Answer::empty(204))
            }
            "/internal/hide" => {
                let body: Body = serde_json::from_slice(&bytes).map_err(failed)?;
                let (namespace, name) = (&body.namespace, &body.name);
                catalog::hide_graph(&database, namespace, name, body.incarnation)
                    .map_err(failed)?;
                Ok(Answer::empty(204))
            }
            "/internal/check" => {
                let body: Body = serde_json::from_slice(&bytes).map_err(failed)?;
                let name = |text: &str| Name::new(text).map_err(failed);
                let unit = UnitId::graph(name(&body.namespace)?, name(&body.name)?);
                self.enter(unit.clone());
                catalog::check_soon(&database, &unit, now()).map_err(failed)?;
                Ok(Answer::empty(204))
            }
            "/internal/graphs" => {
                let List { after, limit } = serde_json::from_slice(&bytes).map_err(failed)?;
                let entries =
                    catalog::graphs(&database, &namespace, &after, limit).map_err(failed)?;
                let entries: Vec<GraphEntry> = entries
                    .into_iter()
                    .map(|entry| GraphEntry {
                        graph: entry.graph.to_string(),
                        incarnation: entry.incarnation,
                        owner: entry.owner.to_string(),
                    })
                    .collect();
                Ok(Answer::json(200, &entries))
            }
            "/internal/pools" => {
                let List { after, limit } = serde_json::from_slice(&bytes).map_err(failed)?;
                let pools = catalog::pools(&database, &namespace, &after, limit).map_err(failed)?;
                let pools: Vec<String> = pools.iter().map(ToString::to_string).collect();
                Ok(Answer::json(200, &pools))
            }
            "/internal/sweep" => self.sweep(&database).await,
            _ => Err(ApiError::not_found("endpoint")),
        }
    }

    fn enter(&self, unit: UnitId) {
        self.entered.borrow_mut().insert(unit, now());
    }

    async fn sweep(&self, database: &Database) -> Result<Answer, ApiError> {
        let config: Rc<Config> = Config::get(&self.env).map_err(failed)?;
        let started = now();
        let is_recent = |_: &UnitId, at: &mut Millis| *at > started - catalog::GRACE;
        self.entered.borrow_mut().retain(is_recent);
        let due = catalog::due(database, started, SWEEP).map_err(failed)?;
        let count = due.len();
        let checks = due.into_iter().map(|(unit, _)| {
            let config = &config;
            async move {
                let message = Message::internal("wake", &unit.namespace, Vec::new());
                let answer = call_unit(&self.env, config, &unit, &message).await.ok();
                let woken = answer.and_then(|answer| serde_json::from_slice(&answer.body).ok());
                (unit, woken)
            }
        });
        let mut checks = futures_util::stream::iter(checks).buffer_unordered(PARALLEL);
        while let Some((unit, woken)) = checks.next().await {
            let woken: Option<Woken> = woken;
            let Some(woken) = woken else {
                // Others must not wait because of a unit that does not answer.
                let next = now() + catalog::GRACE;
                catalog::set_check(database, &unit, None, next).map_err(failed)?;
                continue;
            };
            if woken.exists || unit.kind == UnitKind::Pool {
                if let Some(incarnation) = woken.deleting {
                    catalog::hide_graph(database, &unit.namespace, &unit.name, incarnation)
                        .map_err(failed)?;
                }
                let mut next = catalog::next_check(now(), woken.wake_at);
                if self.entered.borrow().contains_key(&unit) {
                    // The unit may have changed after its answer, for example from settled to
                    // active, so it is checked soon. The request for this can have arrived here
                    // shortly before the sweep.
                    next = next.min(now() + catalog::GRACE);
                }
                catalog::set_check(database, &unit, woken.incarnation, next).map_err(failed)?;
            } else {
                // A graph that was submitted a moment ago may exist by now.
                let up_to = started - catalog::GRACE;
                catalog::remove_graph(database, &unit.namespace, &unit.name, up_to, started)
                    .map_err(failed)?;
            }
        }
        Ok(Answer::json(200, &count))
    }
}
