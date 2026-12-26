//! The object of a pool.

use std::rc::Rc;

use futures_util::future::join_all;
use stepwell_core::pool::{Command, Event, Note, Pool, Rows};
use stepwell_core::{Millis, Name, UnitId, UnitKind};
use stepwell_host::observe::pool_note;
use stepwell_host::response::{self, Response as Answer};
use stepwell_host::{ApiError, Call, PoolCall, wire};
use worker::{DurableObject, Env, Request, Response, State, durable_object, wasm_bindgen};

use crate::call::{Message, call_unit, now};
use crate::observe::Workers;
use crate::unit::{Host, Hosted};

/// A pool.
#[durable_object]
pub struct PoolUnit(Rc<Host<Pool>>);

impl DurableObject for PoolUnit {
    fn new(state: State, env: Env) -> Self {
        Self(Host::new(state, env))
    }

    async fn fetch(&self, request: Request) -> worker::Result<Response> {
        self.0.on_fetch(request).await
    }

    async fn alarm(&self) -> worker::Result<Response> {
        self.0.on_alarm().await
    }
}

impl Hosted for Pool {
    const KIND: UnitKind = UnitKind::Pool;

    fn timer() -> Event {
        Event::Timer
    }

    async fn answer(
        host: &Rc<Host<Self>>,
        id: &UnitId,
        call: Call,
        _: Millis,
    ) -> Result<Answer, ApiError> {
        match call {
            Call::Pool(_, PoolCall::Event(event)) => {
                response::pool_reply(host.handle(id, event).await?, now())
            }
            Call::Pool(_, PoolCall::Read) => {
                let rows: Rows = host.read(stepwell_sqlite::read_pool)?.unwrap_or_default();
                let status = rows.status().ok_or_else(|| ApiError::not_found("pool"))?;
                Ok(response::pool(&status, now()))
            }
            _ => Err(ApiError::not_found("endpoint")),
        }
    }

    async fn receive(
        host: &Rc<Host<Self>>,
        namespace: Name,
        path: &str,
        body: &[u8],
    ) -> Result<Answer, ApiError> {
        let invalid = |error: wire::InvalidMessage| ApiError::invalid(error.to_string());
        let (pool, event) = match path {
            "report" => {
                let report = wire::decode_report(body).map_err(invalid)?;
                (report.pool.clone(), Event::Report(report))
            }
            "gone" => {
                let gone = wire::decode_gone(body).map_err(invalid)?;
                (gone.pool.clone(), Event::Gone(gone))
            }
            _ => return Err(ApiError::not_found("endpoint")),
        };
        host.handle(&UnitId::pool(namespace, pool), event).await?;
        Ok(Answer::empty(204))
    }

    async fn finish(
        host: Rc<Host<Self>>,
        id: UnitId,
        notes: Vec<Note>,
        commands: Vec<Command>,
        _: u32,
    ) {
        let observer = Workers::new(&host.env);
        for note in notes {
            pool_note(&observer, &id, &note);
        }
        drop(observer);
        let Ok(config) = host.config().cloned() else {
            return;
        };
        let calls = commands.into_iter().map(|Command::SendGrant(grant)| {
            let graph = grant.graph.unit();
            let message = Message::internal("grant", &graph.namespace, wire::encode_grant(&grant));
            let (host, config) = (&host, &config);
            // If this fails, the core sends the grant again later.
            async move {
                call_unit(&host.env, config, &graph, &message)
                    .await
                    .map(drop)
            }
        });
        join_all(calls).await;
    }
}
