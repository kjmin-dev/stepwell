//! Turning replies and views of the core into responses of the protocol.

use serde::Serialize;
use stepwell_core::Name;
use stepwell_core::graph::{Code, DepRow, Event, Reject, Reply};
use stepwell_core::message::GraphRef;
use stepwell_core::model::{
    AttemptRow, AttemptState, Bytes, Condition, EventRow, GraphState, Millis, PoolState, TaskState,
};
use stepwell_core::pool::{self, Status};
use stepwell_core::view::{Page, Query, TaskDetail, TaskItem, View};
use stepwell_protocol as wire;
use stepwell_protocol::Json;

use crate::ApiError;

/// A successful response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    /// The HTTP status.
    pub status: u16,
    /// JSON, or nothing.
    pub body: Vec<u8>,
}

impl Response {
    /// A response without a body.
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            body: Vec::new(),
        }
    }

    /// A response with a JSON body.
    pub fn json<T: Serialize>(status: u16, value: &T) -> Self {
        let body = serde_json::to_vec(value).expect("types of the protocol fit into JSON");
        Self { status, body }
    }
}

/// Stored bytes were checked when they arrived, so this only fails for damaged data.
fn json(bytes: &Bytes) -> Json {
    let text = String::from_utf8_lossy(bytes).into_owned();
    Json::from_text(text).unwrap_or_default()
}

fn error(text: Option<&str>) -> Option<wire::TaskError> {
    serde_json::from_str(text?).ok()
}

const fn condition(on: Condition) -> wire::Condition {
    match on {
        Condition::Succeeded => wire::Condition::Succeeded,
        Condition::Settled => wire::Condition::Settled,
    }
}

const fn status(state: GraphState) -> wire::GraphStatus {
    match state {
        GraphState::Active => wire::GraphStatus::Active,
        GraphState::Settled => wire::GraphStatus::Settled,
        GraphState::Canceled => wire::GraphStatus::Canceled,
        GraphState::Deleting => wire::GraphStatus::Unknown,
    }
}

/// The response to an event of a graph.
///
/// # Errors
///
/// Returns the error of the protocol if the event was refused.
pub fn reply(graph: &Name, event: &EventKind, reply: Reply) -> Result<Response, ApiError> {
    Ok(match reply {
        Reply::Applied {
            incarnation,
            revision,
            replayed,
        } => {
            let created = *event == EventKind::Submit && !replayed;
            let body = wire::Applied {
                graph: graph.to_string(),
                incarnation,
                revision,
                replayed,
            };
            Response::json(if created { 201 } else { 200 }, &body)
        }
        Reply::State { .. } if *event == EventKind::Delete => Response::empty(202),
        Reply::State { state, revision } => {
            let state = status(state);
            Response::json(
                200,
                &wire::CanceledGraph {
                    graph: graph.to_string(),
                    state,
                    revision,
                },
            )
        }
        Reply::Done => Response::empty(204),
        Reply::Started(started) => Response::json(
            200,
            &wire::Started {
                generation: started.generation,
                payload: json(&started.payload),
                inputs: started.inputs,
                tries: started.tries,
                max_tries: started.max_tries,
                attempts: started.attempts,
                max_attempts: started.max_attempts,
                checkpoint: started.checkpoint.map(|save| wire::Checkpoint {
                    number: save.number,
                    value: json(&save.value),
                }),
                lease_ms: started.lease.lease_ms,
                heartbeat_ms: started.heartbeat_ms,
                remaining_ms: started.lease.remaining_ms,
            },
        ),
        Reply::Extended(lease) => {
            let (lease_ms, remaining_ms) = (lease.lease_ms, lease.remaining_ms);
            Response::json(
                200,
                &wire::Lease {
                    lease_ms,
                    remaining_ms,
                },
            )
        }
        Reply::Woken(woken) => Response::json(200, &wire::Woken { woken }),
        Reply::Completed(result) => {
            let reason = result.err().map(|reason| reason.as_str().to_owned());
            Response::json(
                200,
                &wire::Completed {
                    accepted: reason.is_none(),
                    reason,
                },
            )
        }
        Reply::Rejected(Reject {
            code: Code::NotFound,
            ..
        }) if *event == EventKind::Delete => Response::empty(204),
        Reply::Rejected(reject) => return Err(reject.into()),
    })
}

/// The kinds of events whose replies differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    /// A submission is answered with 201.
    Submit,
    /// A deletion has no body.
    Delete,
    /// Everything else.
    Other,
}

impl From<&Event> for EventKind {
    fn from(event: &Event) -> Self {
        match event {
            Event::Submit(_) => Self::Submit,
            Event::Delete => Self::Delete,
            _ => Self::Other,
        }
    }
}

fn counts(counts: &[u32; 9]) -> wire::TaskCounts {
    let count = |state: TaskState| counts[state as usize];
    wire::TaskCounts {
        blocked: count(TaskState::Blocked),
        ready: count(TaskState::Ready),
        granted: count(TaskState::Granted),
        running: count(TaskState::Running),
        retry_wait: count(TaskState::RetryWait),
        succeeded: count(TaskState::Succeeded),
        failed: count(TaskState::Failed),
        skipped: count(TaskState::Skipped),
        canceled: count(TaskState::Canceled),
    }
}

/// The state in the protocol.
pub fn task_state(state: TaskState) -> wire::TaskState {
    match state {
        TaskState::Blocked => wire::TaskState::Blocked,
        TaskState::Ready => wire::TaskState::Ready,
        TaskState::Granted => wire::TaskState::Granted,
        TaskState::Running => wire::TaskState::Running,
        TaskState::RetryWait => wire::TaskState::RetryWait,
        TaskState::Succeeded => wire::TaskState::Succeeded,
        TaskState::Failed => wire::TaskState::Failed,
        TaskState::Skipped => wire::TaskState::Skipped,
        TaskState::Canceled => wire::TaskState::Canceled,
    }
}

fn attempt_state(state: AttemptState) -> wire::AttemptState {
    match state {
        AttemptState::Granted => wire::AttemptState::Granted,
        AttemptState::Running => wire::AttemptState::Running,
        AttemptState::Succeeded => wire::AttemptState::Succeeded,
        AttemptState::Failed => wire::AttemptState::Failed,
        AttemptState::Lost => wire::AttemptState::Lost,
        AttemptState::Superseded => wire::AttemptState::Superseded,
        AttemptState::Waited => wire::AttemptState::Waited,
    }
}

fn task(item: &TaskItem) -> wire::TaskView {
    let task = &item.task;
    let succeeded = task.state == TaskState::Succeeded;
    wire::TaskView {
        key: task.task_key.to_string(),
        kind: task.kind.to_string(),
        pool: task.pool_id.to_string(),
        class: task.class,
        max_tries: task.max_tries,
        max_attempts: task.max_attempts,
        delay_ms: task.delay_ms,
        state: task_state(task.state),
        generation: task.generation,
        tries: task.tries,
        attempts: task.attempts,
        result: item.result.as_ref().filter(|_| succeeded).map(json),
        digest: task
            .result_digest
            .filter(|_| succeeded)
            .map(|digest| digest.to_text()),
        inputs_hash: task
            .result_hash
            .filter(|_| succeeded)
            .map(|hash| hash.to_text()),
        error: error(
            item.error
                .as_deref()
                .filter(|_| task.state == TaskState::Failed),
        ),
    }
}

fn attempt(row: &AttemptRow) -> wire::AttemptView {
    wire::AttemptView {
        attempt: row.attempt,
        generation: row.generation,
        state: attempt_state(row.state),
        executor: row.executor.as_ref().map(ToString::to_string),
        granted_at: row.granted_at,
        started_at: row.started_at,
        ended_at: row.ended_at,
        error_class: row.error_class.map(|class| class.as_str().to_owned()),
    }
}

fn detail(detail: &TaskDetail) -> wire::TaskDetail {
    let view = task(&detail.item);
    wire::TaskDetail {
        key: view.key,
        kind: view.kind,
        pool: view.pool,
        class: view.class,
        max_tries: view.max_tries,
        max_attempts: view.max_attempts,
        delay_ms: view.delay_ms,
        state: view.state,
        generation: view.generation,
        tries: view.tries,
        attempts: view.attempts,
        result: view.result,
        digest: view.digest,
        inputs_hash: view.inputs_hash,
        error: view.error,
        payload: json(&detail.payload),
        after: detail
            .deps
            .iter()
            .map(|dep| wire::Dependency {
                key: dep.key.to_string(),
                on: condition(dep.on),
            })
            .collect(),
        history: detail.history.iter().map(attempt).collect(),
    }
}

/// Appends a list of events.
fn write_events(out: &mut Vec<u8>, events: &[EventRow]) {
    out.push(b'[');
    for (index, event) in events.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        event.write_json(out);
    }
    out.push(b']');
}

/// The beginning of an object that names a graph. Names need no escaping.
fn graph_object(prefix: &str, graph: &Name, incarnation: Millis) -> Vec<u8> {
    let mut out = format!("{{{prefix}\"graph\":\"{graph}\",\"incarnation\":").into_bytes();
    out.extend_from_slice(incarnation.to_string().as_bytes());
    out.extend_from_slice(b",\"events\":");
    out
}

/// The body of a request to a sink.
pub fn push(graph: &GraphRef, events: &[EventRow]) -> Vec<u8> {
    let mut out = graph_object("\"v\":1,", &graph.id, graph.incarnation);
    write_events(&mut out, events);
    out.push(b'}');
    out
}

fn input(dep: &DepRow, result: Option<&Bytes>, message: Option<&str>) -> wire::Input {
    let succeeded = dep.state == TaskState::Succeeded;
    wire::Input {
        key: dep.key.to_string(),
        on: condition(dep.on),
        state: task_state(dep.state),
        result: result.filter(|_| succeeded).map(json),
        digest: dep
            .digest
            .filter(|_| succeeded)
            .map(|digest| digest.to_text()),
        error: error(message.filter(|_| dep.state == TaskState::Failed)),
    }
}

fn next<T>(page: &Page<T>, cursor: impl Fn(&T) -> String) -> Option<String> {
    page.items.last().filter(|_| page.has_more).map(cursor)
}

/// The response to a query.
///
/// # Errors
///
/// Returns the error of the protocol if the graph or the task does not exist, or if the attempt
/// may not read its inputs.
pub fn view(graph: &Name, query: &Query, view: &View) -> Result<Response, ApiError> {
    Ok(match view {
        View::Missing => {
            let what = if matches!(query, Query::Task(_)) {
                "graph or task"
            } else {
                "graph"
            };
            return Err(ApiError::not_found(what));
        }
        View::Refused(reject) => return Err(reject.clone().into()),
        View::Graph(row, numbers) => Response::json(
            200,
            &wire::GraphView {
                graph: graph.to_string(),
                incarnation: row.incarnation,
                owner: row.owner.to_string(),
                sink: row.sink.as_ref().map(ToString::to_string),
                state: status(row.state),
                revision: row.revision,
                created_at: row.created_at,
                settled_at: row.settled_at,
                retain_ms: row.retain_ms,
                tasks: counts(numbers),
                events: wire::EventCounts {
                    last_seq: row.last_seq(),
                    acked_seq: row.acked_seq,
                },
            },
        ),
        View::Tasks(page) => Response::json(
            200,
            &wire::TaskList {
                tasks: page.items.iter().map(task).collect(),
                next: next(page, |item| item.task.task_no.to_string()),
            },
        ),
        View::Task(found) => Response::json(200, &detail(found)),
        View::Events(row, events) => {
            let mut body = graph_object("", graph, row.incarnation);
            write_events(&mut body, events);
            body.extend_from_slice(b",\"last_seq\":");
            body.extend_from_slice(row.last_seq().to_string().as_bytes());
            body.push(b'}');
            Response { status: 200, body }
        }
        View::Inputs(page) => Response::json(
            200,
            &wire::Inputs {
                inputs: page
                    .items
                    .iter()
                    .map(|item| input(&item.dep, item.result.as_ref(), item.error.as_deref()))
                    .collect(),
                next: next(page, |item| item.dep.key.to_string()),
            },
        ),
    })
}

/// The response with the state of a pool.
pub fn pool(status: &Status, now: Millis) -> Response {
    let row = &status.pool;
    Response::json(
        200,
        &wire::PoolView {
            pool: row.pool_id.to_string(),
            route: row.route.to_string(),
            capacity: row.capacity,
            working: row.working,
            max_attempt_ms: row.max_attempt_ms,
            reserved: status
                .reserved
                .iter()
                .map(|(class, slots)| wire::Reserved {
                    class: *class,
                    slots: *slots,
                })
                .collect(),
            max_per_owner: row.max_per_owner,
            rate: status.rate(now).map(|(rate, used)| wire::RateView {
                slots: rate.slots,
                per_ms: rate.per_ms,
                used,
            }),
            state: match row.state {
                PoolState::Open => wire::PoolState::Open,
                PoolState::Tripped => wire::PoolState::Tripped,
                PoolState::Probing => wire::PoolState::Probing,
                PoolState::Stopped => wire::PoolState::Stopped,
            },
            // While probing, the same column holds the time of the next trials.
            resumes_in_ms: row
                .state_until
                .filter(|_| row.state == PoolState::Tripped)
                .map(|at| (at - now).max(0)),
            used: status.used,
            waiting: status.waiting.clone(),
            graphs: status.graphs,
            owners: status.owners,
        },
    )
}

/// The response to an event of a pool.
///
/// # Errors
///
/// Returns the error of the protocol if the pool does not exist or the settings are invalid.
pub fn pool_reply(reply: pool::Reply, now: Millis) -> Result<Response, ApiError> {
    match reply {
        pool::Reply::Status(status) => Ok(pool(&status, now)),
        pool::Reply::Done => Ok(Response::empty(204)),
        pool::Reply::NotFound => Err(ApiError::not_found("pool")),
        pool::Reply::Invalid(message) => Err(ApiError::invalid(message)),
    }
}

/// The response with a page of graphs. `limit` is the number that was asked for.
pub fn graphs(entries: Vec<wire::GraphEntry>, limit: u32) -> Response {
    let is_full = entries.len() >= limit as usize;
    let next = entries
        .last()
        .filter(|_| is_full)
        .map(|entry| entry.graph.clone());
    Response::json(
        200,
        &wire::GraphList {
            graphs: entries,
            next,
        },
    )
}

/// The response with a page of pools. `limit` is the number that was asked for.
pub fn pools(names: &[Name], limit: u32) -> Response {
    let is_full = names.len() >= limit as usize;
    let next = names.last().filter(|_| is_full).map(ToString::to_string);
    let pools = names.iter().map(ToString::to_string).collect();
    Response::json(200, &wire::PoolList { pools, next })
}

/// The response with information about the engine.
pub fn info(host: &str) -> Response {
    Response::json(
        200,
        &wire::Info {
            engine: env!("CARGO_PKG_VERSION").to_owned(),
            host: host.to_owned(),
            protocols: vec!["v1".to_owned()],
            features: vec!["pool_rate".into(), "task_delay".into()],
        },
    )
}

#[cfg(test)]
mod tests {
    use stepwell_core::memory::transact;
    use stepwell_core::{Context, UnitId};

    use super::*;

    #[test]
    fn only_a_tripped_pool_says_when_it_resumes() {
        let name = |text| Name::new(text).unwrap();
        let settings = pool::Settings {
            route: name("r"),
            capacity: 1,
            max_attempt_ms: 1_000,
            reserved: Vec::new(),
            max_per_owner: None,
            rate: None,
        };
        let mut rows = pool::Rows::default();
        let id = UnitId::pool(name("n"), name("p"));
        let configure = vec![pool::Event::Configure(settings)];
        transact::<pool::Pool, _>(&mut rows, id, configure, Context::new(0, 0, 1));
        let mut status = rows.status().unwrap();
        status.pool.state_until = Some(9_000);
        for (state, expected) in [
            (PoolState::Tripped, Some(8_000)),
            (PoolState::Probing, None),
        ] {
            status.pool.state = state;
            let body: wire::PoolView = serde_json::from_slice(&pool(&status, 1_000).body).unwrap();
            assert_eq!(body.resumes_in_ms, expected);
        }
    }
}
