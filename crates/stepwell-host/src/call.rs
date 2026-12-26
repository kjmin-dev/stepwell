//! Turning requests into events and queries of the core.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use stepwell_core::constants::{
    DEFAULT_ATTEMPTS, DEFAULT_RETAIN, DEFAULT_TRIES, MAX_CHECKPOINT, MAX_PAYLOAD, MAX_POOLS,
    MAX_RETRY_AFTER,
};
use stepwell_core::graph::{
    Amendment, Caller, Dependency, Event, Known, Report, Save, Submission, TaskSpec,
};
use stepwell_core::hash::Hash;
use stepwell_core::model::{Bytes, Condition, Millis, Outcome, TaskState};
use stepwell_core::pool::{self, Settings};
use stepwell_core::token::Subject;
use stepwell_core::view::Query;
use stepwell_core::{Name, UnitId};
use stepwell_protocol as wire;
use stepwell_protocol::ErrorCode;

use crate::{ApiError, Endpoint, Keys, MAX_WAIT_MS};

/// What a pool is asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PoolCall {
    /// Run an event and return the pool.
    Event(pool::Event),
    /// Return the pool.
    Read,
}

/// The unit that a call belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    /// A graph or a pool.
    Unit(UnitId),
    /// The catalog, a route, or the host itself.
    Host,
}

/// A checked request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    /// Run an event of a graph.
    Graph {
        /// ID of the graph.
        graph: Name,
        /// The event.
        event: Event,
        /// Pools that have to exist.
        pools: BTreeSet<Name>,
    },
    /// Read a graph.
    Read {
        /// ID of the graph.
        graph: Name,
        /// The query.
        query: Query,
        /// How long to wait for the first event.
        wait_ms: Millis,
    },
    /// Use a pool.
    Pool(Name, PoolCall),
    /// List graphs.
    ListGraphs {
        /// Only graphs with a later ID.
        after: String,
        /// Highest number of graphs.
        limit: u32,
    },
    /// List pools.
    ListPools {
        /// Only pools with a later name.
        after: String,
        /// Highest number of pools.
        limit: u32,
    },
    /// Claim attempts.
    Claim {
        /// The route.
        route: Name,
        /// Highest number of attempts.
        limit: u32,
        /// How long to wait for the first attempt.
        wait_ms: Millis,
    },
    /// Describe the engine.
    Info,
}

/// Decodes a body.
fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, ApiError> {
    serde_json::from_slice(body).map_err(|error| {
        let message = error.to_string();
        let code = if message.starts_with("unknown field") {
            ErrorCode::UnknownField
        } else {
            ErrorCode::InvalidRequest
        };
        ApiError::new(code, format!("the body is invalid: {message}"))
    })
}

fn name(field: impl std::fmt::Display, text: &str) -> Result<Name, ApiError> {
    Name::new(text).map_err(|error| ApiError::invalid(format!("{field}: {error}")))
}

fn names(field: &str, list: &[String]) -> Result<Vec<Name>, ApiError> {
    list.iter()
        .enumerate()
        .map(|(index, text)| name(format_args!("{field}[{index}]"), text))
        .collect()
}

fn too_large(field: impl std::fmt::Display, size: usize) -> ApiError {
    ApiError::new(
        ErrorCode::TooLarge,
        format!("{field} has {size} bytes; the limit is {MAX_PAYLOAD}"),
    )
}

fn tasks(field: &str, list: Vec<wire::TaskDefinition>) -> Result<Vec<TaskSpec>, ApiError> {
    list.into_iter()
        .enumerate()
        .map(|(index, task)| {
            let at = |part: &str| format!("{field}[{index}].{part}");
            let payload = task.payload.get();
            if payload.len() > MAX_PAYLOAD {
                return Err(too_large(at("payload"), payload.len()));
            }
            let mut after = Vec::with_capacity(task.after.len());
            for (index, dependency) in task.after.iter().enumerate() {
                let field = |part: &str| at(&format!("after[{index}].{part}"));
                let on = match dependency.on {
                    wire::Condition::Succeeded => Condition::Succeeded,
                    wire::Condition::Settled => Condition::Settled,
                    _ => {
                        let text = format!("{}: has to be succeeded or settled", field("on"));
                        return Err(ApiError::invalid(text));
                    }
                };
                let key = name(field("key"), &dependency.key)?;
                after.push(Dependency { key, on });
            }
            let max_tries = task.max_tries.unwrap_or(DEFAULT_TRIES);
            let known = task.known.map(|known| self::known(&at("known"), &known));
            Ok(TaskSpec {
                key: name(at("key"), &task.key)?,
                kind: name(at("kind"), &task.kind)?,
                pool: name(at("pool"), &task.pool)?,
                class: task.class,
                max_tries,
                max_attempts: task.max_attempts.unwrap_or(DEFAULT_ATTEMPTS.max(max_tries)),
                delay_ms: task.delay_ms.filter(|delay| *delay != 0),
                after,
                payload: Bytes::from(payload.as_bytes()),
                known: known.transpose()?,
            })
        })
        .collect()
}

fn hash(field: impl std::fmt::Display, text: &str) -> Result<Hash, ApiError> {
    Hash::from_text(text).ok_or_else(|| {
        let form = "sha256: and 64 lowercase hexadecimal digits";
        ApiError::invalid(format!("{field} has to be {form}"))
    })
}

fn known(field: &str, known: &wire::KnownResult) -> Result<Known, ApiError> {
    let result = known.result.get().as_bytes();
    if result.len() > MAX_PAYLOAD {
        return Err(too_large(format_args!("{field}.result"), result.len()));
    }
    Ok(Known {
        result: Bytes::from(result),
        digest: hash(format_args!("{field}.digest"), &known.digest)?,
        inputs: hash(format_args!("{field}.inputs_hash"), &known.inputs_hash)?,
    })
}

/// The pools that have to exist. The host asks each of them, so there must not be too many.
fn pools_of(tasks: &[TaskSpec]) -> Result<BTreeSet<Name>, ApiError> {
    let pools: BTreeSet<Name> = tasks.iter().map(|task| task.pool.clone()).collect();
    if pools.len() > MAX_POOLS {
        let count = pools.len();
        return Err(ApiError::new(
            ErrorCode::InvalidGraph,
            format!("the graph would have {count} different pools; the limit is {MAX_POOLS}"),
        ));
    }
    Ok(pools)
}

/// The parameters of a query string. Every parameter has to be read once.
struct Parameters(Vec<(String, String)>);

impl Parameters {
    fn new(query: Option<&str>) -> Self {
        let pairs = form_urlencoded::parse(query.unwrap_or_default().as_bytes());
        Self(pairs.into_owned().collect())
    }

    fn take(&mut self, key: &str) -> Option<String> {
        let at = self.0.iter().position(|(name, _)| name == key)?;
        Some(self.0.swap_remove(at).1)
    }

    fn number(&mut self, key: &str) -> Result<Option<i64>, ApiError> {
        self.take(key)
            .map(|text| {
                text.parse()
                    .map_err(|_| ApiError::invalid(format!("{key} is not a number")))
            })
            .transpose()
    }

    fn limit(&mut self) -> Result<u32, ApiError> {
        check_limit(self.number("limit")?, 100, 500)
    }

    fn finish(self) -> Result<(), ApiError> {
        match self.0.first() {
            None => Ok(()),
            Some((key, _)) => Err(ApiError::new(
                ErrorCode::UnknownField,
                format!("the parameter {key:?} is unknown or repeated"),
            )),
        }
    }
}

fn check_limit(value: Option<i64>, default: u32, highest: u32) -> Result<u32, ApiError> {
    let Some(value) = value else {
        return Ok(default);
    };
    u32::try_from(value)
        .ok()
        .filter(|value| (1..=highest).contains(value))
        .ok_or_else(|| ApiError::invalid(format!("limit has to be between 1 and {highest}")))
}

fn check_wait(value: Option<i64>) -> Result<Millis, ApiError> {
    let value = value.unwrap_or(0);
    if (0..=MAX_WAIT_MS).contains(&value) {
        Ok(value)
    } else {
        Err(ApiError::invalid(format!(
            "wait_ms has to be between 0 and {MAX_WAIT_MS}"
        )))
    }
}

/// The attempt that an executor refers to, before its token is verified.
struct Claimed<'a> {
    task: &'a str,
    attempt: u32,
    executor: &'a str,
    token: &'a str,
}

fn caller(
    keys: &Keys,
    namespace: &Name,
    graph: &Name,
    claimed: &Claimed<'_>,
) -> Result<Caller, ApiError> {
    let task = name("task", claimed.task)?;
    let subject = Subject {
        namespace,
        graph,
        task: &task,
        attempt: claimed.attempt,
    };
    let incarnation = keys.verify(&subject, claimed.token)?;
    let executor = name("executor", claimed.executor)?;
    Ok(Caller {
        incarnation,
        task,
        attempt: claimed.attempt,
        executor,
    })
}

fn report(outcome: wire::Outcome) -> Result<Report, ApiError> {
    match outcome {
        wire::Outcome::Succeeded(succeeded) => {
            let result = succeeded.result.get();
            if result.len() > MAX_PAYLOAD {
                return Err(too_large("the result", result.len()));
            }
            let digest = succeeded.digest.map(|text| hash("digest", &text));
            Ok(Report::Succeeded {
                result: Bytes::from(result.as_bytes()),
                digest: digest.transpose()?,
            })
        }
        wire::Outcome::Waiting(waiting) => {
            let check_after_ms = waiting.check_after_ms;
            if check_after_ms < 0 {
                return Err(ApiError::invalid("check_after_ms must not be negative"));
            }
            Ok(Report::Waiting { check_after_ms })
        }
        wire::Outcome::Failed(failed) => {
            let class = Outcome::from_name(&failed.class).filter(|class| {
                !matches!(class, Outcome::Succeeded | Outcome::Lost | Outcome::Unused)
            });
            let class = class.ok_or_else(|| {
                ApiError::invalid(
                    "class has to be transient, throttled, unavailable, permanent, operator, \
                     interrupted, or timeout",
                )
            })?;
            let retry_after_ms = failed.retry_after_ms.unwrap_or(0);
            if retry_after_ms < 0 {
                return Err(ApiError::invalid("retry_after_ms must not be negative"));
            }
            Ok(Report::Failed {
                class,
                message: Arc::from(failed.message),
                retry_after_ms: retry_after_ms.min(MAX_RETRY_AFTER),
            })
        }
    }
}

fn checkpoint(checkpoint: &wire::Checkpoint) -> Result<Save, ApiError> {
    let value = checkpoint.value.get();
    if value.len() > MAX_CHECKPOINT {
        return Err(ApiError::new(
            ErrorCode::TooLarge,
            format!(
                "the checkpoint has {} bytes; the limit is {MAX_CHECKPOINT}",
                value.len()
            ),
        ));
    }
    let numbers = 1..=i32::MAX.unsigned_abs();
    if !numbers.contains(&checkpoint.number) {
        return Err(ApiError::invalid(
            "the number of a checkpoint has to be between 1 and 2147483647",
        ));
    }
    Ok(Save {
        number: checkpoint.number,
        value: Bytes::from(value.as_bytes()),
    })
}

impl Call {
    /// Checks a request.
    ///
    /// # Errors
    ///
    /// Returns an error of the protocol if a value or the run token is invalid.
    pub fn new(
        endpoint: Endpoint,
        namespace: &Name,
        query: Option<&str>,
        run_token: Option<&str>,
        body: &[u8],
        now: Millis,
        keys: &Keys,
    ) -> Result<Self, ApiError> {
        let mut parameters = Parameters::new(query);
        let call = Self::build(
            endpoint,
            namespace,
            &mut parameters,
            run_token,
            body,
            now,
            keys,
        )?;
        parameters.finish()?;
        Ok(call)
    }

    #[allow(clippy::too_many_lines, reason = "one arm for each endpoint")]
    fn build(
        endpoint: Endpoint,
        namespace: &Name,
        parameters: &mut Parameters,
        run_token: Option<&str>,
        body: &[u8],
        now: Millis,
        keys: &Keys,
    ) -> Result<Self, ApiError> {
        let event = |graph, event| Self::Graph {
            graph,
            event,
            pools: BTreeSet::new(),
        };
        let read = |graph, query| Self::Read {
            graph,
            query,
            wait_ms: 0,
        };
        Ok(match endpoint {
            Endpoint::Submit(graph) => {
                let request: wire::Submission = decode(body)?;
                let tasks = tasks("tasks", request.tasks)?;
                let pools = pools_of(&tasks)?;
                let sink = request
                    .sink
                    .as_deref()
                    .map(|sink| name("sink", sink))
                    .transpose()?;
                let event = Event::Submit(Submission {
                    owner: name("owner", &request.owner)?,
                    sink,
                    retain_ms: request.retain_ms.unwrap_or(DEFAULT_RETAIN),
                    tasks,
                });
                Self::Graph {
                    graph,
                    event,
                    pools,
                }
            }
            Endpoint::Amend(graph) => {
                let request: wire::Amendment = decode(body)?;
                let put = tasks("put", request.put)?;
                let pools = pools_of(&put)?;
                let event = Event::Amend(Amendment {
                    base_revision: request.base_revision,
                    put,
                    remove: names("remove", &request.remove)?,
                    rerun: names("rerun", &request.rerun)?,
                });
                Self::Graph {
                    graph,
                    event,
                    pools,
                }
            }
            Endpoint::Cancel(graph) => event(graph, Event::Cancel),
            Endpoint::Wake(graph, task) => event(graph, Event::Wake(task)),
            Endpoint::Delete(graph) => event(graph, Event::Delete),
            Endpoint::ReadGraph(graph) => read(graph, Query::Graph),
            Endpoint::ListTasks(graph) => {
                let state = parameters.take("state").map(|text| {
                    TaskState::from_name(&text)
                        .ok_or_else(|| ApiError::invalid(format!("the state {text:?} is unknown")))
                });
                let after = parameters.take("cursor").map(|text| {
                    text.parse()
                        .map_err(|_| ApiError::invalid("the cursor is invalid"))
                });
                let (state, after) = (state.transpose()?, after.transpose()?.unwrap_or(0));
                read(
                    graph,
                    Query::Tasks {
                        state,
                        after,
                        limit: parameters.limit()?,
                    },
                )
            }
            Endpoint::ReadTask(graph, task) => read(graph, Query::Task(task)),
            Endpoint::ReadEvents(graph) => {
                let after = parameters.number("after")?.unwrap_or(0);
                let query = Query::Events {
                    after,
                    limit: parameters.limit()?,
                };
                Self::Read {
                    graph,
                    query,
                    wait_ms: check_wait(parameters.number("wait_ms")?)?,
                }
            }
            Endpoint::AckEvents(graph) => {
                let request: wire::Acknowledgment = decode(body)?;
                let ack = Event::Ack {
                    incarnation: request.incarnation,
                    seq: request.seq,
                };
                event(graph, ack)
            }
            Endpoint::ListGraphs => Self::ListGraphs {
                after: parameters.take("cursor").unwrap_or_default(),
                limit: parameters.limit()?,
            },
            Endpoint::ListPools => Self::ListPools {
                after: parameters.take("cursor").unwrap_or_default(),
                limit: parameters.limit()?,
            },
            Endpoint::Claim(route) => {
                let request: wire::Claim = decode(body)?;
                Self::Claim {
                    route,
                    limit: check_limit(request.limit.map(i64::from), 1, 100)?,
                    wait_ms: check_wait(request.wait_ms)?,
                }
            }
            Endpoint::Start(graph) => {
                let request: wire::AttemptRequest = decode(body)?;
                let caller = caller(keys, namespace, &graph, &Claimed::from(&request))?;
                event(graph, Event::Start(caller))
            }
            Endpoint::Heartbeat(graph) => {
                let request: wire::Heartbeat = decode(body)?;
                let claimed = Claimed {
                    task: &request.task,
                    attempt: request.attempt,
                    executor: &request.executor,
                    token: &request.token,
                };
                let caller = caller(keys, namespace, &graph, &claimed)?;
                let save = request.checkpoint.as_ref().map(checkpoint).transpose()?;
                event(graph, Event::Heartbeat(caller, save))
            }
            Endpoint::Complete(graph) => {
                let request: wire::Complete = decode(body)?;
                let claimed = Claimed {
                    task: &request.task,
                    attempt: request.attempt,
                    executor: &request.executor,
                    token: &request.token,
                };
                let caller = caller(keys, namespace, &graph, &claimed)?;
                event(graph, Event::Complete(caller, report(request.outcome)?))
            }
            Endpoint::Inputs(graph) => {
                let token = run_token.ok_or_else(|| {
                    ApiError::new(
                        ErrorCode::Unauthenticated,
                        "the header Stepwell-Run-Token is missing",
                    )
                })?;
                let mut text = |key: &str| {
                    parameters
                        .take(key)
                        .ok_or_else(|| ApiError::invalid(format!("the parameter {key} is missing")))
                };
                let (task, attempt, executor) =
                    (text("task")?, text("attempt")?, text("executor")?);
                let attempt = attempt
                    .parse()
                    .map_err(|_| ApiError::invalid("attempt is not a number"))?;
                let claimed = Claimed {
                    task: &task,
                    attempt,
                    executor: &executor,
                    token,
                };
                let caller = caller(keys, namespace, &graph, &claimed)?;
                let after = parameters.take("cursor").map(|text| name("cursor", &text));
                let after = after.transpose()?;
                read(
                    graph,
                    Query::Inputs {
                        caller,
                        after,
                        limit: parameters.limit()?,
                        now,
                    },
                )
            }
            Endpoint::PutPool(pool) => {
                let request: wire::PoolSettings = decode(body)?;
                let settings = Settings {
                    route: name("route", &request.route)?,
                    capacity: request.capacity,
                    max_attempt_ms: request.max_attempt_ms,
                    reserved: request
                        .reserved
                        .iter()
                        .map(|r| (r.class, r.slots))
                        .collect(),
                    max_per_owner: request.max_per_owner,
                    rate: request.rate.map(|rate| pool::Rate {
                        slots: rate.slots,
                        per_ms: rate.per_ms,
                    }),
                };
                settings.check().map_err(ApiError::invalid)?;
                Self::Pool(pool, PoolCall::Event(pool::Event::Configure(settings)))
            }
            Endpoint::ReadPool(pool) => Self::Pool(pool, PoolCall::Read),
            Endpoint::StopPool(pool) => Self::Pool(pool, PoolCall::Event(pool::Event::Stop)),
            Endpoint::ResumePool(pool) => Self::Pool(pool, PoolCall::Event(pool::Event::Resume)),
            Endpoint::Info => Self::Info,
        })
    }

    /// The unit that handles the call.
    pub fn target(&self, namespace: &Name) -> Target {
        match self {
            Self::Graph { graph, .. } | Self::Read { graph, .. } => {
                Target::Unit(UnitId::graph(namespace.clone(), graph.clone()))
            }
            Self::Pool(pool, _) => Target::Unit(UnitId::pool(namespace.clone(), pool.clone())),
            Self::ListGraphs { .. } | Self::ListPools { .. } | Self::Claim { .. } | Self::Info => {
                Target::Host
            }
        }
    }
}

impl<'a> From<&'a wire::AttemptRequest> for Claimed<'a> {
    fn from(request: &'a wire::AttemptRequest) -> Self {
        Self {
            task: &request.task,
            attempt: request.attempt,
            executor: &request.executor,
            token: &request.token,
        }
    }
}
