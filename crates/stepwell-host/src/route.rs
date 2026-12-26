//! Which endpoint a request belongs to.

use percent_encoding::percent_decode_str;
use stepwell_core::Name;
use stepwell_protocol::ErrorCode;

use crate::{ApiError, Scope};

/// An endpoint of the protocol with the names from its path.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs, reason = "docs/protocol.md explains every endpoint")]
pub enum Endpoint {
    Submit(Name),
    Amend(Name),
    Cancel(Name),
    Delete(Name),
    ReadGraph(Name),
    ListTasks(Name),
    ReadTask(Name, Name),
    Wake(Name, Name),
    ReadEvents(Name),
    AckEvents(Name),
    ListGraphs,
    Claim(Name),
    Start(Name),
    Inputs(Name),
    Heartbeat(Name),
    Complete(Name),
    PutPool(Name),
    ReadPool(Name),
    ListPools,
    StopPool(Name),
    ResumePool(Name),
    Info,
}

/// Builds an endpoint from the decoded names of its path.
type Build = fn(&mut dyn Iterator<Item = Name>) -> Option<Endpoint>;

/// All endpoints: method, path with `*` for a name, label for metrics, and constructor.
const TABLE: &[(&str, &str, &str, Build)] = &[
    ("PUT", "graphs/*", "submit", |n| {
        n.next().map(Endpoint::Submit)
    }),
    ("PATCH", "graphs/*", "amend", |n| {
        n.next().map(Endpoint::Amend)
    }),
    ("DELETE", "graphs/*", "delete", |n| {
        n.next().map(Endpoint::Delete)
    }),
    ("GET", "graphs/*", "read_graph", |n| {
        n.next().map(Endpoint::ReadGraph)
    }),
    ("POST", "graphs/*/cancel", "cancel", |n| {
        n.next().map(Endpoint::Cancel)
    }),
    ("GET", "graphs/*/tasks", "list_tasks", |n| {
        n.next().map(Endpoint::ListTasks)
    }),
    ("GET", "graphs/*/tasks/*", "read_task", |n| {
        n.next()
            .zip(n.next())
            .map(|(graph, task)| Endpoint::ReadTask(graph, task))
    }),
    ("POST", "graphs/*/tasks/*/wake", "wake", |n| {
        n.next()
            .zip(n.next())
            .map(|(graph, task)| Endpoint::Wake(graph, task))
    }),
    ("GET", "graphs/*/events", "read_events", |n| {
        n.next().map(Endpoint::ReadEvents)
    }),
    ("POST", "graphs/*/events/ack", "ack_events", |n| {
        n.next().map(Endpoint::AckEvents)
    }),
    ("GET", "graphs", "list_graphs", |_| {
        Some(Endpoint::ListGraphs)
    }),
    ("POST", "routes/*/claim", "claim", |n| {
        n.next().map(Endpoint::Claim)
    }),
    ("POST", "graphs/*/attempts/start", "start", |n| {
        n.next().map(Endpoint::Start)
    }),
    ("GET", "graphs/*/attempts/inputs", "inputs", |n| {
        n.next().map(Endpoint::Inputs)
    }),
    ("POST", "graphs/*/attempts/heartbeat", "heartbeat", |n| {
        n.next().map(Endpoint::Heartbeat)
    }),
    ("POST", "graphs/*/attempts/complete", "complete", |n| {
        n.next().map(Endpoint::Complete)
    }),
    ("PUT", "pools/*", "put_pool", |n| {
        n.next().map(Endpoint::PutPool)
    }),
    ("GET", "pools/*", "read_pool", |n| {
        n.next().map(Endpoint::ReadPool)
    }),
    ("GET", "pools", "list_pools", |_| Some(Endpoint::ListPools)),
    ("POST", "pools/*/stop", "stop_pool", |n| {
        n.next().map(Endpoint::StopPool)
    }),
    ("POST", "pools/*/resume", "resume_pool", |n| {
        n.next().map(Endpoint::ResumePool)
    }),
    ("GET", "info", "info", |_| Some(Endpoint::Info)),
];

fn matches(pattern: &str, parts: &[&str]) -> bool {
    let mut pattern = pattern.split('/');
    parts
        .iter()
        .all(|part| pattern.next().is_some_and(|p| p == "*" || p == *part))
        && pattern.next().is_none()
}

impl Endpoint {
    /// Finds the endpoint for a method and a path without the query. Also returns the label of
    /// the endpoint for metrics.
    ///
    /// # Errors
    ///
    /// Returns `not_found`, `method_not_allowed`, or `invalid_request` for an invalid name.
    pub fn parse(method: &str, path: &str) -> Result<(Self, &'static str), ApiError> {
        let missing = || ApiError::new(ErrorCode::NotFound, format!("there is no endpoint {path}"));
        let rest = path.strip_prefix("/v1/").ok_or_else(missing)?;
        let parts: Vec<&str> = rest.split('/').collect();
        let mut candidates = TABLE.iter().filter(|row| matches(row.1, &parts)).peekable();
        if candidates.peek().is_none() {
            return Err(missing());
        }
        let (_, pattern, label, build) =
            candidates.find(|row| row.0 == method).ok_or_else(|| {
                ApiError::new(
                    ErrorCode::MethodNotAllowed,
                    format!("{path} does not support {method}"),
                )
            })?;
        let mut names = Vec::new();
        for (part, _) in parts
            .iter()
            .zip(pattern.split('/'))
            .filter(|(_, p)| *p == "*")
        {
            let text = percent_decode_str(part).decode_utf8_lossy();
            let name = Name::new(&text).map_err(|error| {
                ApiError::invalid(format!("the name {part:?} in the path: {error}"))
            })?;
            names.push(name);
        }
        let endpoint = build(&mut names.into_iter()).ok_or_else(missing)?;
        Ok((endpoint, label))
    }

    /// Scopes that may use the endpoint. An empty list allows every scope.
    pub fn scopes(&self) -> &'static [Scope] {
        match self {
            Self::Submit(_)
            | Self::Amend(_)
            | Self::Cancel(_)
            | Self::Delete(_)
            | Self::AckEvents(_) => &[Scope::Client],
            Self::ReadGraph(_) | Self::ListTasks(_) | Self::ReadTask(..) | Self::ReadEvents(_) => {
                &[Scope::Client, Scope::Admin]
            }
            Self::Wake(..) => &[Scope::Client, Scope::Executor],
            Self::Claim(_)
            | Self::Start(_)
            | Self::Inputs(_)
            | Self::Heartbeat(_)
            | Self::Complete(_) => &[Scope::Executor],
            Self::ListGraphs
            | Self::PutPool(_)
            | Self::ReadPool(_)
            | Self::ListPools
            | Self::StopPool(_)
            | Self::ResumePool(_) => &[Scope::Admin],
            Self::Info => &[],
        }
    }

    /// Whether the request needs a JSON body.
    pub fn has_body(&self) -> bool {
        matches!(
            self,
            Self::Submit(_)
                | Self::Amend(_)
                | Self::AckEvents(_)
                | Self::Claim(_)
                | Self::Start(_)
                | Self::Heartbeat(_)
                | Self::Complete(_)
                | Self::PutPool(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(text: &str) -> Name {
        Name::new(text).unwrap()
    }

    #[test]
    fn names_in_a_path_are_decoded() {
        let (endpoint, label) =
            Endpoint::parse("GET", "/v1/graphs/book-9/tasks/page-1%2Frender").unwrap();
        assert_eq!(
            endpoint,
            Endpoint::ReadTask(name("book-9"), name("page-1/render"))
        );
        assert_eq!(label, "read_task");
    }

    #[test]
    fn every_row_of_the_table_can_be_reached() {
        for (method, pattern, label, _) in TABLE {
            let path = format!("/v1/{}", pattern.replace('*', "x"));
            let (_, found) = Endpoint::parse(method, &path).unwrap();
            assert_eq!(found, *label);
        }
    }

    #[test]
    fn unknown_paths_methods_and_names_are_told_apart() {
        let code = |method, path| Endpoint::parse(method, path).unwrap_err().code;
        for path in [
            "/",
            "/v1",
            "/v1/",
            "/v2/info",
            "/v1/graphs/a/b",
            "/v1/graphs/a/tasks/b/c",
        ] {
            assert_eq!(code("GET", path), ErrorCode::NotFound, "{path}");
        }
        assert_eq!(code("POST", "/v1/graphs/a"), ErrorCode::MethodNotAllowed);
        assert_eq!(code("GET", "/v1/graphs/a%20b"), ErrorCode::InvalidRequest);
        assert_eq!(code("GET", "/v1/graphs/"), ErrorCode::InvalidRequest);
    }
}
