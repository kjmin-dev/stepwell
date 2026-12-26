//! Errors.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::Json;

macro_rules! error_codes {
    ($($(#[$doc:meta])* $variant:ident = $text:literal, $status:literal, $retry:literal;)+) => {
        /// Machine-readable reason of an error.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum ErrorCode {
            $($(#[$doc])* $variant,)+
            /// A code that this version does not know.
            Other(String),
        }

        impl ErrorCode {
            /// All codes that this version knows.
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            /// The code as text.
            pub fn as_str(&self) -> &str {
                match self { $(Self::$variant => $text,)+ Self::Other(text) => text }
            }

            /// The HTTP status that the engine uses for this code.
            pub fn status(&self) -> u16 {
                match self { $(Self::$variant => $status,)+ Self::Other(_) => 500 }
            }

            /// Whether the same request can succeed later.
            pub fn is_retryable(&self) -> bool {
                match self { $(Self::$variant => $retry,)+ Self::Other(_) => false }
            }
        }

        impl From<&str> for ErrorCode {
            fn from(text: &str) -> Self {
                match text { $($text => Self::$variant,)+ _ => Self::Other(text.to_owned()) }
            }
        }
    };
}

error_codes! {
    /// The request is malformed or a value is out of range.
    InvalidRequest = "invalid_request", 400, false;
    /// The body has a field that this release does not know.
    UnknownField = "unknown_field", 400, false;
    /// The API token or run token is missing or invalid.
    Unauthenticated = "unauthenticated", 401, false;
    /// The API token has the wrong scope.
    Forbidden = "forbidden", 403, false;
    /// The graph, task, pool or endpoint does not exist.
    NotFound = "not_found", 404, false;
    /// The endpoint exists for another method.
    MethodNotAllowed = "method_not_allowed", 405, false;
    /// The request did not arrive in time.
    RequestTimeout = "request_timeout", 408, true;
    /// Another graph with this ID exists.
    GraphExists = "graph_exists", 409, false;
    /// The graph has another revision.
    RevisionConflict = "revision_conflict", 409, false;
    /// The graph started over.
    IncarnationChanged = "incarnation_changed", 409, false;
    /// The graph has to be canceled before it can be deleted.
    GraphActive = "graph_active", 409, false;
    /// A canceled graph cannot be amended.
    GraphCanceled = "graph_canceled", 409, false;
    /// The previous graph with this ID is being deleted.
    GraphDeleting = "graph_deleting", 409, true;
    /// Another executor started the attempt.
    AlreadyStarted = "already_started", 409, false;
    /// This executor did not start the attempt.
    NotStarted = "not_started", 409, false;
    /// The attempt has ended or was superseded.
    AttemptOver = "attempt_over", 410, false;
    /// A body, payload or result is too large.
    TooLarge = "too_large", 413, false;
    /// The resulting graph is invalid.
    InvalidGraph = "invalid_graph", 422, false;
    /// The pool is not configured.
    UnknownPool = "unknown_pool", 422, false;
    /// The sink is not configured.
    UnknownSink = "unknown_sink", 422, false;
    /// The route is not configured.
    UnknownRoute = "unknown_route", 422, false;
    /// An error in the engine.
    Internal = "internal", 500, true;
    /// Too many requests.
    Overloaded = "overloaded", 503, true;
    /// The server is stopping.
    ShuttingDown = "shutting_down", 503, true;
    /// The data was written by a newer engine.
    EngineOutdated = "engine_outdated", 503, true;
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for ErrorCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ErrorCode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(|text| Self::from(text.as_str()))
    }
}

/// Body of every response with an error status.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct ErrorBody {
    /// The error.
    pub error: ErrorInfo,
}

/// An error.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(feature = "engine"), non_exhaustive)]
pub struct ErrorInfo {
    /// Machine-readable reason.
    pub code: ErrorCode,
    /// Text for people. It can change in every release.
    pub message: String,
    /// Whether the same request can succeed later.
    pub retryable: bool,
    /// More information that depends on the code, for example `{"revision": 8}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Json>,
}

impl ErrorInfo {
    /// An error without details.
    pub fn new(code: ErrorCode, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code,
            message: message.into(),
            retryable,
            details: None,
        }
    }
}

impl fmt::Display for ErrorInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ErrorInfo {}
