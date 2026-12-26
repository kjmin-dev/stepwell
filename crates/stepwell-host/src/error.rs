//! Errors in the form of the protocol.

use stepwell_core::graph::{Code, Detail, Reject};
use stepwell_protocol::{ErrorBody, ErrorCode, ErrorInfo, Json};

/// An error that is sent to the caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiError {
    /// Machine-readable reason. It decides about the status.
    pub code: ErrorCode,
    /// Text for people. It must not contain credentials.
    pub message: String,
    /// More information that depends on the code.
    pub details: Option<Json>,
}

impl ApiError {
    /// An error without details.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    /// The request is malformed or a value is out of range.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// Something does not exist.
    pub fn not_found(what: &str) -> Self {
        Self::new(ErrorCode::NotFound, format!("the {what} does not exist"))
    }

    /// Adds machine-readable details.
    #[must_use]
    pub fn with_details<T: serde::Serialize>(mut self, details: &T) -> Self {
        self.details = Json::new(details).ok();
        self
    }

    /// The HTTP status.
    pub fn status(&self) -> u16 {
        self.code.status()
    }

    /// The body of the response.
    pub fn body(&self) -> Vec<u8> {
        let body = ErrorBody {
            error: ErrorInfo {
                code: self.code.clone(),
                message: self.message.clone(),
                retryable: self.code.is_retryable(),
                details: self.details.clone(),
            },
        };
        serde_json::to_vec(&body).expect("an error can be represented in JSON")
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ApiError {}

impl From<Reject> for ApiError {
    fn from(reject: Reject) -> Self {
        let code = match reject.code {
            Code::InvalidRequest => ErrorCode::InvalidRequest,
            Code::NotFound => ErrorCode::NotFound,
            Code::GraphExists => ErrorCode::GraphExists,
            Code::RevisionConflict => ErrorCode::RevisionConflict,
            Code::IncarnationChanged => ErrorCode::IncarnationChanged,
            Code::GraphActive => ErrorCode::GraphActive,
            Code::GraphCanceled => ErrorCode::GraphCanceled,
            Code::GraphDeleting => ErrorCode::GraphDeleting,
            Code::AlreadyStarted => ErrorCode::AlreadyStarted,
            Code::NotStarted => ErrorCode::NotStarted,
            Code::AttemptOver => ErrorCode::AttemptOver,
            Code::TooLarge => ErrorCode::TooLarge,
            Code::InvalidGraph => ErrorCode::InvalidGraph,
        };
        let error = Self::new(code, reject.message);
        match reject.detail {
            Detail::Revision(revision) => {
                error.with_details(&serde_json::json!({ "revision": revision }))
            }
            Detail::Tasks(tasks) if !tasks.is_empty() => {
                let tasks: Vec<&str> = tasks.iter().map(stepwell_core::Name::as_str).collect();
                error.with_details(&serde_json::json!({ "tasks": tasks }))
            }
            Detail::Tasks(_) | Detail::None => error,
        }
    }
}
