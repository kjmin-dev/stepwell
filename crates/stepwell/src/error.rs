//! Errors of requests.

use std::fmt;

use stepwell_protocol::{ErrorCode, ErrorInfo};

use crate::TransportError;

/// A request has failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The engine refused the request.
    Api(ErrorInfo),
    /// The engine could not be reached, and repeating the request did not help.
    Transport(TransportError),
    /// The answer or a payload does not have the expected form.
    Decode(serde_json::Error),
    /// The address or the token of the engine is invalid.
    Configuration(String),
}

impl Error {
    /// The code, if the engine refused the request.
    pub fn code(&self) -> Option<&ErrorCode> {
        match self {
            Self::Api(info) => Some(&info.code),
            _ => None,
        }
    }

    /// Whether the engine refused the request with this code.
    pub fn is(&self, code: &ErrorCode) -> bool {
        self.code() == Some(code)
    }

    /// Whether the same request can succeed later.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Api(info) => info.retryable,
            Self::Transport(_) => true,
            Self::Decode(_) | Self::Configuration(_) => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api(info) => info.fmt(f),
            Self::Transport(error) => error.fmt(f),
            Self::Decode(error) => write!(f, "unexpected JSON: {error}"),
            Self::Configuration(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Api(_) | Self::Configuration(_) => None,
            Self::Transport(error) => Some(error),
            Self::Decode(error) => Some(error),
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Decode(error)
    }
}
