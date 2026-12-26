//! How requests reach the engine.

use std::fmt;
use std::time::Duration;

#[cfg(not(target_arch = "wasm32"))]
mod bounds {
    /// `Send`, except on WebAssembly, where everything runs in one thread.
    pub trait MaybeSend: Send {}
    impl<T: Send + ?Sized> MaybeSend for T {}
    /// `Sync`, except on WebAssembly, where everything runs in one thread.
    pub trait MaybeSync: Sync {}
    impl<T: Sync + ?Sized> MaybeSync for T {}
}

#[cfg(target_arch = "wasm32")]
mod bounds {
    /// `Send`, except on WebAssembly, where everything runs in one thread.
    pub trait MaybeSend {}
    impl<T: ?Sized> MaybeSend for T {}
    /// `Sync`, except on WebAssembly, where everything runs in one thread.
    pub trait MaybeSync {}
    impl<T: ?Sized> MaybeSync for T {}
}

pub use bounds::{MaybeSend, MaybeSync};

/// A request to the engine.
#[derive(Clone)]
#[non_exhaustive]
pub struct Request {
    /// The HTTP method.
    pub method: &'static str,
    /// Path and query, starting with `/v1/`.
    pub path: String,
    /// Headers in lower case.
    pub headers: Vec<(&'static str, String)>,
    /// The JSON body, or nothing.
    pub body: Vec<u8>,
    /// Time after which the request has failed.
    pub timeout: Duration,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The headers contain credentials.
        write!(f, "{} {}", self.method, self.path)
    }
}

/// The answer of the engine.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Response {
    /// The HTTP status.
    pub status: u16,
    /// Value of the header `Retry-After` in seconds.
    pub retry_after: Option<u64>,
    /// The body.
    pub body: Vec<u8>,
}

impl Response {
    /// An answer without a `Retry-After`.
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            retry_after: None,
            body: body.into(),
        }
    }
}

/// The engine could not be reached, or the connection broke before the answer arrived.
#[derive(Debug)]
pub struct TransportError(Box<dyn std::error::Error + Send + Sync>);

impl TransportError {
    /// Wraps the error of an HTTP client.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(error.into())
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the engine cannot be reached: {}", self.0)?;
        let mut source = self.0.source();
        while let Some(error) = source {
            write!(f, ": {error}")?;
            source = error.source();
        }
        Ok(())
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.0)
    }
}

/// Sends requests and measures time. [`Client`](crate::Client) repeats failed requests, so a
/// transport sends each one only once.
pub trait Transport: MaybeSend + MaybeSync + 'static {
    /// Sends a request.
    fn send(
        &self,
        request: Request,
    ) -> impl Future<Output = Result<Response, TransportError>> + MaybeSend;

    /// Waits.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + MaybeSend;

    /// Time since a fixed moment.
    fn elapsed(&self) -> Duration;

    /// Requests that one invocation of a Worker may send, if there is a limit. A batch of queue
    /// messages shares them.
    fn call_limit(&self) -> Option<u32> {
        None
    }

    /// Attempts of a batch of queue messages that may run at the same time, if there is a limit.
    /// It leaves connections for heartbeats and reports if the handlers use the same ones.
    fn attempt_limit(&self) -> Option<usize> {
        None
    }
}
