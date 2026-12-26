//! What all stepwell hosts share: routing, access, and conversion between the protocol and the
//! core. Two hosts that receive the same request therefore give the same answer.
//!
//! A host passes the method, the path and the query to [`Endpoint::parse`], checks the token
//! with [`Tokens`], and turns the body into a [`Call`]. The functions in [`response`] turn the
//! results into JSON.
//!
//! `docs/protocol.md` in the repository is the specification.

mod access;
mod call;
mod error;
pub mod observe;
pub mod response;
mod route;
pub mod wire;

pub use access::{Keys, Scope, Token, TokenEntry, Tokens, new_key, new_token};
pub use call::{Call, PoolCall, Target};
pub use error::ApiError;
pub use route::Endpoint;

/// Largest body of a request.
pub const MAX_BODY: usize = 8 * 1024 * 1024;
/// Longest value of `wait_ms`.
pub const MAX_WAIT_MS: i64 = 30_000;
