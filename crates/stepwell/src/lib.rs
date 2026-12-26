//! Rust SDK for [stepwell](https://github.com/kjmin-dev/stepwell), a durable task-graph engine
//! that runs as a separate service.
//!
//! An application submits graphs of tasks and learns through events what happened:
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use stepwell::{Client, Graph, Task};
//!
//! let client = Client::new("http://127.0.0.1:7400", "swt_…")?;
//! let graph = Graph::new("user-42")
//!     .task(Task::new("page-1", "render", "render-api").payload(&1)?)
//!     .task(Task::new("page-2", "render", "render-api").payload(&2)?)
//!     .task(Task::new("book", "bind", "cpu").after("page-1").after("page-2"));
//! client.submit("book-9", &graph).await?;
//! # Ok(()) }
//! ```
//!
//! An [`Executor`] works on the tasks. It starts attempts, sends heartbeats, cancels work that is
//! no longer wanted, and repeats reports until they arrive:
//!
//! ```no_run
//! # #[derive(serde::Deserialize)] struct Page(u32);
//! # async fn render(_: Page) -> Result<String, std::io::Error> { Ok(String::new()) }
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use stepwell::{Client, Executor, Success};
//!
//! let client = Client::new("http://127.0.0.1:7400", "swt_…")?;
//! Executor::new(client, "workers")
//!     .concurrency(8)
//!     .handle_fn("render", async |attempt| {
//!         let page: Page = attempt.payload()?;
//!         let file = attempt.until_canceled(render(page)).await??;
//!         Success::json(&file)
//!     })
//!     .run()
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! `docs/sdk.md` and `docs/protocol.md` in the repository describe the details.

mod attempt;
#[cfg(any(test, all(feature = "worker", target_arch = "wasm32")))]
mod batch;
mod client;
mod error;
mod events;
mod executor;
mod graph;
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
mod http;
#[cfg(feature = "testing")]
pub mod testing;
mod transport;
#[cfg(all(feature = "worker", target_arch = "wasm32"))]
pub mod worker;

pub use attempt::{Attempt, Failure, Success};
pub use client::{AmendmentRequest, Client, EventReader, TaskFilter};
pub use error::Error;
pub use events::{EventKey, SinkRequest, VerifyError, verify};
pub use executor::{Executor, Handler, Processed};
pub use graph::{Graph, Pool, Task};
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub use http::Http;
pub use stepwell_protocol as protocol;
pub use stepwell_protocol::webhook::Secret;
pub use stepwell_protocol::{
    AttemptState, ErrorCode, Event, EventBatch, EventKind, GraphStatus, Json, KnownResult,
    PoolState, TaskState,
};
pub use transport::{MaybeSend, MaybeSync, Request, Response, Transport, TransportError};
