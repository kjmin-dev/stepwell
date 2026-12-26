//! Standalone stepwell engine for virtual machines and containers.
//!
//! `docs/server.md` in the repository is the specification.

mod command;
mod config;
mod engine;
mod gauges;
mod http;
mod listener;
mod metrics;
mod offers;
mod push;
mod storage;
mod turns;

use std::process::ExitCode;

fn main() -> ExitCode {
    command::main()
}
