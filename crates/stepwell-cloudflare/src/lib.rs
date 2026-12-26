//! Cloudflare Workers host for the stepwell engine.
//!
//! Will run as its own Worker, with each graph and each pool in a Durable Object, the alarm as
//! the timer, and Queues between the engine and the executors.
//!
//! **Status:** design stage. This crate contains no code yet.
