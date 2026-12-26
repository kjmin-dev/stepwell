//! Shared capacity: demand, grants, priorities, fair sharing, throttling and the circuit breaker.
//!
//! A pool is a separate state machine from a graph, because many graphs draw on one pool.
