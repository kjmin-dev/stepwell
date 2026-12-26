//! Values that are part of the engine and cannot be configured.

use crate::Millis;

/// Time for an executor to start a granted attempt.
pub const START_WINDOW: Millis = 5 * 60_000;
/// Times after the grant at which an attempt that has not started is dispatched again.
pub const DISPATCH_REPEATS: [Millis; 3] = [30_000, 90_000, 210_000];
/// Longest `max_attempt_ms` of an attempt with a short lease.
pub const SHORT_ATTEMPT: Millis = 5 * 60_000;

/// Time without a heartbeat after which a started attempt is lost. It depends on the
/// `max_attempt_ms` of the attempt.
pub const fn lease(max_attempt_ms: Millis) -> Millis {
    if max_attempt_ms <= SHORT_ATTEMPT {
        60_000
    } else {
        180_000
    }
}

/// Interval that executors are told to use for heartbeats. Two of them can get lost.
pub const fn heartbeat(max_attempt_ms: Millis) -> Millis {
    lease(max_attempt_ms) / 3
}

/// Time after which a report that the pool has not confirmed is repeated.
pub const REPORT_REPEAT: Millis = 10_000;
/// Longest delay of a report that only confirms accepted slots.
pub const REPORT_DELAY: Millis = 10_000;
/// Time after which a grant that the graph has not confirmed is repeated.
pub const OFFER_REPEAT: Millis = 30_000;
/// Extra lifetime of a slot in the pool.
pub const SLOT_MARGIN: Millis = 2 * 60_000;
/// Part of [`SLOT_MARGIN`] that must be left when a graph accepts a slot.
pub const ACCEPT_MARGIN: Millis = 60_000;
/// Age at which no graph accepts an offer any more.
pub const OFFER_AGE: Millis = SLOT_MARGIN - ACCEPT_MARGIN;
/// How late a timer can be until the engine has probably been away.
pub const LATE_TIMER: Millis = 10_000;
/// Highest number of waiting tasks that is reported for a class.
pub const WAITING_CAP: u32 = 1_000;
/// Changed rows after which the remaining tasks are resolved in the next transaction.
pub const FOLLOW_UP_ROWS: usize = 1_000;
/// Bytes of reused results after which the remaining tasks are resolved in the next transaction.
pub const FOLLOW_UP_BYTES: usize = 4 * 1024 * 1024;
/// Tasks that are resolved with one load. A query for their results lists all of them, and MySQL
/// ends a recursion after 1,000 steps.
pub const RESOLVE_BATCH: usize = 500;
/// Rows that one timer event handles.
pub const TIMER_ROWS: u32 = 1_000;
/// Time after which events are pushed again if the host did not report an outcome.
pub const PUSH_TIMEOUT: Millis = 60_000;
/// Highest number of events in one batch.
pub const PUSH_EVENTS: u32 = 100;
/// Highest number of bytes in one batch of events or page of inputs.
pub const PAGE_BYTES: usize = 1024 * 1024;

/// Shortest and longest time after which the engine looks after a job outside.
pub const CHECK_RANGE: (Millis, Millis) = (1_000, 24 * 3_600_000);

/// Tasks in a graph.
pub const MAX_TASKS: usize = 20_000;
/// Dependencies in a graph.
pub const MAX_DEPENDENCIES: usize = 100_000;
/// Different pools in a graph.
pub const MAX_POOLS: usize = 32;
/// Amendments of a graph.
pub const MAX_AMENDMENTS: u32 = 100_000;
/// Bytes of a payload or a result.
pub const MAX_PAYLOAD: usize = 64 * 1024;
/// Bytes of a checkpoint.
pub const MAX_CHECKPOINT: usize = 16 * 1024;
/// Bytes of an error message. Longer messages are cut.
pub const MAX_MESSAGE: usize = 4 * 1024;
/// Capacity of a pool.
pub const MAX_CAPACITY: u32 = 1_000;
/// Priority classes, from 0, the most urgent, to 9.
pub const CLASSES: u8 = 10;
/// Shortest and longest value of `max_attempt_ms`.
pub const ATTEMPT_RANGE: (Millis, Millis) = (1_000, 24 * 3_600_000);
/// Highest number of slots in a period of a rate.
pub const MAX_RATE: u32 = 1_000_000;
/// Shortest and longest period of a rate.
pub const RATE_RANGE: (Millis, Millis) = (1_000, 24 * 3_600_000);
/// Parts of a period whose slots are counted together.
pub const RATE_PARTS: Millis = 20;
/// Longest value of `retain_ms`, 100 years. Such a graph is kept until it is deleted.
pub const MAX_RETAIN: Millis = 36_525 * 86_400_000;
/// Default of `retain_ms`.
pub const DEFAULT_RETAIN: Millis = 7 * 86_400_000;
/// Longest delay of a task, one year.
pub const MAX_DELAY: Millis = 365 * 86_400_000;
/// Default of `max_tries`.
pub const DEFAULT_TRIES: u32 = 5;
/// Highest value of `max_tries`.
pub const MAX_TRIES: u32 = 100;
/// Default of `max_attempts`, unless `max_tries` is higher.
pub const DEFAULT_ATTEMPTS: u32 = 50;
/// Highest value of `max_attempts`.
pub const MAX_ATTEMPTS: u32 = 1_000;
/// Longest delay that an executor can request.
pub const MAX_RETRY_AFTER: Millis = 3_600_000;
