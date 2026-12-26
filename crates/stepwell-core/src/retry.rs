//! Delays between attempts.
//!
//! Jitter comes from a value that the host passes in, so that every decision can be replayed.

use crate::Millis;

/// A random time between zero and `min(60 s, 1 s * 2^(attempts - 1))`, but never less than what
/// the executor asked for.
pub(crate) fn task_delay(attempts: u32, retry_after: Millis, random: u64) -> Millis {
    let limit = doubled(1_000, attempts.saturating_sub(1), 60_000);
    retry_after.max(below(random, limit + 1))
}

/// `min(5 min, 1 s * 2^tries)`, multiplied by a random factor between 0.5 and 1.
pub(crate) fn push_delay(tries: u32, random: u64) -> Millis {
    let limit = doubled(1_000, tries, 300_000);
    limit / 2 + below(random, limit / 2 + 1)
}

/// How long the circuit breaker stays open: 30 s at 10 failures, then doubling up to 5 minutes.
pub(crate) fn pause(failures: u32) -> Millis {
    doubled(30_000, failures.saturating_sub(10), 300_000)
}

fn doubled(base: Millis, times: u32, limit: Millis) -> Millis {
    // Every limit is reached long before 32 doublings.
    (base << times.min(31)).min(limit)
}

fn below(random: u64, limit: Millis) -> Millis {
    // The highest 63 bits, so that the value is not negative.
    i64::try_from(random >> 1).unwrap_or(0) % limit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_stay_in_their_range() {
        for random in [0, 1, 999, u64::MAX, 0x1234_5678_9abc_def0] {
            assert!((0..=1_000).contains(&task_delay(1, 0, random)));
            assert!((0..=2_000).contains(&task_delay(2, 0, random)));
            assert!((0..=60_000).contains(&task_delay(1_000, 0, random)));
            assert_eq!(task_delay(1, 5_000, random), 5_000);
            assert!((1_000..=2_000).contains(&push_delay(1, random)));
            assert!((150_000..=300_000).contains(&push_delay(40, random)));
        }
        assert_eq!(
            [10, 11, 12, 13, 14, 99].map(pause),
            [30_000, 60_000, 120_000, 240_000, 300_000, 300_000]
        );
    }
}
