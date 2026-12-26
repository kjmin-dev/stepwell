//! Building graphs, tasks and pools.

use std::time::Duration;

use serde::Serialize;
use stepwell_protocol::{
    Condition, Dependency, Json, KnownResult, PoolSettings, Rate, Reserved, Submission,
    TaskDefinition,
};

pub(crate) fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// A graph to submit.
#[derive(Clone, Debug)]
pub struct Graph(pub(crate) Submission);

impl Graph {
    /// An empty graph. `owner` is the account for fair sharing, for example a user.
    pub fn new(owner: impl Into<String>) -> Self {
        Self(Submission {
            owner: owner.into(),
            sink: None,
            retain_ms: None,
            tasks: Vec::new(),
        })
    }

    /// Sends the events of the graph to this destination, which the operator has configured.
    #[must_use]
    pub fn sink(mut self, name: impl Into<String>) -> Self {
        self.0.sink = Some(name.into());
        self
    }

    /// Keeps the graph for this time after it has settled and its events were acknowledged.
    /// Seven days by default, and 100 years at most.
    #[must_use]
    pub fn retain(mut self, time: Duration) -> Self {
        self.0.retain_ms = Some(millis(time));
        self
    }

    /// Keeps the graph until it is deleted, so that it can be amended at any time.
    #[must_use]
    pub fn retain_until_deleted(self) -> Self {
        self.retain(Duration::from_hours(24 * 36_525))
    }

    /// Adds a task.
    #[must_use]
    pub fn task(mut self, task: Task) -> Self {
        self.0.tasks.push(task.0);
        self
    }

    /// Adds several tasks.
    #[must_use]
    pub fn tasks(mut self, tasks: impl IntoIterator<Item = Task>) -> Self {
        self.0.tasks.extend(tasks.into_iter().map(|task| task.0));
        self
    }
}

/// A task of a graph.
#[derive(Clone, Debug)]
pub struct Task(pub(crate) TaskDefinition);

impl Task {
    /// A task with the priority class 5 and without a payload.
    ///
    /// `key` identifies the task in its graph, `kind` tells the executor what to do, and `pool`
    /// limits how many such tasks run at the same time.
    pub fn new(key: impl Into<String>, kind: impl Into<String>, pool: impl Into<String>) -> Self {
        Self(TaskDefinition {
            key: key.into(),
            kind: kind.into(),
            pool: pool.into(),
            class: 5,
            max_tries: None,
            max_attempts: None,
            delay_ms: None,
            after: Vec::new(),
            payload: Json::null(),
            known: None,
        })
    }

    /// Priority from 0, the most urgent, to 9.
    #[must_use]
    pub fn class(mut self, class: u8) -> Self {
        self.0.class = class;
        self
    }

    /// Tries before the task fails. Five by default.
    #[must_use]
    pub fn max_tries(mut self, tries: u32) -> Self {
        self.0.max_tries = Some(tries);
        self
    }

    /// Started attempts before the task fails, whatever the reason. 50 by default. Attempts that
    /// fail because the external service is busy or down do not count as a try, so this is what
    /// limits the cost of a request that never works.
    #[must_use]
    pub fn max_attempts(mut self, attempts: u32) -> Self {
        self.0.max_attempts = Some(attempts);
        self
    }

    /// Waits after the last dependency has finished, or after the submission if there is none.
    /// The wait survives restarts and uses no slot. Retries do not wait again.
    #[must_use]
    pub fn delay(mut self, time: Duration) -> Self {
        self.0.delay_ms = Some(millis(time));
        self
    }

    /// Runs only after this task has succeeded. If it does not, this task is skipped.
    #[must_use]
    pub fn after(self, key: impl Into<String>) -> Self {
        self.dependency(key.into(), Condition::Succeeded)
    }

    /// Runs after this task has finished in any way.
    #[must_use]
    pub fn after_settled(self, key: impl Into<String>) -> Self {
        self.dependency(key.into(), Condition::Settled)
    }

    fn dependency(mut self, key: String, on: Condition) -> Self {
        self.0.after.push(Dependency { key, on });
        self
    }

    /// A result that the application has kept, for example from a graph that no longer exists.
    ///
    /// If the definition of the task and the outcomes of its dependencies are the same as when the
    /// result was produced, the task succeeds with it and does not run. Otherwise it runs, so it
    /// is safe to add every result that the application still has. A task that already exists
    /// takes the result over only if this amendment changes its definition.
    #[must_use]
    pub fn known(mut self, result: KnownResult) -> Self {
        self.0.known = Some(result);
        self
    }

    /// Data for the executor, up to 64 KiB of JSON.
    ///
    /// # Errors
    ///
    /// Fails if the value cannot be represented in JSON.
    pub fn payload<T: Serialize + ?Sized>(mut self, value: &T) -> Result<Self, serde_json::Error> {
        self.0.payload = Json::new(value)?;
        Ok(self)
    }
}

/// Settings of a pool.
#[derive(Clone, Debug)]
pub struct Pool(pub(crate) PoolSettings);

impl Pool {
    /// A pool that runs up to `capacity` attempts at the same time, each for at most ten minutes.
    /// Executors of `route` receive them.
    pub fn new(route: impl Into<String>, capacity: u32) -> Self {
        Self(PoolSettings {
            route: route.into(),
            capacity,
            max_attempt_ms: 600_000,
            reserved: Vec::new(),
            max_per_owner: None,
            rate: None,
        })
    }

    /// Longest time of an attempt.
    #[must_use]
    pub fn max_attempt(mut self, time: Duration) -> Self {
        self.0.max_attempt_ms = millis(time);
        self
    }

    /// Keeps slots free for a class and for more urgent ones.
    #[must_use]
    pub fn reserve(mut self, class: u8, slots: u32) -> Self {
        self.0.reserved.push(Reserved { class, slots });
        self
    }

    /// Highest number of slots that one owner may have at the same time, in all classes together.
    /// Without this limit, long tasks of one owner can occupy the whole pool. With it, slots stay
    /// free while only owners that have reached the limit are waiting.
    #[must_use]
    pub fn max_per_owner(mut self, slots: u32) -> Self {
        self.0.max_per_owner = Some(slots);
        self
    }

    /// Lets the pool grant at most `slots` slots in any period of this length, for example 600 in
    /// a minute for a service that allows so many requests. Every attempt needs a slot, also when
    /// a task is tried again.
    #[must_use]
    pub fn rate(mut self, slots: u32, period: Duration) -> Self {
        self.0.rate = Some(Rate {
            slots,
            per_ms: millis(period),
        });
        self
    }
}
