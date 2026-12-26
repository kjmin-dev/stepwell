//! Grants, attempts, leases, reports of executors, and retries.

use super::machine::Graph;
use super::types::{
    Caller, Code, Command, Dispatch, Lease, Note, Reason, Reject, Reply, Report, Rows, Save,
    Started,
};
use crate::constants::{
    ACCEPT_MARGIN, CHECK_RANGE, DISPATCH_REPEATS, LATE_TIMER, MAX_RETRY_AFTER, START_WINDOW,
    heartbeat, lease,
};
use crate::event::{self, Timing};
use crate::hash::Hash;
use crate::message::{Grant, Offer};
use crate::model::{
    AttemptRow, AttemptState, Bytes, Checkpoint, GraphSlotRow, GraphState, Millis, Outcome,
    TaskState,
};
use crate::{Name, retry};

impl Graph {
    pub(super) fn accept_grant(&mut self, grant: Grant) {
        let known = self
            .work
            .graph()
            .filter(|g| g.incarnation == grant.graph.incarnation);
        let Some(graph) = known else {
            // A grant for a later incarnation than the current one cannot exist.
            self.gone(grant.graph, grant.pool);
            return;
        };
        let active = graph.state == GraphState::Active;
        let pool = grant.pool;
        let Some(link) = self.work.link(&pool) else {
            return;
        };
        let mut last_slot = link.last_slot;
        if grant.acked_seq > link.acked_seq {
            let done = grant.acked_seq == link.seq;
            let link = self.work.link_mut(&pool);
            link.acked_seq = grant.acked_seq;
            if done {
                link.wake_at = None;
            }
            let confirmed: Vec<i64> = self
                .work
                .slots()
                .filter(|slot| {
                    slot.pool_id == pool
                        && slot.released_seq.is_some_and(|seq| seq <= grant.acked_seq)
                })
                .map(|slot| slot.slot_no)
                .collect();
            for slot in confirmed {
                self.work.delete_slot(&pool, slot);
            }
        }
        let mut offers = grant.offers;
        offers.sort_unstable_by_key(|offer| offer.slot);
        for offer in offers {
            if offer.slot <= last_slot {
                continue;
            }
            last_slot = offer.slot;
            self.work.link_mut(&pool).last_slot = offer.slot;
            let in_time = self.now() + START_WINDOW + grant.max_attempt_ms + ACCEPT_MARGIN
                <= offer.expires_at;
            let task = if active && in_time {
                self.next_ready(&pool, offer.class)
            } else {
                None
            };
            let slot = GraphSlotRow {
                pool_id: pool.clone(),
                slot_no: offer.slot,
                task_no: task,
                attempt: None,
                route: grant.route.clone(),
                max_attempt_ms: grant.max_attempt_ms,
                wake_at: None,
                outcome: None,
                released_seq: None,
            };
            if let Some(task) = task {
                self.use_slot(task, slot, offer);
            } else {
                self.work.insert_slot(slot);
                self.release(&pool, offer.slot, Outcome::Unused);
            }
        }
    }

    fn next_ready(&self, pool: &Name, class: u8) -> Option<u32> {
        self.work
            .tasks()
            .find(|task| {
                task.state == TaskState::Ready && task.class == class && task.pool_id == *pool
            })
            .map(|task| task.task_no)
    }

    fn use_slot(&mut self, task: u32, mut slot: GraphSlotRow, offer: Offer) {
        let now = self.now();
        let graph = self.work.graph_mut();
        let attempt = graph.next_attempt;
        graph.next_attempt += 1;
        slot.attempt = Some(attempt);
        let route = slot.route.clone();
        let pool = slot.pool_id.clone();
        self.work.insert_slot(slot);
        let row = self.work.task_mut(task);
        row.state = TaskState::Granted;
        row.last_attempt = Some(attempt);
        row.wake_at = Some(now + DISPATCH_REPEATS[0]);
        let generation = row.generation;
        self.work.insert_attempt(AttemptRow {
            task_no: task,
            attempt,
            generation,
            state: AttemptState::Granted,
            token_key: self.context.token_key,
            pool_id: pool.clone(),
            slot_no: offer.slot,
            executor: None,
            granted_at: now,
            started_at: None,
            lease_until: now + START_WINDOW,
            deadline: None,
            ended_at: None,
            error_class: None,
            woken: false,
        });
        self.touch_later(&pool);
        self.dispatch(task, attempt, route);
    }

    fn dispatch(&mut self, task: u32, attempt: u32, route: Name) {
        let graph = self.reference(self.work.graph().expect("an attempt has a graph"));
        let row = self.work.task(task).expect("the task was loaded");
        let token_key = self.work.attempt(task, attempt).map_or(0, |a| a.token_key);
        let command = Command::Dispatch(Dispatch {
            graph,
            route,
            class: row.class,
            task: row.task_key.clone(),
            kind: row.kind.clone(),
            attempt,
            token_key,
        });
        self.commands.push(command);
    }

    /// The attempt that an executor refers to, as `(task_no, attempt)`.
    fn find(&self, caller: &Caller) -> Option<(u32, &AttemptRow)> {
        self.work
            .graph()
            .filter(|graph| graph.incarnation == caller.incarnation)?;
        let task = self.work.task_no(&caller.task)?;
        Some((task, self.work.attempt(task, caller.attempt)?))
    }

    pub(super) fn start(&mut self, caller: &Caller, rows: &Rows) -> Result<Reply, Reject> {
        let now = self.now();
        let (no, attempt) = self.find(caller).ok_or_else(over)?;
        match attempt.state {
            AttemptState::Granted if now < attempt.lease_until => {}
            AttemptState::Running if now < attempt.lease_until => {
                if attempt.executor.as_ref() != Some(&caller.executor) {
                    return Err(Reject::new(
                        Code::AlreadyStarted,
                        "another executor started the attempt",
                    ));
                }
                return Ok(self.started(no, caller.attempt, rows));
            }
            _ => return Err(over()),
        }
        let (pool, slot) = (attempt.pool_id.clone(), attempt.slot_no);
        let limit = self
            .work
            .slot(&pool, slot)
            .map_or(0, |slot| slot.max_attempt_ms);
        let row = self.work.attempt_mut(no, caller.attempt);
        let is_first = !row.continues();
        row.state = AttemptState::Running;
        row.executor = Some(caller.executor.clone());
        row.started_at = Some(now);
        let deadline = *row.deadline.get_or_insert(now + limit);
        row.lease_until = deadline.min(now + lease(row.limit()));
        let until = row.lease_until;
        let task = self.work.task_mut(no);
        task.state = TaskState::Running;
        if is_first {
            task.attempts += 1;
            // The time since then also contains the earlier attempts of a retry.
            let wait_ms = (task.attempts == 1).then(|| now - task.ready_at.unwrap_or(now));
            let note = Note::Started {
                pool: task.pool_id.clone(),
                class: task.class,
                wait_ms,
            };
            self.notes.push(note);
        }
        self.wake_by(no, until);
        self.undispatch(&pool, slot, caller.attempt);
        Ok(self.started(no, caller.attempt, rows))
    }

    fn started(&self, no: u32, attempt: u32, rows: &Rows) -> Reply {
        let task = self.work.task(no).expect("the task was loaded");
        let payload = self.work.payloads.get(&no).cloned();
        Reply::Started(Started {
            generation: task.generation,
            payload: payload.unwrap_or_else(|| Bytes::from(*b"null")),
            inputs: rows
                .dep_counts
                .iter()
                .find(|(id, _)| *id == no)
                .map_or(0, |(_, count)| *count),
            tries: task.tries,
            max_tries: task.max_tries,
            attempts: task.attempts,
            max_attempts: task.max_attempts,
            checkpoint: self.work.checkpoint(no).and_then(|(number, value)| {
                let value = value?.clone();
                Some(Save { number, value })
            }),
            lease: self.lease(no, attempt),
            heartbeat_ms: heartbeat(self.work.attempt(no, attempt).map_or(0, AttemptRow::limit)),
        })
    }

    fn lease(&self, no: u32, attempt: u32) -> Lease {
        let row = self
            .work
            .attempt(no, attempt)
            .expect("the attempt was loaded");
        Lease {
            lease_ms: row.lease_until - self.now(),
            remaining_ms: row.deadline.unwrap_or(row.lease_until) - self.now(),
        }
    }

    /// Makes sure that the timer looks at a task at this time or earlier. If it comes too early,
    /// [`Self::task_due`] sets it again. That is cheaper than moving it with every heartbeat.
    fn wake_by(&mut self, no: u32, at: Millis) {
        let task = self.work.task(no).expect("the task was loaded");
        if task.wake_at.is_none_or(|wake_at| wake_at > at) {
            self.work.task_mut(no).wake_at = Some(at);
        }
    }

    pub(super) fn heartbeat(
        &mut self,
        caller: &Caller,
        save: Option<Save>,
    ) -> Result<Reply, Reject> {
        let now = self.now();
        let (no, attempt) = self.find(caller).ok_or_else(over)?;
        if attempt.state != AttemptState::Running
            || attempt.executor.as_ref() != Some(&caller.executor)
            || now >= attempt.lease_until
        {
            return Err(over());
        }
        let row = self.work.attempt_mut(no, caller.attempt);
        let end = row.deadline.unwrap_or(row.lease_until);
        row.lease_until = end.min(now + lease(row.limit()));
        let until = row.lease_until;
        self.wake_by(no, until);
        let generation = self.work.task(no).map_or(0, |task| task.generation);
        let last = self.work.checkpoint(no).map_or(0, |(number, _)| number);
        // A request that arrives twice or late must not bring back an older checkpoint.
        if let Some(Save { number, value }) = save.filter(|save| save.number > last) {
            let checkpoint = Checkpoint {
                generation,
                number,
                value,
            };
            self.work.set_checkpoint(no, checkpoint);
        }
        Ok(Reply::Extended(self.lease(no, caller.attempt)))
    }

    pub(super) fn complete(&mut self, caller: &Caller, report: Report) -> Reply {
        let is_success = matches!(report, Report::Succeeded { .. });
        let result = self.completed(caller, report);
        if is_success && let Some(task) = self.work.task_no(&caller.task) {
            // Its dependents were loaded together with the attempt.
            self.unblock_loaded(task);
        }
        match result {
            Ok(completed) => Reply::Completed(completed),
            Err(reject) => Reply::Rejected(reject),
        }
    }

    fn completed(&mut self, caller: &Caller, report: Report) -> Result<Result<(), Reason>, Reject> {
        let Some(graph) = self
            .work
            .graph()
            .filter(|g| g.incarnation == caller.incarnation)
        else {
            return Ok(Err(Reason::AttemptOver));
        };
        let graph_state = graph.state;
        let Some((no, attempt)) = self.find(caller) else {
            return Ok(Err(match graph_state {
                GraphState::Canceled => Reason::GraphCanceled,
                GraphState::Deleting => Reason::AttemptOver,
                _ => Reason::Superseded,
            }));
        };
        if attempt.executor.as_ref() != Some(&caller.executor) {
            return Err(Reject::new(
                Code::NotStarted,
                "this executor did not start the attempt",
            ));
        }
        let task = self.work.task(no).expect("the task was loaded");
        let current = task.last_attempt == Some(caller.attempt);
        let same_generation = attempt.generation == task.generation;
        let open = same_generation && !task.state.is_finished();
        let (pool, slot, state) = (attempt.pool_id.clone(), attempt.slot_no, attempt.state);
        match (state, report) {
            (AttemptState::Succeeded, Report::Succeeded { .. })
            | (AttemptState::Failed, Report::Failed { .. })
            | (AttemptState::Waited, Report::Waiting { .. }) => Ok(Ok(())),
            // The slot belongs to the next attempt.
            (AttemptState::Waited, _) => Ok(Err(Reason::AttemptOver)),
            (AttemptState::Running, Report::Waiting { check_after_ms }) if current && open => {
                self.wait(no, caller.attempt, check_after_ms);
                Ok(Ok(()))
            }
            (AttemptState::Running | AttemptState::Lost, Report::Succeeded { result, digest })
                if open =>
            {
                self.accept(no, caller.attempt, result, digest);
                Ok(Ok(()))
            }
            (
                AttemptState::Running,
                Report::Failed {
                    class,
                    message,
                    retry_after_ms,
                },
            ) if current && open => {
                let now = self.now();
                let row = self.work.attempt_mut(no, caller.attempt);
                row.state = AttemptState::Failed;
                row.ended_at = Some(now);
                row.error_class = Some(class);
                self.release(&pool, slot, class);
                self.retry_or_fail(no, class, &message, retry_after_ms);
                Ok(Ok(()))
            }
            (_, report) => {
                let (outcome, failure) = match report {
                    Report::Succeeded { .. } => (Outcome::Succeeded, false),
                    Report::Failed { class, .. } => (class, true),
                    Report::Waiting { .. } => (Outcome::Interrupted, true),
                };
                self.release(&pool, slot, outcome);
                Ok(Err(match graph_state {
                    GraphState::Canceled => Reason::GraphCanceled,
                    GraphState::Deleting => Reason::AttemptOver,
                    _ if !same_generation => Reason::Superseded,
                    _ if failure => Reason::AttemptOver,
                    _ => Reason::TaskFinished,
                }))
            }
        }
    }

    /// Ends the attempt and plans the next one, which looks after the job outside. It takes over
    /// the slot and the deadline, because the job still needs the resource of the pool.
    fn wait(&mut self, no: u32, number: u32, check_after: Millis) {
        let now = self.now();
        let (shortest, longest) = CHECK_RANGE;
        let row = self.work.attempt_mut(no, number);
        row.state = AttemptState::Waited;
        row.ended_at = Some(now);
        let deadline = row.deadline.expect("a running attempt has a deadline");
        let (is_woken, generation) = (row.woken, row.generation);
        let (pool, slot) = (row.pool_id.clone(), row.slot_no);
        let limit = self.work.slot(&pool, slot).map(|slot| slot.max_attempt_ms);
        // The news of the job can get lost, so somebody looks once before the time is over.
        let last = deadline - START_WINDOW.min(limit.unwrap_or(0) / 10);
        let at = if is_woken {
            now
        } else {
            let end = if now < last { last } else { deadline };
            end.min(now + check_after.clamp(shortest, longest))
        };
        let graph = self.work.graph_mut();
        let next = graph.next_attempt;
        graph.next_attempt += 1;
        self.work.insert_attempt(AttemptRow {
            task_no: no,
            attempt: next,
            generation,
            state: AttemptState::Granted,
            token_key: self.context.token_key,
            pool_id: pool.clone(),
            slot_no: slot,
            executor: None,
            // Nobody hears of the attempt before this time.
            granted_at: at,
            started_at: None,
            // The job goes on, whether somebody looks after it or not.
            lease_until: deadline,
            deadline: Some(deadline),
            ended_at: None,
            error_class: None,
            woken: false,
        });
        self.work.slot_mut(&pool, slot).attempt = Some(next);
        let task = self.work.task_mut(no);
        task.state = TaskState::Granted;
        task.last_attempt = Some(next);
        task.wake_at = Some(at);
        if at == now {
            self.look_after(no, next);
        }
    }

    /// Offers the next attempt of a task that waits for a job outside.
    fn look_after(&mut self, no: u32, number: u32) {
        let now = self.now();
        let row = self.work.attempt_mut(no, number);
        row.granted_at = now;
        let (lease, pool, slot) = (row.lease_until, row.pool_id.clone(), row.slot_no);
        self.work.task_mut(no).wake_at = Some(lease.min(now + DISPATCH_REPEATS[0]));
        if let Some(route) = self.work.slot(&pool, slot).map(|slot| slot.route.clone()) {
            self.dispatch(no, number, route);
        }
    }

    pub(super) fn wake(&mut self, key: &Name) -> Result<Reply, Reject> {
        self.visible()?;
        let task = self.work.task_no(key).and_then(|no| self.work.task(no));
        let task = task.ok_or_else(|| Reject::new(Code::NotFound, "the task does not exist"))?;
        let now = self.now();
        let current = task.last_attempt.map(|number| (task.task_no, number));
        let attempt = current.and_then(|(no, number)| self.work.attempt(no, number));
        let state = attempt.map(|attempt| (attempt.state, attempt.granted_at > now));
        let Some(((no, number), (state, is_planned))) = current.zip(state) else {
            return Ok(Reply::Woken(false));
        };
        match state {
            AttemptState::Granted if is_planned => self.look_after(no, number),
            // The executor may be about to report that it waits.
            AttemptState::Running => self.work.attempt_mut(no, number).woken = true,
            // An executor is about to look after the job.
            AttemptState::Granted
                if self
                    .work
                    .attempt(no, number)
                    .is_some_and(AttemptRow::continues) => {}
            _ => return Ok(Reply::Woken(false)),
        }
        Ok(Reply::Woken(true))
    }

    fn accept(&mut self, no: u32, attempt: u32, result: Bytes, digest: Option<Hash>) {
        let now = self.now();
        if self.work.task(no).and_then(|task| task.last_attempt) != Some(attempt) {
            self.supersede(no);
        }
        let row = self.work.attempt_mut(no, attempt);
        row.state = AttemptState::Succeeded;
        row.ended_at = Some(now);
        let (pool, slot) = (row.pool_id.clone(), row.slot_no);
        self.release(&pool, slot, Outcome::Succeeded);
        let digest = digest.unwrap_or_else(|| Hash::of_bytes(&result));
        let time = self.timing(no, Some(attempt));
        let task = self.work.task_mut(no);
        let inputs = task
            .inputs_hash
            .expect("a task with an attempt is resolved");
        task.result_hash = Some(inputs);
        task.result_digest = Some(digest);
        let body = event::succeeded(&result, &digest, &inputs, false, Some(time));
        self.work.set_result(no, result);
        self.finish(no, TaskState::Succeeded, "task.succeeded", body);
    }

    fn timing(&self, no: u32, number: Option<u32>) -> Timing {
        let task = self.work.task(no).expect("the task was loaded");
        let started = number
            .and_then(|number| self.work.attempt(no, number))
            .and_then(|row| {
                // An attempt that went on after a wait has the deadline of the first one.
                let slot = self.work.slot(&row.pool_id, row.slot_no);
                let first = slot.zip(row.deadline);
                first
                    .map(|(slot, end)| end - slot.max_attempt_ms)
                    .or(row.started_at)
            })
            .unwrap_or_else(|| self.now());
        Timing {
            attempts: task.attempts,
            tries: task.tries,
            wait_ms: (started - task.ready_at.unwrap_or(started)).max(0),
            run_ms: self.now() - started,
        }
    }

    /// The current started attempt ended without a result.
    fn retry_or_fail(&mut self, no: u32, class: Outcome, message: &str, retry_after: Millis) {
        let task = self.work.task_mut(no);
        task.tries += u32::from(class.is_try());
        let (attempts, last) = (task.attempts, task.last_attempt);
        let is_final =
            class == Outcome::Permanent || (class.is_try() && task.tries >= task.max_tries);
        if is_final || attempts >= task.max_attempts {
            let error = if is_final {
                event::error(class, message)
            } else {
                let message = format!("attempt {attempts} was the last one allowed: {message}");
                event::error(class, &message)
            };
            self.work.set_error(no, error.clone());
            let body = event::failed(&error, Some(self.timing(no, last)));
            self.finish(no, TaskState::Failed, "task.failed", body);
            return;
        }
        let after = retry_after.clamp(0, MAX_RETRY_AFTER);
        let delay = retry::task_delay(class, attempts, after, self.context.draw());
        if class == Outcome::Operator || delay == 0 {
            self.become_ready(no);
        } else {
            let at = self.now() + delay;
            let task = self.work.task_mut(no);
            task.state = TaskState::RetryWait;
            task.wake_at = Some(at);
        }
    }

    /// The `wake_at` of a task has passed.
    pub(super) fn task_due(&mut self, no: u32) {
        let now = self.now();
        let task = self.work.task(no).expect("the task was loaded");
        let state = task.state;
        match state {
            TaskState::Blocked => return self.resolve_due(no),
            TaskState::RetryWait => return self.become_ready(no),
            TaskState::Granted | TaskState::Running => {}
            _ => {
                self.work.task_mut(no).wake_at = None;
                return;
            }
        }
        let number = task
            .last_attempt
            .expect("a granted or running task has an attempt");
        let attempt = self
            .work
            .attempt(no, number)
            .expect("the current attempt was loaded");
        let (granted_at, lease) = (attempt.granted_at, attempt.lease_until);
        let (deadline, continues) = (attempt.deadline, attempt.continues());
        let (pool, slot) = (attempt.pool_id.clone(), attempt.slot_no);
        if now < lease {
            if state == TaskState::Granted && now < granted_at {
                self.work.task_mut(no).wake_at = Some(granted_at);
            } else if state == TaskState::Granted {
                let mut repeats = DISPATCH_REPEATS.iter().map(|delay| granted_at + delay);
                let later = if continues { now + START_WINDOW } else { lease };
                let next = repeats.find(|at| *at > now).unwrap_or(later);
                self.work.task_mut(no).wake_at = Some(next.min(lease));
                if let Some(route) = self.work.slot(&pool, slot).map(|slot| slot.route.clone()) {
                    self.dispatch(no, number, route);
                }
            } else {
                self.work.task_mut(no).wake_at = Some(lease);
            }
            return;
        }
        let is_over = deadline.is_some_and(|at| now >= at);
        // The executor could not reach the engine either, so nobody knows whether it has stopped.
        let was_away = now - lease > LATE_TIMER;
        if state == TaskState::Granted && !continues {
            self.undispatch(&pool, slot, number);
            self.release(&pool, slot, Outcome::Unused);
            // Nothing refers to it any more. Without executors, there would be a new one every
            // few minutes.
            self.work.delete_attempt(no, number);
            self.become_ready(no);
            return;
        }
        if was_away && !is_over {
            let row = self.work.attempt_mut(no, number);
            let end = row.deadline.unwrap_or(row.lease_until);
            row.lease_until = end.min(now + crate::constants::lease(row.limit()));
            let until = row.lease_until;
            self.work.task_mut(no).wake_at = Some(until);
            return;
        }
        let (class, message) = if was_away {
            let text = "the engine was away when the time of the attempt ended";
            (Outcome::Interrupted, text.to_owned())
        } else if is_over {
            let limit = self.work.slot(&pool, slot).map(|slot| slot.max_attempt_ms);
            let seconds = limit.unwrap_or(0) / 1_000;
            let text = format!("the attempt did not finish within {seconds} s");
            (Outcome::Timeout, text)
        } else {
            let text = "the executor stopped sending heartbeats";
            (Outcome::Lost, text.to_owned())
        };
        if continues {
            self.undispatch(&pool, slot, number);
        }
        let row = self.work.attempt_mut(no, number);
        row.state = AttemptState::Lost;
        row.ended_at = Some(now);
        row.error_class = Some(class);
        self.release(&pool, slot, class);
        self.retry_or_fail(no, class, &message, 0);
    }
}

fn over() -> Reject {
    Reject::new(Code::AttemptOver, "the attempt has ended or was superseded")
}
