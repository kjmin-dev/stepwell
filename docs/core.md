# Core

This document specifies the state machines in `stepwell-core`: what they read, which transitions they make, and which messages graphs and pools exchange. [design.md](design.md) explains the reasoning and defines the terms.

The rules here are complete. If an implementation needs a decision not covered here, treat it as a gap and fix this document first.

## Interface

A graph and a pool are separate state machines with the same shape:

```rust
pub trait Unit {
    type Event; type Load; type Rows; type Change; type Command; type Reply; type Note;

    fn new(id: UnitId, events: Vec<Self::Event>, context: Context) -> Self;
    fn step(&mut self, rows: Self::Rows) -> Step<Self>;
    fn last_commands(&mut self, rows: Self::Rows) -> Vec<Self::Command>;
}

pub struct Context {
    pub now: Millis,       // milliseconds since the Unix epoch, from the host
    pub random: u64,       // fresh for every transaction
    pub token_key: u32,    // number of the secret that signs new run tokens
    // …
}

pub enum Step<U: Unit> {
    /// Store the changes in this order, then read the rows and call `step` with them.
    Load { changes: Vec<U::Change>, loads: Vec<U::Load> },
    /// Store the changes, read the rows, commit, and call `last_commands` with the rows.
    /// Then answer the callers, and carry out all commands.
    Commit { changes: Vec<U::Change>, loads: Vec<U::Load>, commands: Vec<U::Command>, replies: Vec<U::Reply>, notes: Vec<U::Note> },
}
```

The host opens a transaction, creates the state machine with one or more events, and calls `step` until it returns `Commit`. The first call gets no rows. If anything fails before the commit, the host rolls back and starts again with the same events.

The rows of `Commit` are only needed for the contents of messages: the numbers of waiting tasks for a report, and older events for a push. Everything that is stored, such as the time at which the message is repeated, is known before. A host with a networked database can therefore send the changes, the queries, and the commit together.

A `Load` is an enum with one variant for each row set in [What each event loads](storage.md#what-each-event-loads), and a `Change` names one row and the columns that change. Neither contains SQL. A `Note` says what happened, for logs and metrics.

`step` performs no I/O, so the same loop works in a synchronous Durable Object transaction and with an asynchronous database driver. It is deterministic: the same rows, events, and context produce the same steps. When it needs several random numbers, it derives them from `random` with SplitMix64.

### Several events in one transaction

Events that arrive while a transaction of the same graph or pool is running can share the next one. This makes commits cheaper, because a busy graph then commits once for many small events.

1. Events are handled in the order in which they arrived, and each one gets its own reply. An event that is refused changes nothing and does not affect the others.
2. `Start`, `Heartbeat`, `Complete`, `Wake`, `AckEvents`, `FeedAcked`, and `FeedFailed` name the rows that they need, so consecutive events of these kinds share one load. Consecutive grants share a load as well. Every other event loads its rows after the changes of the previous ones were stored.
3. `Cancel` and `Delete` treat a settled graph differently from an active one. Before one of them, the graph therefore runs [Resolve](#resolve) for the events so far and, if no task is open, [Settle](#settle), as if those events had been in a transaction of their own.
4. Apart from that, the follow-ups below run once, after all events. A graph therefore sends at most one report to each pool in a transaction.

### Follow-ups

An event often affects rows that were not loaded, such as the dependents of a finished task. The core then continues in the same transaction:

1. **Resolve** runs for each task whose last dependency has finished.
2. Once the transaction has changed 1,000 rows or reused 4 MiB of results, the remaining tasks are resolved in the next transaction. Nothing is lost, because every task that waits for this step is then stored with `wake_at = now`. A task that is resolved in the same transaction is stored only once, in its new state. It is held back only while it is `blocked`. Once it has another state, it is stored before the next rows are read, because its dependents are resolved from these rows.
3. **Settle** runs once.
4. **Report** runs once for each pool that needs a report now, so the report matches the rows that are about to be committed.
5. **Push** adds the next events for the sink if the feed is due.

The rows of the graph and its pool links often change several times on the way. They are stored once, with the commit, because no load reads them again.

### Commands

| Command | From | The host |
|---|---|---|
| `SendReport(report)` | Graph | Delivers a [report](#report) to the pool |
| `SendGrant(grant)` | Pool | Delivers a [grant](#grant) to the graph |
| `Dispatch(attempt)` | Graph | Offers the attempt to executors on its route. Repeating it for the same attempt is harmless |
| `Undispatch(attempt)` | Graph | Withdraws an offer, if the host can. Cloudflare Queues cannot, which is safe because `Start` is refused |
| `PushEvents(batch)` | Graph | Sends events to the sink, then returns `FeedAcked` or `FeedFailed` |

A host may drop any command at any time, for example when its queue is full. The corresponding row has a `wake_at`, so the timer repeats the command.

## Constants

These values are part of the engine and cannot be configured.

| Name | Value | Used for |
|---|---|---|
| `START_WINDOW` | 5 min | Time for an executor to start a granted attempt |
| `DISPATCH_REPEATS` | 30 s, 90 s, 210 s after the grant | Repeating the dispatch of an attempt that has not started |
| `lease` | 60 s, or 180 s if `max_attempt_ms` is above 5 min | Time without a heartbeat after which a started attempt is lost |
| `heartbeat` | 20 s, or 60 s if `max_attempt_ms` is above 5 min | Interval that executors are told to use |
| `REPORT_REPEAT` | 10 s | Repeating a report that the pool has not confirmed |
| `REPORT_DELAY` | 10 s | Maximum delay for a report that only confirms accepted slots |
| `OFFER_REPEAT` | 30 s | Repeating a grant that the graph has not confirmed |
| `SLOT_MARGIN` | 2 min | Extra lifetime of a slot in the pool |
| `ACCEPT_MARGIN` | 1 min | How much of that margin must remain when a graph accepts a slot |
| `OFFER_AGE` | 1 min | Age at which no graph accepts an offer any more: `SLOT_MARGIN` − `ACCEPT_MARGIN` |
| `LATE_TIMER` | 10 s | Delay of a timer after which the engine has probably been away |
| `WAITING_CAP` | 1,000 | Maximum waiting tasks reported for a class |
| `FOLLOW_UP_ROWS` | 1,000 | Changed rows after which follow-ups move to the next transaction |
| `FOLLOW_UP_BYTES` | 4 MiB | Reused results after which follow-ups move to the next transaction |
| `RESOLVE_BATCH` | 500 | Tasks that are resolved with one load |
| `PUSH_TIMEOUT` | 60 s | Repeating an unanswered push of events |

`lease` and `heartbeat` depend on the `max_attempt_ms` that the attempt was granted with, so a later change of the pool does not affect it. An attempt that [goes on after a wait](#wait-and-wake) uses the time that is left instead. Long attempts have a longer lease because every heartbeat costs a request, and a [queue consumer on Cloudflare](cloudflare.md#calls-of-a-consumer) can make only a few of them. An attempt never needs more than 15 heartbeats in the 15 minutes that such a consumer may run. The price is that the engine notices later when the executor of a long attempt has disappeared, and that the executor learns later that its attempt was superseded.

The margins cover delayed messages and clock skew. A slot is safe as long as the clocks of two units differ by less than one minute. The length of the lease does not matter for this, because a lease never ends after the `deadline` of its attempt. A graph accepts a slot only if `START_WINDOW`, `max_attempt_ms`, and `ACCEPT_MARGIN` fit into the time before the slot expires, so the last possible deadline is `ACCEPT_MARGIN` earlier than the moment at which the pool reuses the slot.

## Graph

### Identity

A graph is identified by its namespace, its ID, and its **incarnation**. The incarnation is the time when the graph was created, in milliseconds, or the time of the last [recovery from a backup](operations.md#restoring-a-backup) if later. It increases whenever the same ID starts over, so messages and run tokens from an earlier graph with the same ID are recognized and rejected.

Within a graph:

- A task has a permanent number, `task_no`, assigned in submission order. Ready tasks in the same class are served in `task_no` order. A number is never reused, even when a task is removed and added again.
- An attempt has a number unique within the graph, taken from `graph.next_attempt`.
- The **generation** of a task is the revision of the graph that last made the task run. It increases with every such amendment, though it can skip numbers. Because revisions are never repeated, the combination of graph, task key, and generation is unique even if a key is removed and added again.

### Events

| Event | Source |
|---|---|
| `Submit`, `Amend`, `Cancel`, `Delete` | [Client API](protocol.md#client-api) |
| `AckEvents` | Client API |
| `Start`, `Heartbeat`, `Complete` | [Executor API](protocol.md#executor-api) |
| `Wake` | [Client or executor API](protocol.md#jobs-outside) |
| `Grant` | A pool |
| `FeedAcked`, `FeedFailed` | The host, after a push |
| `Timer` | The host, when the earliest `wake_at` has passed |
| `Recover` | The operator, after restoring a backup |

### Shared steps

The transitions below refer to these steps by name.

**touch(pool, now or later).** Records a change for the pool and increases `pool_link.seq` by one. *Now* adds a report to this transaction. *Later* sets `pool_link.wake_at` to `now + REPORT_DELAY` unless it is already set. Two changes can wait: accepting a slot, because the pool already counts it as used, and a `ready` task that finishes without needing one.

**release(slot, outcome).** Does nothing if the slot is already released. Otherwise runs touch(pool, now), stores `released_seq = pool_link.seq` and the outcome in the slot, and clears its `wake_at`. The row stays until the pool confirms that sequence number.

**wake by(task, time).** Sets the task's `wake_at` to this time if it is later or null. An earlier `wake_at` stays, because the timer then finds a valid lease and sets `wake_at` to its end. This happens about once in each lease, which costs less than moving `wake_at` with every heartbeat.

**supersede(task).** Ends the current attempt, if there is one, because its result is no longer wanted:

- An attempt that has not started becomes `superseded`. Its slot is released as `unused`, or as `interrupted` if the attempt goes on after a wait, and the attempt is withdrawn with `Undispatch`.
- A started attempt becomes `superseded`, but its executor may still be working. The slot stays in use with `wake_at = lease_until` and is released when the executor reports or the lease ends, whichever comes first. If the task was removed, only the end of the lease releases the slot, because the report finds no attempt any more.

**become ready(task).** Sets the state to `ready`, clears `wake_at`, sets `ready_at` to `now` if it is null, and runs touch(pool, now).

**begin(task).** Starts a generation whose dependencies have finished. Without a `delay_ms`, the task becomes ready. With one, it becomes `retry_wait` with `wake_at = now + delay_ms`, and becomes ready when that time comes. `ready_at` stays null until then, which tells this wait apart from the wait for a retry. The pool does not hear of the task before.

**finish(task, state).** Runs once for each generation of a task:

1. If the task was `ready`, touch(pool, later).
2. Store the state, clear `wake_at`, decrease `graph.open_tasks`, and append the task's event.
3. For each `blocked` dependent, decrease `deps_left`. If it reaches zero, set `wake_at = now` and resolve it.

**retry or fail(task, class).** Runs when the current started attempt ends without a result:

1. For `transient`, `permanent`, `lost`, and `timeout`, increase `tries`.
2. If the class is `permanent`, or if the class is counted and `tries` has reached `max_tries`, finish the task as `failed` with this class and message.
3. Otherwise, if `attempts` has reached `max_attempts`, finish the task as `failed` with this class. The message says that this was the last attempt.
4. Otherwise, choose a delay. It is the larger of `retry_after_ms` and a random duration between zero and `min(longest, 1 s × 2^(attempts − 1))`, where `longest` is 10 minutes for `throttled` and `unavailable`, and 60 s for other classes. For `interrupted`, the random part is zero.
5. If the class is `operator` or the delay is zero, the task becomes ready again. Otherwise, the state becomes `retry_wait` with `wake_at = now + delay`.

### Submit and amend

A submission is an amendment of an empty graph with revision 0. Both follow the same steps, and a request that fails in steps 1 to 3 changes nothing.

1. **Check for deletion.** If the graph is `deleting`, a submission replies `graph_deleting` and an amendment replies `not_found`.
2. **Recognize a repeated request.** The `revision` table stores the request hash for each revision. If `base_revision + 1` exists and matches this request's hash, reply with the current revision and `replayed: true`. If it exists with a different hash, or if `base_revision` is higher than the current revision, reply `revision_conflict`. For a submission, `base_revision` is 0 and the error is `graph_exists`. Otherwise, if the graph is `canceled`, reply `graph_canceled`.
3. **Validate the resulting graph.** Every removed or rerun key exists, no key appears twice in `put` or in both `put` and `remove`, every dependency exists, there is no cycle, and the [limits](protocol.md#limits) hold. The host has already checked that the pools and the sink exist.
4. **Remove tasks.** For each removed task, supersede the current attempt, touch the pool if the task was `ready`, and delete the task's rows in `task`, `task_body`, `edge`, and `attempt`.
5. **Store new and changed tasks.** A new task gets the next `task_no`. If a `ready` task changes its pool or class, touch both pools now. If a task waits for its delay and the delay changes, move its `wake_at` by the difference, so that the new delay counts from the same moment. An attempt that is already granted or running keeps the slot it has.
6. **Find the affected tasks.** These are all new tasks, all tasks whose `spec_hash` changed, all tasks in `rerun`, and every task that depends on any of them directly or indirectly.
7. **Reset the affected tasks.** For each affected task, supersede the current attempt and touch the pool if the task was `ready`. Then set `state = blocked`, `generation` to the new revision, `tries = 0`, and `attempts = 0`, and clear `ready_at`, `wake_at`, and `inputs_hash`. For tasks in `rerun`, also clear `result_hash`.
8. **Count dependencies.** For each affected task, set `deps_left` to the number of unfinished dependencies. If it is zero, [resolve](#resolve) the task, in `task_no` order. A task without any dependency [begins](#shared-steps) in the same step.
9. Increase `revision`, store the request hash, set the graph to `active`, clear `settled_at`, and recompute `open_tasks`.

A task in `put` can carry a [result from before](protocol.md#results-from-before). If the task is new or its `spec_hash` changes, step 5 stores the result with its digest and sets `result_hash` to the `inputs_hash` that came with it. [Resolve](#resolve) then treats it like any other stored result. Otherwise, it is ignored.

An amendment that affects no tasks, such as a priority change on a settled graph, still ends with a new `graph.settled` event. The application can therefore wait for that event after every amendment.

### Resolve

This step runs when a task's last dependency has finished, loading the state and result digest of each dependency.

| Condition | Result |
|---|---|
| The task is no longer `blocked`, or `deps_left` is not zero | Nothing |
| A dependency with the condition `succeeded` did not succeed | finish(`skipped`). The event names the first such dependency in key order |
| `inputs_hash` equals `result_hash` | finish(`succeeded`) with the stored result and `reused: true` |
| Otherwise | Store `inputs_hash` and [begin](#shared-steps) the task |

Many tasks can reuse a result at once, and each result is read from storage and written into an event. The core therefore compares the hashes first and then loads the results of the matching tasks only, in `task_no` order. A task whose turn comes after `FOLLOW_UP_BYTES` of results were reused in this transaction does not change and is resolved again in the next one. The last result may exceed the limit, so every transaction finishes at least one task.

A task is skipped only after all of its dependencies have finished, so the outcome does not depend on the order in which they finish.

### Settle

If the graph is `active` and `open_tasks` is zero, the state becomes `settled`, `settled_at` is set, and `graph.settled` is appended.

If the graph is `deleting`, no slot is in use, and every `pool_link` has `acked_seq = seq`, delete all rows of the graph.

### Build a report

This step counts the `ready` tasks of each class, up to `WAITING_CAP`, reads the slots of that pool, and returns `SendReport` with the current `seq`. It sets `pool_link.wake_at = now + REPORT_REPEAT`, so the report is repeated until the pool confirms it.

### Accept a grant

A [grant](#grant) lists the slots that a pool offers to the graph.

1. If the graph does not exist, or if the incarnation in the grant is older, reply [`Gone`](#gone) and stop.
2. If the grant's `acked_seq` is higher than the stored value, update `acked_seq` and delete released slots with `released_seq ≤ acked_seq`. If `acked_seq` now equals `seq`, clear `pool_link.wake_at`.
3. Process the offers in slot-number order. Ignore any offer whose slot number is not higher than `pool_link.last_slot`; otherwise update `pool_link.last_slot` to that number. Because pools number slots in increasing order, this filters out duplicate and late offers, including offers for slots that were used and forgotten long ago.
4. Release the slot as `unused` if the graph is not `active`, if no task for this pool and class is `ready`, or if `now + START_WINDOW + max_attempt_ms + ACCEPT_MARGIN` is later than the slot's expiry.
5. Otherwise, pick the `ready` task in that pool and class with the lowest `task_no`. Create a `granted` attempt with `lease_until = now + START_WINDOW`, store the slot, set the task to `granted` with `wake_at = now + 30 s`, run touch(pool, later), and return `Dispatch`.

### Start, heartbeat and complete

The host verifies the [run token](#run-tokens) before creating any of these events. An attempt that no longer exists because its task was removed or the graph was deleted is treated as over.

**Start:**

| Attempt | Result |
|---|---|
| `granted`, before `lease_until` | The attempt and the task become `running`. Store `executor` and `started_at`, set `deadline = now + max_attempt_ms` and `lease_until = min(now + lease, deadline)`, run wake by(task, `lease_until`), increase `attempts`, and return `Undispatch`. An attempt that [goes on after a wait](#wait-and-wake) keeps its `deadline` and does not increase `attempts` |
| `running` with the same executor, before `lease_until` | Nothing changes. The reply is the same, with the remaining times |
| `running` with another executor | `already_started` |
| Anything else | `attempt_over` |

The reply contains the task's checkpoint if its generation is the current one.

**Heartbeat:** if the attempt is `running`, belongs to this executor, and has not reached `lease_until`, set `lease_until = min(now + lease, deadline)` and run wake by(task, `lease_until`), which usually changes nothing. Otherwise, reply `attempt_over`. A superseded attempt gets this reply, which is how executors learn to stop. If the heartbeat was accepted and carries a checkpoint, store it unless the task has a checkpoint of this generation with the same or a higher number.

**Reading inputs** changes nothing, so it is a query and not an event. It needs the same token and the same `executor` as `Complete`. If the attempt is `running`, return one page of the task's dependencies in key order, with their states, results, and errors. Otherwise, reply `attempt_over`. Dependencies cannot change while the attempt is running, because any amendment that affects them also supersedes the attempt.

**Complete:**

| Attempt | Report | Result |
|---|---|---|
| Not started, or started by another executor | Any | `not_started` |
| `succeeded` | Success | `accepted: true`, nothing changes |
| `failed` | Failure | `accepted: true`, nothing changes |
| `waited` | Waiting | `accepted: true`, nothing changes |
| `waited` | Anything else | `accepted: false`. The slot belongs to the next attempt |
| `running` or `lost`, in the current generation, and the task is not finished | Success | Accept, as described below |
| `running` and current | Waiting | [Wait](#wait-and-wake) |
| `running` and current | Failure | The attempt becomes `failed`, the slot is released with the class, and retry or fail runs |
| Anything else | Any | `accepted: false` with a reason. If the attempt still holds a slot, release it with the reported outcome |

Finishing a task as `succeeded` or `failed` here deletes its checkpoint.

Accepting a success stores the result, its digest, and `result_hash = inputs_hash`. If another attempt of the task is current, it is superseded. The accepted attempt becomes `succeeded`, its slot is released if it still holds one, and the task is finished as `succeeded`.

The reasons for a refusal are `task_finished`, `superseded` (a newer generation exists), `graph_canceled`, and `attempt_over` (a failure of an attempt that is no longer current).

### Wait and wake

A task can [wait for a job outside](protocol.md#jobs-outside) without an executor.

**Wait** ends the running attempt as `waited` and creates the next one, which goes on in its place:

1. The new attempt is `granted` with the same slot and the same `deadline`. The slot now names this attempt.
2. `granted_at` is the time at which an executor has to look after the job: `now` if the attempt is `woken`, and `now + check_after_ms` otherwise. If that is late, somebody still looks once before the time is over, because the news of the job can get lost: until `START_WINDOW` before the `deadline`, or a tenth of `max_attempt_ms` if that is less, `granted_at` is not later than this moment. After it, `granted_at` is not later than the `deadline`. `lease_until` is the `deadline`, because the job goes on and needs its slot whether somebody looks after it or not.
3. The task becomes `granted` with `wake_at = granted_at`. The attempt is not dispatched before that. The pool hears nothing, because the slot stays in use.

A `granted` attempt with a `deadline` is therefore one that goes on after a wait.

**Wake** looks at the current attempt of the task:

| Attempt | Result |
|---|---|
| `granted`, with `granted_at` in the future | Set `granted_at` to `now`, dispatch the attempt, and reply `true` |
| `granted` with a `deadline` | Reply `true`. An executor is about to look after the job |
| `running` | Set `woken` and reply `true`. The executor may be about to report that it waits |
| Anything else | Reply `false` |

### Timer

The timer handles all rows whose `wake_at` has passed, at most 1,000 per transaction. Rows that are left stay due, so the host sends the next `Timer` at once. This also applies to a due task that another event of the transaction has loaded without its current attempt.

| Row | Action |
|---|---|
| Task `blocked` | [Resolve](#resolve) |
| Task `granted`, before `granted_at` | Set `wake_at` to `granted_at` |
| Task `granted` with a `deadline`, `deadline` reached | The same as for a `running` task, and `Undispatch` is returned |
| Task `granted`, before `lease_until` | `Dispatch` again and set `wake_at` to the next time in `DISPATCH_REPEATS`. After the last one, set it to `lease_until`, or to `now + START_WINDOW` if the attempt has a `deadline` |
| Task `granted`, `lease_until` reached | The slot is released as `unused`, `Undispatch` is returned, the attempt is deleted, and the task becomes ready. No try is counted |
| Task `running`, before `lease_until` | Set `wake_at` to `lease_until` |
| Task `running`, `lease_until` reached | The attempt becomes `lost`. The slot is released and retry or fail runs, both with `timeout` if `deadline` has been reached, and with `lost` otherwise |
| The same, but `lease_until` was more than `LATE_TIMER` ago | [The engine was away](#after-an-interruption). Before the `deadline`, set `lease_until = min(now + lease, deadline)` and `wake_at = lease_until`. After it, the attempt ends as above, but with `interrupted` |
| Task `retry_wait` | The task becomes ready |
| Slot of a superseded attempt | Release it as `lost` |
| `pool_link` | [Report](#build-a-report) |
| `feed_wake_at` of the graph | `PushEvents`; see [Event feed](#event-feed) |
| Graph `settled` or `canceled`, all events acknowledged, `settled_at + retain_ms` reached | The same as [Delete](#cancel-and-delete) |

#### After an interruption

The timer runs within a second after a lease has ended. If it comes much later, the engine or its database was away, so the executors could not send heartbeats or reports either. Nobody knows then which of them have stopped. Ending all attempts as `lost` would cost every running task a try, and tasks on their last try would fail although their executors are about to report a success.

The core therefore gives such an attempt one more lease. An executor that has finished reports its outcome in this time, one that has stopped its work reports `interrupted`, and an attempt without an executor is lost when the new lease ends on time. The lease still never ends after the `deadline`, so the slot is not used longer than the pool expects.

### Cancel and delete

**Cancel** changes an `active` graph only. Every unfinished task is superseded and becomes `canceled` in one transaction. The graph becomes `canceled`, `settled_at` is set, and one `graph.canceled` event is appended. Canceled tasks have no events of their own.

**Delete** is refused with `graph_active` while the graph is `active`. Otherwise, the graph becomes `deleting`, `feed_wake_at` is cleared, and every pool is touched now. [Settle](#settle) erases the rows once all slots are released and all pools have confirmed the final report. Until then, the graph appears deleted to clients, and submitting the same ID returns `graph_deleting`.

### Event feed

Events are numbered from 1 in each graph. An event stays in the table until it is acknowledged.

- Appending an event to a graph with a sink sets `feed_wake_at = now` if it is null.
- When the feed is due and unacknowledged events exist, return `PushEvents` with the first 100 events or 1 MiB, whichever is less, and set `feed_wake_at = now + PUSH_TIMEOUT`. Only one batch is in flight at a time.
- `FeedAcked(seq)` deletes the events up to `seq`, sets `feed_tries` to zero, and sets `feed_wake_at` to `now` if more events are waiting, or clears it otherwise.
- `FeedFailed` increases `feed_tries` and sets `feed_wake_at` to `now` plus `min(5 min, 1 s × 2^feed_tries)`, multiplied by a random factor between 0.5 and 1.

A graph without a sink never pushes. `AckEvents` from the client has the same effect as `FeedAcked`.

### Recover

`Recover` runs once for each graph after a backup is restored. It sets the incarnation to `now`, marks every `granted` or `running` attempt as `lost`, makes the tasks of those attempts ready without counting a try, deletes all slots, and sets `seq = 1`, `acked_seq = 0`, and `last_slot = 0` in every `pool_link`, making each link due immediately. Unacknowledged events are pushed again under the new incarnation.

The host recovers graphs from the oldest to the newest. Their new incarnations then have the same order, which decides [which graph of an owner](#allocate) gets a slot first. Graphs that are recovered in the same millisecond can change places.

## Pool

### Events

| Event | Source |
|---|---|
| `Configure`, `Stop`, `Resume` | [Pool API](protocol.md#pool-api) |
| `Report` | A graph |
| `Gone` | A graph, in reply to a grant |
| `Timer` | The host |
| `Recover` | The operator, after restoring a backup |

Every event ends with [Allocate](#allocate). Each graph that receives a new offer gets a `SendGrant` with all of its open offers.

### Apply a report

1. If the report's incarnation is older than the stored one, ignore the report. If it is newer, delete all rows from the older incarnation.
2. If `seq` is not higher than the stored value, change nothing. Still send the reply below, because the previous one may have been lost.
3. For each released slot still recorded for this graph, delete the slot and apply its [outcome](#outcomes). Unknown slots were already handled.
4. For each held slot, clear `offered` and `wake_at`. Delete slots of this graph that are neither offered nor held.
5. Replace the graph's demand.
6. Run Allocate and reply with a grant for this graph.
7. If the report is marked `closed`, delete all rows of the graph.

### Allocate

The pool's state determines how many slots may be handed out. `used` is the number of existing slots, whether offered or held.

| State | Free slots |
|---|---|
| `open` | `working − used` |
| `probing` | `working − used`, but no more than the [trials](#probing) that may be added |
| `tripped`, `stopped` | None |

If the pool has a [rate](#rate), it also limits the number of slots that this transaction may hand out.

Then, for each class from 0 to 9:

1. Compute the number of slots that must stay free: the sum of `max(0, floor(reserved × working / capacity) − used in that class)` across all more urgent classes. A pool that was throttled keeps its reserved slots in proportion, so at least one slot stays open to every class. For the first trial of a `probing` pool, this number is 0.
2. While more slots are free than must stay free, choose a graph. A graph qualifies if its waiting tasks in this class outnumber its open offers in this class, if its owner has fewer than `max_per_owner` slots, whether offered or held, in all classes and graphs together, and if none of its offers is older than `OFFER_AGE`. Take the owner with the lowest `turn`, then the graph with the lowest incarnation, which is the oldest one, then the lowest graph ID in byte order.
3. Create a slot numbered `next_slot` with `offered = 1`, `wake_at = now + OFFER_REPEAT`, and `expires_at = now + START_WINDOW + max_attempt_ms + SLOT_MARGIN`. Set the owner's `turn` to `next_turn`, and increment `next_slot` and `next_turn`.

A graph confirms an offer within seconds. If it does not do so while it could still accept the offer, it cannot run its transactions, for example because its database fails. Each offer to it blocks a slot until `expires_at`, so without this rule such a graph would collect the slots of the pool one after the other. The repeated grants tell when it answers again: it returns the old offers as `unused`, and then it can get new ones.

`owner_turn` has one row per owner with waiting tasks. A newly waiting owner gets `next_turn`, placing it at the end of the line, and its row is deleted once it has no tasks waiting. New owners can therefore never delay an owner that is already waiting. An owner that has reached `max_per_owner` keeps its `turn` while it is passed over, so it is among the first to get a slot once it may have one again.

### Rate

A pool with a `rate` grants at most `rate_slots` slots in any period of `rate_ms`. It does not store the time of each grant. Instead, it divides the time into parts of `ceil(rate_ms / 20)`, which start at a multiple of this length, and `pool_rate` counts the slots that were granted in each of them.

1. Delete the parts that no longer count: those that began at least one part and `rate_ms` ago. After that time, no slot of the part belongs to a period that ends now. Also delete parts that begin more than `rate_ms` in the future, which only a wrong clock leaves behind. Without a rate, delete all parts.
2. The number of slots that may be handed out is `rate_slots` minus the sum of the other parts.
3. Each new slot increases the count of the current part.
4. If this limit was used up although the pool has free slots and tasks wait, set `rate_until` to the time at which the oldest part no longer counts. Otherwise, clear it.

A slot counts for up to 5% longer than the period, so the limit is never exceeded, but a pool that always has waiting tasks reaches only about 95% of its rate. On a shared database, [timers](storage-shared.md#timers) can be half a second late, which matters for periods of a few seconds. Slots are counted when they are granted. An attempt starts up to `START_WINDOW` later, usually within a second. A slot counts even if nobody starts its attempt, and a [job outside](#wait-and-wake) counts once, because all its attempts share a slot.

The rate does not change the order in which slots are handed out, so urgent classes come first, and the turns of the owners stay the same.

### Outcomes

Outcomes adjust how many slots the pool hands out. State changes apply only to slots numbered `epoch_slot` or higher, except [while `probing`](#probing). Whenever the pool's state changes, `epoch_slot` is set to `next_slot`, so outcomes from attempts granted before the change cannot stop a pool that was just resumed. The change from `probing` to `open` is the exception: it keeps `epoch_slot`, because the outcomes of the trials still say how the service is doing.

| Outcome | Capacity | State |
|---|---|---|
| `succeeded` | | `failures = 0`. `probing` becomes `open` |
| `transient` | | `probing` becomes `open` with `failures = 0`; otherwise nothing |
| `throttled` | If the last reduction was at least 5 s ago, `working = max(1, floor(working × 0.7))`, but never more than `capacity`. Set `recover_at = now + 30 s` in either case | As for `succeeded` |
| `unavailable` | | `failures` increases. At 10, or while `probing`, the pool becomes `tripped` until `now + min(5 min, 30 s × 2^(failures − 10))` |
| `permanent` | | As for `succeeded` |
| `operator` | | The pool becomes `stopped` |
| `lost`, `timeout`, `interrupted`, `unused` | | Nothing. While `probing`, the [wait](#probing) for more trials starts again |

While a pool is `stopped`, outcomes do not change its state.

### Probing

A pool that was `tripped` tests the service with a few attempts before it grants all slots again. While it is `probing`, slots numbered `epoch_slot` or higher are its trials, except for offers older than `OFFER_AGE`, which nobody will accept.

| Trials | How many may be added |
|---|---|
| None | One |
| Some are still offered, or `state_until` is in the future | None |
| All are held, and `state_until` is empty or has passed | As many as there are now. If `working − used` is not higher than that, the pool becomes `open` instead |

Whenever trials are granted, `state_until` is set to `now + 60 s`. An attempt that has run for a minute without reporting `unavailable` is a weak sign that the service answers, so the number of trials doubles about once a minute. Without this rule, a short outage would leave a pool with a single running attempt for as long as that attempt takes.

A pool that opens this way keeps its `failures`, because no attempt has proven anything yet. The next `unavailable` of a trial or a later attempt therefore trips it again at once, with a longer pause.

Attempts that were granted before the pool tripped can still be running while it is `probing`:

| Outcome of an older attempt | Effect |
|---|---|
| `succeeded`, `transient`, `throttled`, `permanent` | The service answers, so the pool becomes `open` with `failures = 0`, as after the same outcome of a trial |
| `unavailable` | `state_until = now + 60 s` |
| `operator`, `lost`, `timeout`, `interrupted`, `unused` | Nothing |

A trial that nobody started, whose executor disappeared or was stopped, or that ran out of time proves nothing. It stops counting when its slot is returned, and these outcomes set `state_until = now + 60 s`. The pool does not know whether a held slot has been started. Without executors, trials are returned after `START_WINDOW`, so their number stops growing after a few minutes and then falls back to one, unless the pool had so few free slots that it opened before.

### Pool timer

| Condition | Action |
|---|---|
| A slot has reached `expires_at` | Delete it |
| An offered slot has reached `wake_at` | Send the grant again and set `wake_at = now + OFFER_REPEAT` |
| `state_until` reached | Clear it. If the pool is `tripped`, it becomes `probing` |
| `rate_until` reached | [Allocate](#allocate) deletes the part and hands out more slots |
| `recover_at` reached | Increase `working` by `ceil(capacity / 20)`, up to `capacity`. Set `recover_at = now + 30 s`, or clear it if `capacity` is reached |

### Configure, stop and resume

**Configure** stores the settings. A lower capacity applies at once: `working` is reduced to it, and no new slots are handed out until enough are returned. A higher capacity applies at once unless the pool is recovering from throttling, in which case `working` continues to rise in steps. A new `max_attempt_ms` or `route` applies to slots granted afterwards. So does a new `max_per_owner`: if it is lower, attempts that are already running continue, and their owner gets no new slots until it has fewer than that. A new `rate` counts the slots that were granted before, as far back as the old one did. If the parts of its period are shorter than the old ones, the slots of each old part count as granted at the end of that part, or now if it has not ended.

**Stop** makes the pool `stopped`. **Resume** makes it `open` with `failures = 0`. Neither changes `working`.

**Recover** deletes all slots, demand, graphs, and turns, but not the counts of the rate. Graphs report again when they recover.

## Internal messages

Graphs and pools exchange three JSON messages. Each message carries the full current state rather than a delta, so the next message repairs a lost one and duplicate messages have no effect. Times are absolute, in milliseconds since the Unix epoch.

These messages are not part of the public protocol. A release understands the messages of the previous release, and a new field stays optional for one release.

### Report

From a graph to a pool:

```json
{
  "v": 1,
  "graph": { "namespace": "press", "id": "book-9", "incarnation": 1798243200000 },
  "pool": "render-api",
  "owner": "user-42",
  "seq": 18,
  "waiting": { "2": 140 },
  "held": [71, 72],
  "released": [{ "slot": 70, "outcome": "succeeded" }],
  "closed": false
}
```

`waiting` counts the `ready` tasks in each class, up to 1,000. `held` lists all slots in use, and `released` lists all slots whose release the pool has not yet confirmed. `closed` is true if the graph is being deleted and holds no slots from this pool.

### Grant

From a pool to a graph:

```json
{
  "v": 1,
  "graph": { "namespace": "press", "id": "book-9", "incarnation": 1798243200000 },
  "pool": "render-api",
  "acked_seq": 18,
  "route": "render-workers",
  "max_attempt_ms": 600000,
  "offers": [{ "slot": 73, "class": 2, "expires_at": 1798244220000 }]
}
```

`acked_seq` is the sequence number of the last report that the pool applied. `offers` lists every slot that the graph has not confirmed yet.

### Gone

Sent in reply to a grant when the target graph does not exist or has a newer incarnation. The pool deletes all rows for that graph up to the incarnation in the message.

```json
{ "v": 1, "graph": { "namespace": "press", "id": "book-9", "incarnation": 1798243200000 } }
```

### Typical exchange

```
executor          graph                              pool
   │  complete      │                                  │
   ├───────────────▶│ task 1 done, slot 70 released    │
   │                ├─ report 18: released 70 ────────▶│ slot 70 free
   │                │◀──────── grant: acked 18, 73 ────┤ slot 73 offered
   │◀── dispatch ───┤ task 2 gets slot 73              │
   │  start         │                                  │
   ├───────────────▶│                                  │
   │                ├─ report 19: held 73 ────────────▶│ offer confirmed
```

Report 19 may wait up to ten seconds. If another task finishes in the meantime, one report covers both changes, so a busy graph sends about one report for each finished task.

## Byte formats

Hashes and run tokens use a single encoding for field lists. Each field is written as its byte length (a 32-bit big-endian integer) followed by its content. A missing value is written as length `0xFFFFFFFF` with no content. Integers are 64-bit big-endian, and text is UTF-8.

### Hashes

All hashes in the table are SHA-256 over a field list. The digest of a result is the SHA-256 of its exact bytes, or the value that the executor supplied. Every stored value has 33 bytes: the version `0x01`, then the digest.

| Hash | Fields in order |
|---|---|
| `spec_hash` | `stepwell.spec.1`, kind, payload bytes, then for each dependency in key order: key, condition code |
| `inputs_hash` | `stepwell.inputs.1`, the 33 bytes of `spec_hash`, then for each dependency in key order: key, state code, result digest or missing |
| Request hash of a submission | `stepwell.submit.1`, owner, sink or missing, `retain_ms`, then for each task in order: key, pool, class, `max_tries`, `max_attempts`, `spec_hash`, then `delay` and `delay_ms` if it has a delay, and the fields of `known` |
| Request hash of an amendment | `stepwell.amend.1`, `base_revision`, then for each task in `put`: `put` and the fields of a task as in a submission; for each key in `remove`: `remove`, key; for each key in `rerun`: `rerun`, key |

The fields of `known` are `known`, the SHA-256 of the exact bytes of the result, its digest, and its `inputs_hash`, the last three with 33 bytes each. They are left out if the task has no result from before.

Codes, classes, and counts are integer fields. The codes are listed in [storage.md](storage.md#encoding). Key order is byte order. A dependency's digest is present only if the dependency succeeded.

Payload bytes are hashed verbatim as received. Two payloads that differ only in whitespace produce different hashes, which can cause an unnecessary run but never an incorrect reuse.

### Run tokens

A run token proves that the caller received a specific attempt. It is computed when needed and never stored.

```
swr_<key number>_<incarnation>_<base64url without padding of HMAC-SHA256(key, fields)>
fields: stepwell.run.1, namespace, graph ID, incarnation, task key, attempt
```

An executor request names the namespace, the graph, the task, and the attempt, and the token itself carries the incarnation. The host can therefore verify a token without reading storage. It passes the incarnation along with the event, and the graph treats any attempt from another incarnation as over.

The signing key is one of the engine's [secrets](operations.md#secrets). `attempt.token_key` records its key number, so repeated dispatches produce the same token even after a new key is added.

### Test vectors

An implementation has to reproduce these values. Stored hashes are shown in hexadecimal, including the version byte.

The field list of the first row, before hashing:

```
0000000f7374657077656c6c2e737065632e31 0000000672656e646572 0000000a7b2270616765223a317d
```

| Value | Input | Result |
|---|---|---|
| `spec_hash` A | Kind `render`, payload `{"page":1}`, no dependencies | `017d54ddb94e9d0b191a2ecc7e793fde3fc8357a80449c46c69f3f2e52194d983e` |
| `spec_hash` B | Kind `bind`, payload `{"format":"pdf"}`, depends on `page-1/render` with the condition `settled` | `0187afc7f10aa2fe26fcc24c16cd6dcefe5b21f6683cd2b9745706e130f2089e09` |
| Result digest | `{"ref":"pages/1.png"}` | `0101a4693341b47c4e8fdfe45b14fc9374e132fd7066fdfca1f227967883aba276` |
| `inputs_hash` of B | `page-1/render` succeeded with the digest above | `017e2e560818da3ad6c9fe97a346b402b663eaa685931a9747538528d0e7979479` |
| `inputs_hash` of B | `page-1/render` failed | `014baeaeed7438e91608bbd58a155383630c5c5bfecdaa0252965446c1efa371e4` |
| Submission | Owner `user-42`, sink `app`, `retain_ms` 604800000, then task A `page-1/render` in pool `render-api` and task B `book` in pool `cpu`, both with class 2, `max_tries` 5, and `max_attempts` 50 | `01f9dc1ac7320ba89eb56dfb756f2103a2d80e95407b9f576ba14a9b995d82342f` |
| The same submission | Task A has a `delay_ms` of 60000 | `0170b911753ef485c97a17809fe240f2bebbd7e03c30ef59466bbd55db852a5529` |
| Amendment | `base_revision` 1, `put` of task A with class 0, `rerun` of `book` | `0101dadbe713579b31477ee9238483a15f30b5501aa1c8486848ea6c71078bff0b` |

The run token for namespace `press`, graph `book-9`, incarnation 1798243200000, task `page-1/render`, and attempt 311, signed with key 1, whose 32 bytes are `00 01 02 … 1f`:

```
swr_1_1798243200000_3OQHUtV2n0o8CIYBPQDETDm4LmhQelxvOy6C7h5ytDA
```
