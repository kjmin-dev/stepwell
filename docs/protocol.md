# Protocol

This document specifies stepwell's public interface: HTTP requests from applications, executors, and operators; attempt messages in queues; and events sent to applications. [design.md](design.md) explains the terms.

## Principles

1. **Every request can be repeated.** If a connection breaks before the response arrives, the caller sends the same request again. The engine recognizes requests it has already applied.
2. **Durations are relative.** A response to an executor contains remaining time, not a wall-clock deadline, so clocks do not need to agree. The caller measures time from the moment it sent the request.
3. **Large data stays outside.** Payloads and results are limited to 64 KiB. Larger data belongs in the application's own storage and is passed by reference.

## Requests

All endpoints use HTTP with UTF-8 JSON bodies. On Cloudflare, a Worker can send the same requests through a service binding.

| Header | Value |
|---|---|
| `Authorization` | `Bearer <token>`, required everywhere |
| `Content-Type` | `application/json`, required for requests with a body |
| `Stepwell-Run-Token` | The run token, for `GET …/attempts/inputs` only |

Successful responses return status 200 unless specified otherwise. Status 204 responses have no body.

### Access

Each API token belongs to one namespace and has one scope. Graph and pool names are unique within a namespace, so several applications can share an engine without seeing each other. [operations.md](operations.md#api-tokens) describes how tokens are created and replaced.

| Scope | May |
|---|---|
| `client` | Submit, amend, cancel, read, and delete graphs; wake tasks; read and acknowledge events |
| `executor` | Claim, start, extend, and complete attempts, read their inputs, and wake tasks |
| `admin` | Configure, stop, resume, and read pools; list and read graphs |

### Identifiers

Names of graphs, pools, tasks, owners, kinds, routes, sinks, and executors are case-sensitive and have 1 to 128 characters from this set:

```
A-Z a-z 0-9 . _ ~ : / @ + -
```

Namespaces use the same character set. Names in URL paths are percent-encoded, so `page-1/render` becomes `page-1%2Frender`.

A graph ID should not be reused after its graph is deleted. The engine supports it, but an application or executor that stores data under the graph ID could confuse the old graph with the new one.

### Paging

List endpoints accept `limit` and `cursor`. The response contains `next`, the `cursor` for the next page, or `null` on the last page. Cursor contents are unspecified. A page can be shorter than `limit` because it also ends at 1 MiB.

### Limits

| Item | Limit |
|---|---|
| Tasks in a graph | 20,000 |
| Dependencies in a graph | 100,000 |
| Distinct pools in a graph | 32 |
| Amendments of a graph | 100,000 |
| Payload or result | 64 KiB |
| Checkpoint | 16 KiB |
| Error message | 4 KiB; longer messages are truncated |
| Request body | 8 MiB; build larger graphs across several amendments |
| `max_tries` | 1 to 100, default 5 |
| `max_attempts` | 1 to 1,000, default 50, or `max_tries` if that is higher |
| `retain_ms` | 0 to 100 years, default 7 days |
| `retry_after_ms` | 0 to 1 hour; larger values are clamped |
| `wait_ms` | 0 to 30 seconds |
| `check_after_ms` | 1 second to 24 hours; other values are clamped |
| `limit` | 1 to 500, default 100. For `claim`, 1 to 100, default 1 |
| Pool capacity | 0 to 1,000 |
| Rate of a pool | 1 to 1,000,000 slots in 1 second to 24 hours |
| `max_attempt_ms` | 1 second to 24 hours |

Requests that exceed a limit return `too_large` if a body, payload, result, or checkpoint is too large, `invalid_graph` if a graph is too large, and `invalid_request` otherwise.

## Client API

| Request | Purpose |
|---|---|
| [`PUT /v1/graphs/{graph}`](#submit) | Submit a graph |
| [`PATCH /v1/graphs/{graph}`](#amend) | Amend a graph |
| [`POST /v1/graphs/{graph}/cancel`](#cancel-and-delete) | Cancel a graph |
| [`DELETE /v1/graphs/{graph}`](#cancel-and-delete) | Delete a settled or canceled graph |
| [`GET /v1/graphs/{graph}`](#read-a-graph) | Read the state of a graph |
| [`GET /v1/graphs/{graph}/tasks`](#read-tasks) | List tasks |
| [`GET /v1/graphs/{graph}/tasks/{task}`](#read-tasks) | Read one task with its payload and attempts |
| [`POST /v1/graphs/{graph}/tasks/{task}/wake`](#jobs-outside) | Announce news of a job outside |
| [`GET /v1/graphs/{graph}/events`](#read-events) | Read events |
| [`POST /v1/graphs/{graph}/events/ack`](#read-events) | Acknowledge events |
| `GET /v1/graphs` | List graphs. Requires the `admin` scope |

### Submit

```json
{
  "owner": "user-42",
  "sink": "app",
  "retain_ms": 604800000,
  "tasks": [
    {
      "key": "page-1/render",
      "kind": "render",
      "pool": "render-api",
      "class": 2,
      "max_tries": 5,
      "max_attempts": 50,
      "payload": { "page": 1 }
    },
    {
      "key": "book",
      "kind": "bind",
      "pool": "cpu",
      "class": 2,
      "after": [{ "key": "page-1/render", "on": "settled" }],
      "payload": { "format": "pdf" }
    }
  ]
}
```

| Field | Meaning |
|---|---|
| `owner` | Required. The account used for fair sharing |
| `sink` | Optional. Name of an operator-configured destination for [pushed events](#pushed-events) |
| `retain_ms` | Optional. How long the graph is kept after it settles and its events are acknowledged. With the highest value, 3,155,760,000,000, it is kept until it is deleted |
| `tasks` | Required, may be empty |
| `tasks[].key` | Required. Identifies the task for the lifetime of the graph |
| `tasks[].kind` | Required. Tells the executor what to do |
| `tasks[].pool` | Required. The pool must exist |
| `tasks[].class` | Required. Priority from 0 (most urgent) to 9 |
| `tasks[].max_tries` | Optional. Failed attempts of the classes that [count as a try](design.md#errors-and-retries) before the task fails |
| `tasks[].max_attempts` | Optional. Started attempts of any class before the task fails |
| `tasks[].delay_ms` | Optional. How long the task waits after its last dependency has finished, or after the submission if it has none, up to 365 days. See [below](#delays) |
| `tasks[].after` | Optional. Dependencies, each with a `key` and a condition `on` (`succeeded` by default, or `settled`) |
| `tasks[].payload` | Optional JSON value, `null` by default. The engine keeps its exact bytes |
| `tasks[].known` | Optional. A [result from before](#results-from-before) |

Within a graph, tasks of the same class are served in the order of this list. Tasks added later follow.

The response status is 201, or 200 if the same graph was already submitted:

```json
{ "graph": "book-9", "incarnation": 1798243200000, "revision": 1, "replayed": false }
```

The engine recognizes a repeated submission even after the graph has been amended, returning the current `revision`. A submission that differs from the first one fails with `graph_exists`. Two submissions are equal if all fields match and the payloads have identical bytes. Field order and whitespace outside payloads do not matter.

### Delays

A task with a `delay_ms` waits before it asks for a slot: a reminder a day after an invoice, or a check an hour after a deployment. The wait uses neither a slot nor an executor, and it survives restarts of the engine.

- Its state is `retry_wait` during the delay, with 0 `attempts`. The time does not count as `wait_ms` in the event.
- Each generation waits once. A retry does not wait for the delay again, and a result that is [reused](#results-from-before) does not wait at all.
- An amendment can change the delay without running the task again. If the task is waiting, the new delay counts from the same moment as the old one, so removing the delay starts the task at once.
- The delay is the shortest time. The pool may let the task wait longer.

Engines that know this field list `task_delay` in their [features](#engine-information).

### Amend

```json
{
  "base_revision": 7,
  "put": [
    { "key": "page-1/render", "kind": "render", "pool": "render-api", "class": 0, "payload": { "page": 1, "zoom": 2 } }
  ],
  "remove": ["page-9/render"],
  "rerun": ["book"]
}
```

- `put` adds a task or replaces the full definition of an existing task. If only the pool, class, `max_tries`, `max_attempts`, or `delay_ms` changes, the task does not run again.
- `remove` deletes a task. Any task that depends on it must be changed or removed in the same amendment.
- `rerun` makes a task run again even though its definition did not change.

An amendment applies in full or not at all. It increments the revision by one, and every affected task runs again in a new [generation](core.md#identity).

```json
{ "graph": "book-9", "incarnation": 1798243200000, "revision": 8, "replayed": false }
```

`base_revision` is the revision the caller last saw. If another amendment was applied in the meantime, the request fails with `revision_conflict`. If this exact amendment was already applied on top of `base_revision`, the request succeeds with `replayed: true` and the current revision.

Tasks cannot create other tasks. If a task's result determines further work, the application reads its event and amends the graph.

### Results from before

Every result comes with an `inputs_hash`, which identifies the inputs that produced it: the kind and the payload of the task, its dependencies, and their outcomes. An application that keeps results can add them to the tasks of a new graph:

```json
{
  "key": "page-1/render",
  "kind": "render",
  "pool": "render-api",
  "class": 2,
  "payload": { "page": 1 },
  "known": { "result": { "ref": "pages/1.png" }, "digest": "sha256:9f86…", "inputs_hash": "sha256:3b0c…" }
}
```

When the dependencies of the task have finished, the engine compares `inputs_hash` with the current inputs. If they are the same, the task succeeds with this result, and its event says `reused`. Otherwise, the task runs. The application can therefore add every result that it still has and change the definitions at the same time. Only what a change affects runs again, as in an amendment.

This continues work after its graph was deleted, or in another engine:

- Copy the three fields from the event `task.succeeded` or from `GET …/tasks`. The `inputs_hash` has no other meaning, and its form can change.
- Give the new graph a new ID. Generations start again, so with the old ID, the [key of an event](#processing-events-exactly-once) could be one that the application has already processed.
- An amendment can contain `known` as well. It has an effect only on tasks that are new or whose definition changes, and not on tasks in `rerun`.
- Tasks that failed have no result, so they run again.

### Cancel and delete

`POST …/cancel` takes no body. It cancels all unfinished tasks in an active graph and returns the graph's state. A settled or canceled graph is unchanged.

```json
{ "graph": "book-9", "state": "canceled", "revision": 8 }
```

`DELETE` returns 202 once deletion starts and 204 if the graph does not exist. An active graph fails with `graph_active` and must be canceled first. Unacknowledged events are deleted as well. The ID cannot be reused until all attempts of the graph have ended and its pools have confirmed this, which takes about a minute at most, or three if a pool allows attempts of more than five minutes.

### Read a graph

```json
{
  "graph": "book-9",
  "incarnation": 1798243200000,
  "owner": "user-42",
  "sink": "app",
  "state": "active",
  "revision": 8,
  "created_at": 1798243200000,
  "settled_at": null,
  "retain_ms": 604800000,
  "tasks": { "blocked": 1, "ready": 140, "granted": 2, "running": 13, "retry_wait": 0, "succeeded": 844, "failed": 0, "skipped": 0, "canceled": 0 },
  "events": { "last_seq": 850, "acked_seq": 844 }
}
```

Points in time are milliseconds since the Unix epoch.

`GET /v1/graphs` returns `{ "graphs": [{ "graph", "incarnation", "owner" }], "next" }` for all graphs that are not deleted, in no particular order.

### Read tasks

`GET …/tasks` accepts `state`, `limit`, and `cursor`, and returns tasks in submission order:

```json
{
  "tasks": [
    {
      "key": "page-1/render",
      "kind": "render",
      "pool": "render-api",
      "class": 0,
      "max_tries": 5,
      "max_attempts": 50,
      "state": "succeeded",
      "generation": 8,
      "tries": 1,
      "attempts": 2,
      "result": { "ref": "pages/1.png" },
      "digest": "sha256:9f86…",
      "inputs_hash": "sha256:3b0c…",
      "error": null
    }
  ],
  "next": null
}
```

`result`, `digest`, and `inputs_hash` are `null` unless the state is `succeeded`, and `error` is `null` unless it is `failed`. The result of a task that succeeded can also be `null`, if its executor reported that.

A task with a delay also has the field `delay_ms`.

`GET …/tasks/{task}` returns the same object with three more fields: `payload`, `after`, and `history`, which lists the last 100 attempts, newest first:

```json
{ "attempt": 311, "generation": 8, "state": "succeeded", "executor": "3f0c…", "granted_at": 1798243201000, "started_at": 1798243205200, "ended_at": 1798243207050, "error_class": null }
```

### Read events

`GET …/events?after=12&limit=100&wait_ms=30000` returns events with sequence numbers greater than `after`. If none are ready, the engine waits up to `wait_ms` for new events, returning an empty list if none arrive. If too many requests wait already, the engine returns the empty list at once, and the caller pauses before it asks again. The same applies to [`claim`](#attempt-messages).

```json
{ "graph": "book-9", "incarnation": 1798243200000, "events": [], "last_seq": 12 }
```

`POST …/events/ack` with `{ "incarnation": 1798243200000, "seq": 12 }` acknowledges all events up to that number and returns 204. Acknowledged events are deleted. If the incarnation does not match the current one, the request has no effect and returns `incarnation_changed`. A `seq` higher than the last event returns `invalid_request`.

## Events

Each graph has its own sequence of events, numbered from 1 without gaps.

| `type` | Further fields |
|---|---|
| `task.succeeded` | `task`, `generation`, `result`, `digest`, `inputs_hash`, `reused`, `timing` |
| `task.failed` | `task`, `generation`, `error`, `timing` |
| `task.skipped` | `task`, `generation`, `dependency` |
| `graph.settled` | `revision`, `tasks` with the number of tasks in each state |
| `graph.canceled` | `revision` |

```json
{
  "seq": 12,
  "at": 1798243207050,
  "type": "task.succeeded",
  "task": "page-1/render",
  "generation": 8,
  "result": { "ref": "pages/1.png" },
  "digest": "sha256:9f86…",
  "inputs_hash": "sha256:3b0c…",
  "reused": false,
  "timing": { "attempts": 2, "tries": 1, "wait_ms": 4200, "run_ms": 1850 }
}
```

- A task produces exactly one event for each generation in which it succeeds, fails, or is skipped. If an amendment starts a new generation before the task finishes, the old generation produces no event.
- `reused` is true when the result comes from an earlier generation or from [`known`](#results-from-before). No attempt ran, and `timing` is `null`.
- `error` is `{ "class": "permanent", "message": "…" }`. Its class is one of the [error classes](design.md#errors-and-retries). If `max_attempts` was reached, the message says so.
- `dependency` is the key of the dependency that caused the task to be skipped.
- Every amendment is followed by a `graph.settled` event for that revision or a later one, unless the graph is canceled.

`timing` describes the generation:

| Field | Meaning |
|---|---|
| `attempts` | Attempts that were started |
| `tries` | Failed attempts that count toward `max_tries` |
| `wait_ms` | Time from when the task first became ready until the last attempt started |
| `run_ms` | Time from that start until the outcome was known |

### Processing events exactly once

An event can arrive more than once. An application processes each event in a single transaction alongside its own data, using a unique key to detect duplicates:

- For task events, the key is the graph, task, and generation. This key stays valid even if the engine is [restored from a backup](operations.md#restoring-a-backup) and repeats events under different sequence numbers. Use it for usage records and anything else that must happen once.
- `seq` lets the application skip events it has already processed, and is valid only together with `incarnation`. When the incarnation changes, the application starts over from the first sequence number it receives.

### Pushed events

If a graph names a `sink`, the engine pushes its events to the destination configured by the operator under that name, using an HTTP `POST` or a Cloudflare service binding:

```json
{ "v": 1, "graph": "book-9", "incarnation": 1798243200000, "events": [] }
```

- Each batch has at most 100 events or 1 MiB.
- Any 2xx response within 30 seconds acknowledges the whole batch. Any other outcome, including a redirect, counts as a failure, and the engine resends the batch after a delay of up to five minutes. The engine never gives up.
- Batches for a graph arrive in order, and the next batch is sent only after the previous one is acknowledged. Different graphs are independent.

A graph without a sink keeps its events until the application reads and acknowledges them.

Pushed requests are signed if the sink has a signing key, which is optional only for service bindings. Signatures follow [Standard Webhooks](https://www.standardwebhooks.com), which has libraries in many languages:

| Header | Value |
|---|---|
| `webhook-id` | `evb_` followed by 22 characters identifying the batch |
| `webhook-timestamp` | Send time in seconds |
| `webhook-signature` | `v1,` followed by the Base64 HMAC-SHA256 over `<id>.<timestamp>.<body>`. During key rotation, one signature per key, separated by spaces |

The receiver must verify the signature against the unmodified body and reject timestamps that differ from its clock by more than five minutes.

## Executor API

### Attempt messages

An executor receives attempts from a queue on Cloudflare or by claiming them from the standalone server. Both deliver the same message:

```json
{
  "v": 1,
  "graph": "book-9",
  "task": "page-1/render",
  "kind": "render",
  "attempt": 311,
  "token": "swr_1_1798243200000_3OQHUtV2n0o8CIYBPQDETDm4LmhQelxvOy6C7h5ytDA"
}
```

`attempt` is unique within the graph.

`POST /v1/routes/{route}/claim` with `{ "limit": 4, "wait_ms": 30000 }` returns up to `limit` attempts as `{ "attempts": [] }`. If none are available, the engine waits up to `wait_ms`. An attempt claimed but not started within 30 seconds is offered again. The time doubles with every further claim. This endpoint exists only on the standalone server.

### Attempt requests

| Request | Purpose |
|---|---|
| `POST /v1/graphs/{graph}/attempts/start` | Begin the attempt |
| `GET /v1/graphs/{graph}/attempts/inputs` | Read the results of the dependencies |
| `POST /v1/graphs/{graph}/attempts/heartbeat` | Extend the lease |
| `POST /v1/graphs/{graph}/attempts/complete` | Report the outcome |

The three `POST` requests identify the attempt in the body:

```json
{ "task": "page-1/render", "attempt": 311, "token": "swr_1_…", "executor": "3f0c9a52-7a40-4e0b-9d0e-6c1d5f0a2b11" }
```

`executor` identifies a single handling of a message, not a machine. An executor generates a fresh random value for each message it receives and reuses that value across all requests for the attempt. If two executors receive the same message, they send different values and only one is admitted.

**Start** returns:

```json
{
  "generation": 8,
  "payload": { "page": 1 },
  "inputs": 0,
  "tries": 1,
  "max_tries": 5,
  "attempts": 2,
  "max_attempts": 50,
  "checkpoint": { "number": 3, "value": { "job": "r-81" } },
  "lease_ms": 180000,
  "heartbeat_ms": 60000,
  "remaining_ms": 600000
}
```

`inputs` is the number of dependencies, `tries` is the number of tries used before this attempt, and `attempts` is the number of started attempts in this generation, including this one. `checkpoint` is what an earlier attempt of this generation has saved, or `null`. `lease_ms` and `heartbeat_ms` depend on the `max_attempt_ms` of the pool: 60 and 20 seconds up to five minutes, and 180 and 60 seconds above. Executors use the values from the response.

**Inputs** takes `task`, `attempt`, `executor`, `limit`, and `cursor` as query parameters and reads the run token from the `Stepwell-Run-Token` header so the token stays out of access logs. It returns dependencies ordered by key:

```json
{
  "inputs": [
    { "key": "page-1/render", "on": "settled", "state": "succeeded", "result": { "ref": "pages/1.png" }, "digest": "sha256:9f86…", "error": null }
  ],
  "next": null
}
```

**Heartbeat** returns `{ "lease_ms": 180000, "remaining_ms": 540000 }`. The body can also contain a checkpoint:

```json
{ "checkpoint": { "number": 4, "value": { "job": "r-81", "done": 12 } } }
```

A checkpoint is a small JSON value that tells the next attempt where to continue, for example the number of a job at an external service, which would cost money a second time. The response confirms that it is stored. An executor can send a heartbeat at any time to save one.

- `number` puts the checkpoints of a generation in order. The first one that an attempt sends has the number from `start` plus one, or 1 if there was none. The engine ignores a number that is not higher than the stored one, so a request that arrives twice or late never brings back an older value.
- A checkpoint belongs to one generation. It is deleted when the task finishes, and a new generation starts without one.
- It does not replace the result, and applications do not see it.

**Complete** adds an `outcome` field to the body, set to one of these:

```json
{ "succeeded": { "result": { "ref": "pages/1-311.png" }, "digest": "sha256:9f86…" } }
```

```json
{ "failed": { "class": "throttled", "message": "429 from render-api", "retry_after_ms": 2000 } }
```

```json
{ "waiting": { "check_after_ms": 60000 } }
```

The last one is for [jobs outside](#jobs-outside).

`digest` is optional and identifies the content the task produced, formatted as `sha256:` followed by 64 lowercase hexadecimal digits. If a later run produces the same digest, dependent tasks keep their results. Without a digest, the engine uses the SHA-256 of the `result` bytes.

The response says whether the report was accepted. A repeated report gets the same answer as the first one:

```json
{ "accepted": false, "reason": "superseded" }
```

| `reason` | Meaning |
|---|---|
| `task_finished` | Another attempt was faster, or the task has failed because its last try ran out of time |
| `superseded` | An amendment started a new generation |
| `graph_canceled` | The graph was canceled |
| `attempt_over` | The attempt failed after the engine had already given up on it |

### Jobs outside

Some services take a job, work on it for minutes or hours, and report later. An executor does not have to wait for them:

1. It begins the job and saves its number as a [checkpoint](#attempt-requests).
2. It completes the attempt with `waiting` and can work on something else. The attempt ends in the state `waited`.
3. After `check_after_ms`, the engine dispatches another attempt. If this time is longer than the attempt may run, the engine does so once shortly before the end. An executor starts it, finds the number in the checkpoint, and asks the service for the result. Then it reports the result, or `waiting` once more.

If the service can call a webhook, its receiver sends this request, and the engine dispatches the next attempt at once:

`POST /v1/graphs/{graph}/tasks/{task}/wake` takes no body and needs the scope `client` or `executor`. It returns `{ "woken": true }`, or `false` if the task does not wait for a job. It can be repeated, and it is not lost if it arrives before the attempt has been completed. It carries no result, so a request that comes too early or too often only makes an executor look once more.

- The task keeps its slot in the pool all the time, because the job still uses the service. Its state is `granted` until the next attempt starts. If no executor is available, the engine offers the attempt again every few minutes.
- All attempts of a job share the time limit `max_attempt_ms`, which starts with the first one. After that, the task fails with `timeout` or is tried again, and the checkpoint is still there.
- Together, they count as one attempt for `max_attempts` and in the `timing` of the event, and waiting never costs a try.
- If the graph is canceled or the task runs again because of an amendment, the slot becomes free at once. The engine cannot stop the job. An application that needs this stops it at the service.
- Each look costs about as much as a short attempt. If there is a webhook, a long `check_after_ms` is enough for the case that its request gets lost.

### Obligations of an executor

The engine's guarantees depend on these rules. The [SDK](sdk.md) implements them.

1. **Start before working.** Call `start` first. On `already_started` or `attempt_over`, drop the message without doing any work.
2. **Stop in time.** While working, send a heartbeat every `heartbeat_ms`. Stop when a heartbeat returns `attempt_over`, when `lease_ms` has passed since the last successful heartbeat or start was sent, or when `remaining_ms` has passed since the same request was sent. Stopping includes canceling requests to external services.
3. **Do not overwrite other attempts.** Include the attempt number in the name of every external output because two attempts can overlap in storage even if they do not overlap in time.
4. **Report until acknowledged.** Repeat `complete` after connection errors and after every error with `retryable: true`. Report a finished result even if the lease expired in the meantime; the engine still accepts it if the task has not finished in this generation. After an interruption of the engine itself, every attempt gets one more lease for that.
5. **Classify errors carefully.** `throttled`, `unavailable`, and `operator` slow down or stop the whole pool and do not count as tries. Use them only when the external service indicates so. Report `interrupted` if the executor itself has to stop, so that another one can go on at once and no try is lost, and `timeout` if the attempt has run out of time. `lost` cannot be reported.

## Pool API

All requests require the `admin` scope.

| Request | Purpose |
|---|---|
| `PUT /v1/pools/{pool}` | Create or change a pool |
| `GET /v1/pools/{pool}` | Read a pool |
| `GET /v1/pools` | List the names of all pools |
| `POST /v1/pools/{pool}/stop` | Stop granting slots |
| `POST /v1/pools/{pool}/resume` | Grant slots again after a stop or an `operator` error |

```json
{
  "route": "render-workers",
  "capacity": 15,
  "max_attempt_ms": 600000,
  "reserved": [{ "class": 0, "slots": 3 }],
  "max_per_owner": 12,
  "rate": { "slots": 600, "per_ms": 60000 }
}
```

- `route` names the queue or claim channel that receives attempts. On Cloudflare, the route must be [configured](cloudflare.md#routes); otherwise the request fails with `unknown_route`.
- `capacity` is the maximum number of concurrent attempts.
- `max_attempt_ms` is the maximum duration an attempt may run. Above five minutes, the engine also needs three minutes instead of one to notice that an executor has disappeared, so do not choose a much higher value than the tasks need.
- `reserved` keeps slots free for a class. Less urgent classes cannot use them, while more urgent classes can. Reserved slots must add up to less than `capacity`, so that at least one slot is open to every class. While the pool uses fewer slots because of `throttled` errors, it reserves fewer in proportion. When capacity is 0, `reserved` must be empty.
- `max_per_owner` is the maximum number of slots that one owner may have at the same time, from 1 to 1,000, in all classes and graphs together. Slots stay free while only owners that have reached it are waiting. A value above `capacity` has no effect. Without this field, or with `null`, owners have no limit.
- `rate` limits how many slots the pool grants in any period of `per_ms`, for services that allow a number of requests per minute. Every attempt needs a slot, also when a task is tried again. A task that makes several requests needs a rate that is lower by this factor. The engine counts [in parts of the period](core.md#rate), so a busy pool grants about 95% of `slots`. It counts when a slot is granted, not when the attempt starts. Without enough executors, attempts that were granted over up to five minutes can start together, but never more than `capacity`. Without this field, or with `null`, only `capacity` limits the pool. Engines that know this field list `pool_rate` in their [features](#engine-information).

A `PUT` replaces all settings, so leaving out `reserved`, `max_per_owner`, or `rate` removes them. A lower limit does not stop attempts that are already running.

Every endpoint except the list returns the pool:

```json
{
  "pool": "render-api",
  "route": "render-workers",
  "capacity": 15,
  "working": 10,
  "max_attempt_ms": 600000,
  "reserved": [{ "class": 0, "slots": 3 }],
  "max_per_owner": 12,
  "rate": { "slots": 600, "per_ms": 60000, "used": 412 },
  "state": "open",
  "resumes_in_ms": null,
  "used": 10,
  "waiting": { "2": 140 },
  "graphs": 3,
  "owners": 2
}
```

`working` is the effective capacity limit; it drops below `capacity` while the pool recovers from throttling. `resumes_in_ms` is set while the state is `tripped`. `waiting` counts at most 1,000 tasks per graph and class. `rate` is missing if the pool has none, and its `used` is the number of slots that count toward the current period.

Pools cannot be deleted. A pool with capacity 0 grants no slots, and its tasks wait until capacity is raised or their graphs are amended.

## Engine information

`GET /v1/info` works with any scope:

```json
{ "engine": "0.1.0", "host": "server", "protocols": ["v1"], "features": ["pool_rate", "task_delay"] }
```

`features` lists protocol additions that are not present in every release that serves `/v1`:

| Feature | Addition |
|---|---|
| `pool_rate` | `rate` in the [settings of a pool](#pool-api) |
| `task_delay` | `delay_ms` of a [task](#delays) |

## Errors

```json
{ "error": { "code": "revision_conflict", "message": "current revision is 8", "retryable": false, "details": { "revision": 8 } } }
```

| Status | Code | Retry | Meaning |
|---|---|---|---|
| 400 | `invalid_request` | No | The request is malformed or a value is out of range |
| 400 | `unknown_field` | No | The body contains a field unrecognized by this release |
| 401 | `unauthenticated` | No | The API token or run token is missing or invalid |
| 403 | `forbidden` | No | The API token has the wrong scope |
| 404 | `not_found` | No | The graph, task, pool, or endpoint does not exist |
| 405 | `method_not_allowed` | No | The endpoint exists for another method |
| 408 | `request_timeout` | Yes | The body of the request did not arrive [in time](server.md#overload) |
| 409 | `graph_exists` | No | Another graph with this ID exists |
| 409 | `revision_conflict` | No | The graph is at a different revision |
| 409 | `incarnation_changed` | No | The graph has a new incarnation |
| 409 | `graph_active` | No | The graph must be canceled before it can be deleted |
| 409 | `graph_canceled` | No | A canceled graph cannot be amended |
| 409 | `graph_deleting` | Yes | The previous graph with this ID is being deleted |
| 409 | `already_started` | No | Another executor started the attempt |
| 409 | `not_started` | No | This executor did not start the attempt |
| 410 | `attempt_over` | No | The attempt has ended or been superseded |
| 413 | `too_large` | No | A body, payload, or result is too large |
| 422 | `invalid_graph` | No | A dependency is missing, there is a cycle, or a limit is exceeded. `details` lists up to 20 task keys |
| 422 | `unknown_pool`, `unknown_sink`, `unknown_route` | No | The name is not configured |
| 500 | `internal` | Yes | An internal engine error |
| 503 | `overloaded`, `shutting_down`, `engine_outdated` | Yes | This instance cannot serve the request now |

Callers branch on `code` and `retryable`, never on `message`. A response with `retryable: true` can include a `Retry-After` header; callers wait at least that long when present, and otherwise use a random delay that doubles from 0.5 to 30 seconds. The engine never asks for more than a few seconds, so callers may shorten a longer time, which comes from a proxy, to 30 seconds. Heartbeats do not use the growing delay, and neither does `complete` before the lease has ended. They are repeated every 1 to 2 seconds until then.

An answer without this body does not come from the engine. An executor repeats a request of a started attempt after such an answer, whatever the status is, except for 413.

## Compatibility

The engine, applications, and executors are deployed separately, so different versions must work together. The rules below apply from 1.0 on. [Until then](../ROADMAP.md#versions-before-10), a minor release can break them.

**Within `/v1`:**

1. New fields, event types, error codes, and endpoints may be added. Existing ones are never removed, renamed, or given a different meaning.
2. Applications and executors ignore unknown fields in responses, events, and attempt messages.
3. The engine rejects unknown fields in requests, so a caller using a newer feature receives an explicit error instead of having the field silently ignored.
4. Applications acknowledge and ignore unknown event types. Callers handle unknown error codes using the HTTP status and `retryable`.

**Order of upgrades:** upgrade the engine before applications or executors that use a new feature. They can check `features` in `GET /v1/info`.

**Queued messages:** an attempt message can stay in a queue for days. Executors accept every value of `v` released within the current major version.

**A new major version** is served at `/v2` alongside `/v1` for at least two minor releases.

### Tests that enforce this

`fixtures/protocol/v1/` contains one example of every message. Released examples are never changed. CI decodes all examples with the current types and decodes messages from the current engine with the types from the previous release.
