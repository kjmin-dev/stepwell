# Cloudflare host

This document specifies `stepwell-cloudflare`, which runs the engine as a Worker with Durable Objects and Queues. [design.md](design.md#hosts) compares it with the standalone server. Cloudflare limits and prices were checked on 2026-12-26.

## Components

```
application ──▶ ┌──────────────────────── stepwell Worker ────────────────────────┐
                │  fetch: checks the token, forwards to one object                 │
                │                                                                  │
                │  GraphUnit (one per graph) ◀── reports, grants ──▶ PoolUnit      │
                │      │                                          (one per pool)   │
                │      │ entries                                                   │
                │  CatalogUnit (16) ◀── cron: sweep once per minute                │
                └──────┼───────────────────────────────────────────────────────────┘
                       ▼ attempts
                 one queue per route ──▶ executors (Worker or HTTP pull consumer)
```

The engine is a separate Worker. Every deployment of a Worker [resets its active Durable Objects](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/) within five minutes, so the application must not contain the engine.

| Class | Object name | Contents |
|---|---|---|
| `GraphUnit` | `<namespace>\|<graph>` | The [graph database](storage-sqlite.md#graph-database) |
| `PoolUnit` | `<namespace>\|<pool>` | The [pool database](storage-sqlite.md#pool-database) |
| `CatalogUnit` | `catalog\|<0 to 15>` | One part of the [catalog](storage-sqlite.md#catalog-database) |

The character `|` cannot occur in a name, so the parts are unambiguous. A graph or pool belongs to the catalog object whose number is the first byte of the SHA-256 of its object name, modulo 16.

## Configuration

The release archive contains the compiled Worker and this configuration, which the operator adapts:

```jsonc
{
  "name": "stepwell",
  "main": "build/index.js",
  "compatibility_date": "2026-12-01",
  "durable_objects": {
    "bindings": [
      { "name": "GRAPH", "class_name": "GraphUnit" },
      { "name": "POOL", "class_name": "PoolUnit" },
      { "name": "CATALOG", "class_name": "CatalogUnit" }
    ]
  },
  "exports": {
    "GraphUnit": { "type": "durable-object", "storage": "sqlite" },
    "PoolUnit": { "type": "durable-object", "storage": "sqlite" },
    "CatalogUnit": { "type": "durable-object", "storage": "sqlite" }
  },
  "queues": {
    "producers": [{ "binding": "ROUTE_RENDER", "queue": "render-workers" }]
  },
  "services": [{ "binding": "SINK_APP", "service": "press-app" }],
  "triggers": { "crons": ["* * * * *"] },
  "vars": {
    "STEPWELL_ROUTES": { "press": { "render-workers": "ROUTE_RENDER" } },
    "STEPWELL_SINKS": { "press": { "app": { "service": "SINK_APP", "path": "/stepwell/events", "secret_name": "SINK_APP_KEY" } } },
    "STEPWELL_LOCATION": "apac"
  },
  "observability": { "enabled": true }
}
```

| Setting | Kind | Contents |
|---|---|---|
| `STEPWELL_TOKENS` | Secret | [API tokens](operations.md#api-tokens) |
| `STEPWELL_KEYS` | Secret | [Signing keys](operations.md#secrets) |
| The `secret_name` of a sink | Secret | The signing key of its [events](#sinks) |
| `STEPWELL_ROUTES` | Variable | For each namespace, the queue binding of each route |
| `STEPWELL_SINKS` | Variable | For each namespace, the destination of each sink |
| `STEPWELL_LOCATION` | Variable, optional | A [location hint](https://developers.cloudflare.com/durable-objects/reference/data-location/) for new objects. Graphs and pools talk to each other often, so they should be close together |

A variable or secret can hold [5 KB](https://developers.cloudflare.com/workers/platform/limits/#environment-variables). If that is not enough, a setting may be continued in variables with the suffixes `_2` to `_9`, which the Worker merges. The Worker checks the complete configuration when it starts. If the configuration is invalid, it returns `internal` for every request and logs the reason.

### Routes

A route needs a queue, and a Worker can only send to queues that are bound in its configuration. To add a route:

1. Create the queue.
2. Add a producer binding and an entry in `STEPWELL_ROUTES`.
3. Deploy the engine.
4. Wait five minutes, or deploy with the [`immediate`](#when-a-deployment-takes-effect) mode. Graphs that are active at the moment do not know the new binding before that.
5. Create or change the pool that uses the route.

### Sinks

| Fields | Delivery |
|---|---|
| `service`, `path` | A request to `path` through a service binding. It does not leave Cloudflare |
| `url` | An HTTPS request to this address |

Both accept `secret_name`, the name of a secret with one or two signing keys in the format `whsec_…`, separated by a space. `stepwell-server key --sink` prints such a key. `url` requires it. With `service`, leave it out only if nobody else can reach the application. A Worker without routes has a public address by default, because [`workers_dev`](https://developers.cloudflare.com/workers/configuration/routing/workers-dev/) is on, and without a signature anyone could send it forged events. Queues are not supported as sinks because they do not preserve message order.

The binding of a sink is a [circular dependency](#first-deployment) if the application also has a binding to the engine, which matters only for the first deployment.

One request can cause [32 invocations](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/#limits) of Workers, and each push through a service binding is one. If the application calls the engine while it handles a push, for example to amend the graph, this is one more. If a graph has a long backlog of events, its object therefore makes 12 pushes in a row and continues in an alarm, which counts anew. An application that calls the engine more than once for each push does so after its answer, for example in a queue.

Cloudflare does not say whether pushes also count toward the request that caused them. If they do, a push that follows a report takes one of the 32 invocations of the [consumer](#calls-of-a-consumer) that has sent this report. The local runtime does not enforce the limit, so this is open until the [test in a Cloudflare account](../ROADMAP.md#before-10). A `max_batch_size` of 1 is safe in both cases for all but the longest attempts, because one attempt sends few requests. If calls of an executor fail with a larger batch, reduce it.

## Requests

The Worker handles a request in this order:

1. Look up the SHA-256 of the bearer token in `STEPWELL_TOKENS` and check the scope.
2. Check the path, the size of the body, and the names in the path.
3. For executor requests, verify the [run token](core.md#run-tokens). An invalid token never reaches a Durable Object.
4. Forward the request with the namespace to the object. Requests between objects use the same mechanism with paths under `/internal/`, which the Worker never accepts from outside.

Before a submission or amendment, the Worker asks the pools named in the request whether they exist. Pools cannot be deleted, so the answer stays valid. The isolate caches it in memory.

The Worker tries a call to an object up to three times with a new stub, because every request can be repeated. The runtime also [repeats calls itself](https://developers.cloudflare.com/durable-objects/best-practices/automatic-retries/) if they did not reach the object, up to five times within ten seconds, so one request can cause up to 15 tries. If the error is marked [`overloaded`](https://developers.cloudflare.com/durable-objects/best-practices/error-handling/), the Worker returns 503 with the code `overloaded` instead.

## Transactions

A transition is synchronous from the first read to the commit. It runs inside [`transactionSync`](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/#transactionsync), which `workers-rs` has provided as `Storage::transaction_sync` since version 0.10. No other event can run in between, and an error rolls everything back.

After the commit, the object sets its [alarm](https://developers.cloudflare.com/durable-objects/api/alarms/) if the earliest `wake_at` is before the current alarm, replies to the request, and then runs the commands with `wait_until`. The runtime holds back every outgoing message until the preceding writes are stored durably, so a message can never announce something that is lost afterwards.

An object replies before it calls another object. A graph and a pool can therefore call each other at the same time without waiting for each other.

SQLite in Durable Objects has [limits](https://developers.cloudflare.com/durable-objects/platform/limits/#sql-storage-limits) that differ from other SQLite databases:

- A query has at most 100 parameters. Each row is written with a separate statement, which is fast because no network is involved.
- `BEGIN`, `SAVEPOINT`, and `PRAGMA user_version` are not available. The schema version is stored in `meta`.
- A row is at most 8 MB, which the payload limit never reaches.

The object creates or migrates the schema before its first transaction. A graph or pool that does not exist gets no schema, and a graph that was deleted removes everything from its object, so neither costs storage.

## Timers

An object has one alarm. An alarm that is too early does no harm, and leaving it alone saves a write for every heartbeat. An object that was idle for some seconds has lost its memory, so it asks the storage for the time of the alarm before it sets another one. The handler runs the `Timer` event and sets the next alarm. It catches every error and, when one occurs, sets an alarm for one minute later because Cloudflare gives up after six failed retries.

### Catalog

A cron trigger runs once per minute and calls all 16 catalog objects. Each one wakes at most 500 units whose `check_at` has passed, 20 at a time, and stores the new times. If more are due, it continues in the next minute. If a graph is submitted or amended while a sweep waits for its answer, the answer can be outdated, so the graph is checked again after five minutes. [storage-sqlite.md](storage-sqlite.md#catalog-database) describes the entries.

The sweep is independent of alarms on purpose. It repairs a graph whose alarm was lost, whatever the reason, [within a day](design.md#recovery). An object that still has the time of an alarm in its storage does not rely on it if the alarm is more than two and a half minutes late, and sets a new one. The runtime can delay an alarm by a minute, and its [retries](https://developers.cloudflare.com/durable-objects/api/alarms/) end after about two minutes.

## Executors

A Worker executor consumes the queue of its route:

```jsonc
"queues": {
  "consumers": [{ "queue": "render-workers", "max_batch_size": 1, "max_batch_timeout": 0, "max_retries": 3, "retry_delay": 10 }]
}
```

- The consumer acknowledges a message when `complete` receives a reply, or when `start` returns `already_started` or `attempt_over`. If it cannot reach the engine, it lets the queue retry.
- A dead letter queue is not needed. The engine notices an attempt that nobody starts and dispatches it again.
- The pool limits the number of concurrent attempts. Do not set `max_concurrency`, because the queue then [cannot scale further](https://developers.cloudflare.com/queues/configuration/consumer-concurrency/). If it has to be set, it should not be lower than the capacity of all pools that use the route, divided by `max_batch_size`.
- A queue runs at most [250 consumer invocations](https://developers.cloudflare.com/queues/platform/limits/) at the same time. With a `max_batch_size` of 1, a capacity above 250 for all pools of a route is never used. Attempts that wait in the queue for more than five minutes are taken back and granted again, which shows as the outcome `unused`. Use several routes, or executors that pull.

### Calls of a consumer

One invocation of a consumer can make [32 calls](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/#limits) through service bindings, and every further one fails. An attempt needs one call to start, one for each page of inputs, one for each heartbeat, and one to report its outcome. The [interval of heartbeats](core.md#constants) is chosen so that a single attempt of 15 minutes needs at most 14 of them.

`handle_batch` uses at most 28 calls and leaves the rest to the handlers:

- Every attempt that has begun keeps three calls for its report, and nothing else can use them. A finished result is therefore never lost because heartbeats, checkpoints, or other attempts have used up the calls.
- An attempt begins only if enough calls are left for its report and all of its heartbeats. Before the first attempt of a kind has started, the SDK assumes that it runs for 15 minutes. Afterwards, it assumes the longest time seen for this kind in the batch.
- If a kind is used in pools with different `max_attempt_ms`, an attempt can turn out to be longer than expected, and the heartbeats of the batch can run out of calls. An attempt without a heartbeat stops when its lease ends, is reported as `interrupted`, and runs again without losing a try.
- A checkpoint is saved only if enough calls remain for the heartbeats and reports of the batch. Otherwise, `save_checkpoint` returns an `interrupted` failure and the attempt goes on. An attempt that is alone in its batch can save at least about one checkpoint in each [interval of heartbeats](core.md#constants), because the checkpoint replaces the heartbeat.
- The other messages return to the queue when the batch ends. This also happens to messages that could not begin within 30 seconds.
- If the engine cannot be reached, the pauses between the calls of an attempt grow up to 16 seconds, so an outage does not use up the calls. When a report has only its last three calls left, the pauses grow up to four minutes.

All messages of a batch are acknowledged when the last attempt has ended. Therefore, **set `max_batch_size` to 1 unless all tasks of the route finish within a few seconds.** About 12 attempts of a pool with a `max_attempt_ms` of one minute fit into a batch, but only two of a pool with ten minutes, unless they end early. If handlers call other Workers through service bindings, keep their number below four in each batch.

`Binding::address` sends requests to the public address of the engine. They count as [subrequests](https://developers.cloudflare.com/workers/platform/limits/#subrequests) and not as calls, but they need connections. At most [six connections](https://developers.cloudflare.com/workers/platform/limits/#simultaneous-open-connections) of an invocation can wait for the headers of an answer at the same time, and every further request waits until one of them is free. Connections of handlers count as well. If handlers wait for slow services on all six, no heartbeat gets through, and all attempts of the batch lose their leases. Service bindings do not count.

With `Binding::address`, `handle_batch` therefore runs at most four attempts at the same time, which leaves two connections to the SDK if each handler waits for one. The SDK cannot see how many connections a handler opens. If a handler sends several requests at once, choose a `max_batch_size` for which the handlers together wait for at most four. Use a service binding if the engine runs in the same account.

### Long tasks

A push consumer fits tasks of up to about a minute. For longer ones, two properties of Cloudflare Queues matter:

- A queue decides whether to start more consumers [only after a batch was processed](https://developers.cloudflare.com/queues/configuration/consumer-concurrency/). If each task takes ten minutes, it takes a multiple of that until many of them run at the same time, whatever the capacity of the pool is.
- An invocation ends after [15 minutes](https://developers.cloudflare.com/queues/platform/limits/). Set `max_attempt_ms` to less than that, or the attempt is lost and runs again.

| Tasks take | Executor |
|---|---|
| Up to about a minute | A Worker as a push consumer |
| Up to 15 minutes, only a few at the same time | The same, with a `max_batch_size` of 1 |
| Longer, or many at the same time | A service that uses an [HTTP pull consumer](https://developers.cloudflare.com/queues/configuration/pull-consumers/) on the queue, for example in a container. It decides itself how many attempts it runs |
| Longer, but done by a service that reports later | A Worker as a push consumer that [does not wait](protocol.md#jobs-outside) |
| Longer, but started by a Worker | The consumer passes the message to another service, which calls `start` itself and takes over all obligations |

A pull consumer acknowledges a message in the same cases as a push consumer. Its visibility timeout is 30 seconds by default and has to be longer than the longest attempt, up to 12 hours. It can also acknowledge the message as soon as `start` has answered, because the engine notices by itself if the executor disappears afterwards. A queue has either a push consumer or a pull consumer.

Messages are sent with the content type `json`. An attempt message is far below the limit of 128 KB.

## Costs

A task without retries that ends within 30 seconds after its grant generates about this usage:

| Usage | Amount | Price for one million tasks |
|---|---|---|
| Rows written | About 37: 27 in the graph, 6 in the pool, and 4 when the graph is erased | $37 |
| Queue operations | 3: write, read, delete | $1.20 |
| Durable Object requests | About 5: start, complete, the report to the pool, the grant from the pool, and some for alarms | $0.75 |
| Consumer invocations | 1 with a `max_batch_size` of 1 | $0.30 |
| Rows read | About 220 | $0.22 |

A long task adds heartbeats and alarms. This is the usage of an attempt of ten minutes in a pool with a `max_attempt_ms` of eleven minutes:

| Usage | Amount | Price for one million tasks |
|---|---|---|
| Rows written | About 61: the 37 above, 9 for heartbeats, and 15 for about five alarms that find a valid lease | $61 |
| Durable Object requests | About 19: the 5 above, 9 heartbeats, and 5 alarms | $2.85 |
| Queue operations, consumer invocations, rows read | As above | $1.70 |

If the pool allowed only five minutes, an attempt of almost five minutes would need 14 heartbeats, because the [interval](core.md#constants) is shorter.

- The tables use the prices for [Durable Objects](https://developers.cloudflare.com/durable-objects/platform/pricing/), [Queues](https://developers.cloudflare.com/queues/platform/pricing/), and [Workers](https://developers.cloudflare.com/workers/platform/pricing/) after the included amounts, checked on 2026-12-26. CPU time, the duration of active objects, and stored data are extra. The pricing page does not say whether an invocation of a queue consumer is billed as a request, so the table assumes that it is.
- Rows written dominate, which is why the schemas have few indexes. Each index entry that a statement writes counts as a row, a deleted row counts as a written one, and so does each new alarm.
- Requests through a service binding are not billed. An executor that uses the public address of the engine adds one request to the Worker for each start, heartbeat, page of inputs, and report.
- Each graph adds about five requests and eleven rows for its entry in the catalog. The sweep alone makes about 700,000 requests to the catalog objects in a month, whether there are graphs or not.
- The logs are extra as well. The [configuration](#configuration) turns on Workers Logs, which store one log for each invocation, including each request to an object, each alarm, and each sweep. They are [billed by size](https://developers.cloudflare.com/observability/pricing/): $0.25 for each GB after the first 50 GB in a month, and $0.10 for each GB-month of storage after the first 10. A short task causes about eight invocations of the engine. If each log had 1 KB, which was not measured, one million tasks would write 8 GB. To write less, set `invocation_logs` to `false` in `observability.logs`, which keeps the [messages of the engine](operations.md#logs). `head_sampling_rate` also drops a part of these messages.
- An application that waits for events with `GET …/events` keeps the object of its graph active, because the object looks for new events four times per second. One request after the other for a whole month uses about 332,000 GB-s of duration, which is most of the 400,000 GB-s that are included. Every further graph that is read like this costs about $4 a month. Use a [sink](#sinks) on Cloudflare. Its object sleeps while nothing happens.
- A pool with a [rate](core.md#rate) writes one more row for each transaction that grants slots, and deletes these rows later, at most 21 for each period.
- Events cost one written row each when they are deleted, and about two for each push. A sink that is a Worker adds nothing for requests.

The rows were counted on the local Workers runtime, which reports `rowsRead` and `rowsWritten` like the real one, with a graph of 101 tasks and a sink. The number of requests follows from the code.

## Local development and tests

`wrangler dev` runs the Worker with local Durable Objects and Queues. The end-to-end test uses it with a test executor and a test application, so contributors do not need a Cloudflare account. Before a release, the same test runs in a Cloudflare account that belongs to the project.

A Rust prototype was run in this local environment on 2026-12-26 with `worker` 0.10.0. It received an 8 MB request, stored a graph of 20,000 tasks with 15,000 dependencies in 0.4 seconds, and loaded all tasks and dependencies again in 0.1 seconds. The WebAssembly memory grew to 12.6 MB, and the Worker was 103 KB after compression. A failed transaction was rolled back, and an alarm sent a message through a queue. The prototype is not part of this repository and was not deployed to Cloudflare.

## Deployment and upgrades

### First deployment

An application that uses service bindings for its requests and for its events needs the engine, and the engine needs the application. Wrangler refuses to deploy a Worker with a binding to a Worker that does not exist, so the engine is deployed twice:

1. Create the queues, for example with `wrangler queues create book-workers`.
2. Deploy the engine without its sinks. In the [configuration](../crates/stepwell-cloudflare/wrangler.jsonc) of the release, all lines about sinks contain `SINK`:

   ```sh
   grep -v SINK wrangler.jsonc > first.jsonc
   wrangler secret put STEPWELL_TOKENS
   wrangler secret put STEPWELL_KEYS
   wrangler deploy -c first.jsonc
   ```

3. Deploy the application with its binding to the engine, and give it the signing key of its sink as a secret.
4. Give the engine the same key with `wrangler secret put` and the `secret_name` of the sink. Then deploy it again with its complete configuration: `wrangler deploy`.
5. Create the pools.

Until step 4, the engine refuses graphs that name a sink with `unknown_sink`. A sink with a `url` needs none of this. The end-to-end test follows the same order.

Later deployments need only `wrangler deploy`, in any order.

### When a deployment takes effect

The Worker that checks requests is replaced within seconds. An active object, however, [keeps its code](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/), its variables, its secrets, and its bindings until it is idle, or for up to five minutes. This is the default mode, `deferred`. Both versions work together during this time, because the rules for [internal messages](core.md#internal-messages) and [migrations](storage.md#rules-for-migrations) require it. Running attempts continue, and executors only see failed requests that they repeat.

| Change | In the first five minutes |
|---|---|
| New route | Active graphs cannot send attempts to it. They try again 30, 90, and 210 seconds after the grant |
| New sink | Graphs that were submitted before the deployment do not use it anyway |
| Changed or removed sink | Active graphs still send events to the old destination |
| New signing key | Active graphs sign with the old key. Do not remove a key before the time in [operations.md](operations.md#secrets) has passed |
| Removed signing key | The Worker refuses its tokens at once, but active graphs still sign new attempts with it. Nobody can start these, and they are granted again after five minutes |
| New [features](protocol.md#engine-information) of a release, such as rates and delays | `/v1/info` lists them at once, but active graphs and pools refuse their fields with `unknown_field`. Use them after this time, or deploy with `immediate` |
| Rollback | Active objects still run the release that is being rolled back |

If this is too late, for example after a key was exposed or when a release is broken, reset all objects at once:

```sh
wrangler deploy --durable-objects-code-update-mode immediate
wrangler rollback --durable-objects-code-update-mode immediate
```

This is safe, because everything that matters is stored. Requests that are running at that moment fail and are repeated, and events that were on their way are sent again after a minute. `code_update_strategy` in the configuration changes the mode for all deployments, which is not recommended, because every deployment would then interrupt all active graphs at the same moment.

A rollback is possible for one release.
