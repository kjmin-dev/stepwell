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

The engine is a separate Worker. Deploying a Worker [resets its active Durable Objects](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/), so the application must not contain the engine.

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
    "STEPWELL_SINKS": { "press": { "app": { "service": "SINK_APP", "path": "/stepwell/events" } } },
    "STEPWELL_LOCATION": "apac"
  },
  "observability": { "enabled": true }
}
```

| Setting | Kind | Contents |
|---|---|---|
| `STEPWELL_TOKENS` | Secret | [API tokens](operations.md#api-tokens) |
| `STEPWELL_KEYS` | Secret | [Signing keys](operations.md#secrets) |
| `STEPWELL_ROUTES` | Variable | For each namespace, the queue binding of each route |
| `STEPWELL_SINKS` | Variable | For each namespace, the destination of each sink |
| `STEPWELL_LOCATION` | Variable, optional | A [location hint](https://developers.cloudflare.com/durable-objects/reference/data-location/) for new objects. Graphs and pools talk to each other often, so they should be close together |

A variable or secret can hold [5 KB](https://developers.cloudflare.com/workers/platform/limits/#environment-variables). If that is not enough, a setting may be continued in variables with the suffixes `_2` to `_9`, which the Worker merges. The Worker checks the complete configuration when it starts. If the configuration is invalid, it returns `internal` for every request and logs the reason.

### Routes

A route needs a queue, and a Worker can only send to queues that are bound in its configuration. To add a route:

1. Create the queue.
2. Add a producer binding and an entry in `STEPWELL_ROUTES`.
3. Deploy the engine, then the pool that uses the route.

### Sinks

| Fields | Delivery |
|---|---|
| `service`, `path` | A request to `path` through a service binding. It does not leave Cloudflare |
| `url` | An HTTPS request to this address |

Both accept `secret_name`, the name of a secret with one or two signing keys in the format `whsec_…`, separated by a space. `url` requires it. Queues are not supported as sinks because they do not preserve message order.

## Requests

The Worker handles a request in this order:

1. Look up the SHA-256 of the bearer token in `STEPWELL_TOKENS` and check the scope.
2. Check the path, the size of the body, and the names in the path.
3. For executor requests, verify the [run token](core.md#run-tokens). An invalid token never reaches a Durable Object.
4. Forward the request with the namespace to the object. Requests between objects use the same mechanism with paths under `/internal/`, which the Worker never accepts from outside.

Before a submission or amendment, the Worker asks the pools named in the request whether they exist. Pools cannot be deleted, so the answer stays valid. The isolate caches it in memory.

The Worker tries a call to an object up to three times with a new stub, because every request can be repeated. If the error is marked [`overloaded`](https://developers.cloudflare.com/durable-objects/best-practices/error-handling/), the Worker returns 503 with the code `overloaded` instead.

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

An object has one alarm. An alarm that is too early does no harm, and leaving it alone saves a write for every heartbeat. The handler runs the `Timer` event and sets the next alarm. It catches every error and, when one occurs, sets an alarm for one minute later because Cloudflare gives up after six failed retries.

### Catalog

A cron trigger runs once per minute and calls all 16 catalog objects. Each one wakes at most 500 units whose `check_at` has passed, 20 at a time, and stores the new times. If more are due, it continues in the next minute. [storage-sqlite.md](storage-sqlite.md#catalog-database) describes the entries.

The sweep is independent of alarms on purpose. It repairs a graph whose alarm was lost, whatever the reason.

## Executors

A Worker executor consumes the queue of its route:

```jsonc
"queues": {
  "consumers": [{ "queue": "render-workers", "max_batch_size": 1, "max_batch_timeout": 0, "max_retries": 3, "retry_delay": 10 }]
}
```

- The consumer acknowledges a message when `complete` receives a reply, or when `start` returns `already_started` or `attempt_over`. If it cannot reach the engine, it lets the queue retry.
- A dead letter queue is not needed. The engine notices an attempt that nobody starts and dispatches it again.
- A consumer invocation can run for [15 minutes](https://developers.cloudflare.com/queues/platform/limits/). For longer work, the consumer passes the message to another service, which calls `start` itself and takes over all obligations.
- The pool limits the number of concurrent attempts. The queue's `max_concurrency` should not be lower than the capacity of the pools that use the route.

An executor outside Cloudflare can use an [HTTP pull consumer](https://developers.cloudflare.com/queues/configuration/pull-consumers/) on the same queue. It acknowledges each message to the queue in the same cases as above.

Messages are sent with the content type `json`. An attempt message is far below the limit of 128 KB.

## Costs

A task without retries that runs for less than 20 seconds generates about this usage:

| Usage | Amount | Price for one million tasks |
|---|---|---|
| Durable Object requests | About 5: start, complete, report, and some for alarms | $0.75 |
| Rows written | About 35: [25 in the graph and 7 in the pool](storage-sqlite.md#measurements), and some for alarms | $35 |
| Queue operations | 3: write, read, delete | $1.20 |

The table uses the prices for [Durable Objects](https://developers.cloudflare.com/durable-objects/platform/pricing/) and [Queues](https://developers.cloudflare.com/queues/platform/pricing/) after the included amounts. Requests to the Worker, active object duration, and stored data are extra. Rows written dominate, which is why the schemas have few indexes.

## Local development and tests

`wrangler dev` runs the Worker with local Durable Objects and Queues. The end-to-end test uses it with a test executor and a test application, so contributors do not need a Cloudflare account. Before a release, the same test runs in a Cloudflare account that belongs to the project.

A Rust prototype was run in this local environment on 2026-12-26 with `worker` 0.10.0. It received an 8 MB request, stored a graph of 20,000 tasks with 15,000 dependencies in 0.4 seconds, and loaded all tasks and dependencies again in 0.1 seconds. The WebAssembly memory grew to 12.6 MB, and the Worker was 103 KB after compression. A failed transaction was rolled back, and an alarm sent a message through a queue. The prototype is not part of this repository and was not deployed to Cloudflare.

## Deployment and upgrades

```sh
wrangler secret put STEPWELL_TOKENS
wrangler secret put STEPWELL_KEYS
wrangler deploy
```

During a deployment, each object runs either the old or the new version, and both versions exist for a few minutes. The rules for [internal messages](core.md#internal-messages) and [migrations](storage.md#rules-for-migrations) make this safe. Running attempts continue because executors only see a failed request that they retry.

To roll back, deploy the previous release. This is possible for one release.
