# Operations

This document is for operators running the engine. It covers credentials, monitoring, sizing, upgrades, and backups for both hosts. Settings are described in [cloudflare.md](cloudflare.md#configuration) and [server.md](server.md#configuration).

## API tokens

`stepwell-server token --namespace press --scope client` prints a new token and its configuration entry:

```toml
[[tokens]]
name = "press-client"
namespace = "press"
scope = "client"
sha256 = "5e88…"
```

The token consists of `swt_` followed by 32 random bytes in Base64url without padding. The engine stores only the SHA-256 hash of the full token. A fast hash is sufficient because the token is random and cannot be guessed.

On the standalone server, the entry belongs in the configuration file. On Cloudflare, the `STEPWELL_TOKENS` secret holds a JSON array of entries with the same fields, which the command prints as well. `--name` sets another name. The command works without a running server, so it can be used for both hosts.

To replace a token, add the new entry, switch the application, and remove the old entry. `name` appears in logs and has no other meaning.

A namespace needs no setup. It exists as soon as a token names it.

## Secrets

The engine needs at least one signing key for [run tokens](core.md#run-tokens). `stepwell-server key` prints 32 random bytes in Base64. Each key has a positive number, and `current` selects the key for new attempts. On Cloudflare, the `STEPWELL_KEYS` secret has the form:

```json
{ "current": 2, "keys": { "1": "q83v…", "2": "ASNF…" } }
```

To replace a key:

1. Add the new key, then deploy or reload every instance.
2. Set `current` to the new key, then deploy or reload again. Two steps are needed because instances update at different times. On Cloudflare, wait [five minutes](cloudflare.md#when-a-deployment-takes-effect) between them.
3. Remove the old key after the longest `max_attempt_ms` of all pools plus one hour. Attempts signed with it can no longer report afterwards, not even a late result.

If a key is exposed, remove it immediately. Running attempts then lose their lease and are retried. On Cloudflare, use the [`immediate`](cloudflare.md#when-a-deployment-takes-effect) mode for this deployment. Otherwise, active graphs still sign attempts with the old key for up to five minutes, and nobody can start those.

## Security

- API tokens and run tokens are credentials. They never appear in logs, and error messages do not echo them.
- An API token gives access to one namespace. Nothing in one namespace is visible from another, and requests for a name in another namespace return `not_found`.
- A run token allows its holder to read the payload and inputs of one attempt and report its outcome. The holder also needs an API token with the `executor` scope.
- Payloads and results are stored as received. Applications should store references instead of personal data or secrets, or encrypt sensitive data themselves.
- The engine sends requests only to configured sinks. Clients choose a sink by name and cannot supply an address.
- The standalone server's public address must sit behind TLS. The address for metrics and health checks must not be public.
- Namespaces separate applications belonging to one operator. They are not designed to isolate customers who do not trust each other, because all namespaces share the engine's capacity.

## Logs

Both hosts write one JSON object for each message about a graph or pool, with `level`, `message`, `namespace`, and whichever of these fields apply: `graph`, `pool`, `state`, `revision`, `tasks`, and `working`. The standalone server writes all messages this way and adds `timestamp`. Its messages about requests have the fields `request_id`, `method`, `path`, `status`, `code`, `token_name`, and `duration_ms`.

| Level | Contents |
|---|---|
| `error` | Conditions that need operator attention: an invalid configuration, or storage that fails |
| `warn` | A pool was tripped or stopped, a sink did not accept events, a slot was never returned, or a sweep found a lost timer |
| `info` | A graph was submitted, amended, settled, canceled, or deleted; a pool was configured; the server started or stopped |
| `debug` | Every request, and the kinds of events in every transaction |

Payloads, results, and tokens are not logged at any level. The engine reads `request_id` from the `X-Request-Id` header, or generates one, and returns it in the response.

## Metrics

The standalone server exposes these metrics in Prometheus format. On Cloudflare, if the `METRICS` binding exists, the host writes the metrics about graphs, tasks, attempts, pushes, and the sweep to a [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/) dataset. The name of the metric is the index, the values of the labels are the blobs in the order below, and the value is the first double. Counters with the same labels are added up before they are written, so queries take the sum of the first double and not the number of data points. If more than 150 attempts of a graph are lost at once, some of their durations are left out, because an invocation can write [250 data points](https://developers.cloudflare.com/analytics/analytics-engine/limits/). The state of a pool is available through the [pool API](protocol.md#pool-api).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `stepwell_requests_total` | Counter | `endpoint`, `status` | Requests to the public protocol |
| `stepwell_request_seconds` | Histogram | `endpoint` | Request duration, excluding long-poll wait time |
| `stepwell_transaction_seconds` | Histogram | `unit` | Duration of a transaction, including the commit |
| `stepwell_transaction_retries_total` | Counter | | Transactions on a shared database that were repeated after a deadlock |
| `stepwell_graphs_settled_total` | Counter | `namespace` | Settled graphs |
| `stepwell_tasks_finished_total` | Counter | `namespace`, `pool`, `state` | Finished tasks |
| `stepwell_attempts_total` | Counter | `namespace`, `pool`, `outcome` | Ended attempts, including `lost` and `unused` |
| `stepwell_task_wait_seconds` | Histogram | `namespace`, `pool`, `class` | Time from ready to started, for the first attempt of a task in each generation |
| `stepwell_attempt_seconds` | Histogram | `namespace`, `pool` | Time from started to reported |
| `stepwell_pool_capacity` | Gauge | `namespace`, `pool` | Configured capacity |
| `stepwell_pool_working` | Gauge | `namespace`, `pool` | Current limit |
| `stepwell_pool_used` | Gauge | `namespace`, `pool` | Slots in use |
| `stepwell_pool_waiting` | Gauge | `namespace`, `pool`, `class` | Waiting tasks, up to 1,000 per graph |
| `stepwell_pool_state` | Gauge | `namespace`, `pool` | 0 open, 1 tripped, 2 probing, 3 stopped |
| `stepwell_event_age_seconds` | Gauge | `namespace`, `sink` | Age of the oldest event that this instance delivers or could not deliver in the last six minutes |
| `stepwell_push_failures_total` | Counter | `namespace`, `sink` | Failed event deliveries |
| `stepwell_timer_delay_seconds` | Histogram | `unit` | Time between `wake_at` and when the timer runs |
| `stepwell_sweep_repairs_total` | Counter | `unit` | Units that were due but had not been woken |

Graph and task names are never used as labels. Gauges are read from storage at most every ten seconds, so every instance reports the same values about pools. Queries across instances take the maximum of a gauge and the sum of a counter.

### Alerts

| Condition | Likely cause | Action |
|---|---|---|
| `stepwell_pool_state` is 3 | An executor reported `operator`: expired credentials or an empty balance | Fix the account, then resume the pool |
| `stepwell_pool_state` is 1 or 2 for 15 minutes | The external service is down | Check the service; the pool recovers on its own |
| `stepwell_pool_waiting` is above 0 and `stepwell_pool_used` is 0 for 5 minutes while state is 0 | Pool capacity is 0, the pool has used up a [rate](core.md#rate) with a long period, or units cannot reach each other | Check the pool configuration and logs |
| Outcome `unused` grows faster than 1 per minute | No executor on the route, or too few | Start executors or lower the capacity |
| Outcome `lost` is above 1% of attempts | Executors crash or miss heartbeats. A lost attempt is counted when its lease ends, one or three minutes later | Check the executors |
| Outcome `timeout` grows | Attempts need more time than `max_attempt_ms` | Raise it, or split the work into smaller tasks |
| `stepwell_event_age_seconds` is above 600 | The application is not accepting events | Check the application and its signature verification |
| The 99th percentile of `stepwell_timer_delay_seconds` is above 10 s | Storage is too slow, or too few instances are running | See [Sizing](#sizing) |
| `stepwell_sweep_repairs_total` grows | Alarms are being lost | Report a bug |

## Troubleshooting

**A graph does not finish.** Read `GET /v1/graphs/{graph}` and check the number of tasks in each state:

| Tasks in | Look at |
|---|---|
| `ready` | The pool: its state, `working`, `used`, and whether more urgent classes are using all slots, the owner has reached `max_per_owner`, or the pool has used up its `rate` |
| `granted` | The executors on the route; they are not starting attempts. A task whose last attempts are `waited` waits for a job outside |
| `running` | The task's `history`. Long attempts are normal up to `max_attempt_ms` |
| `retry_wait` | The task's `history` for the error classes. A task without attempts waits for its `delay_ms` |
| `blocked` only | A bug. Report it with the output of `GET …/tasks` |

**A graph is not deleted.** Its last events have not been acknowledged. Compare `last_seq` and `acked_seq`.

**The external service still reports too many requests.** The pool capacity is higher than the account allows, or something outside stepwell is using the same account. The pool lowers its limit on its own, but it always recovers to `capacity`.

## Sizing

A finished task takes three transactions in its graph and one in its pool. The limits are:

| Part | Cloudflare | SQLite | PostgreSQL or MySQL |
|---|---|---|---|
| One graph | One object, handling about [1,000 requests per second](https://developers.cloudflare.com/durable-objects/platform/limits/) | One file, limited by commit time | One row lock |
| One pool | The same | The same | The same; all graphs using the pool wait on this lock |
| All together | None that matters | The disk | The database |

- If a single pool finishes more than 200 tasks per second, split it into several pools, each with part of the capacity.
- Every report loads the demand of all graphs waiting on the pool. Up to 1,000 waiting graphs per pool are expected to work without trouble; the [performance test](testing.md#performance) checks this.
- With a shared database, two instances are enough for availability. More instances help only when server CPU or connection count is the limit.
- A graph uses about 750 bytes per task, plus payloads and results beyond a few hundred bytes. It is deleted `retain_ms` after it has settled or was canceled, once all of its events are acknowledged. An application that amends graphs for months can [keep them until it deletes them](protocol.md#submit), at the price of their storage.

## Upgrades

1. Read the changelog to check whether the release includes a migration. [Before 1.0](../ROADMAP.md#versions-before-10), a minor release can also require new databases.
2. On a shared database, run `stepwell-server migrate`. Running instances keep working during the migration.
3. Deploy the engine. Old and new instances may run at the same time.
4. Upgrade applications and executors when convenient. Use new [features](protocol.md#engine-information) only when all instances have the new version, because an old one refuses such requests, and ignores what others have stored.

Releases must not be skipped when the old and new versions run at the same time. With downtime, the server can be stopped, migrated across several releases, and started again.

To roll back, deploy the previous release. On Cloudflare, use the [`immediate`](cloudflare.md#when-a-deployment-takes-effect) mode if the new release is broken. The migration stays in place. Rolling back by more than one release requires a backup.

## Backups

**Cloudflare** stores multiple copies of each object's data, and the engine has no backup feature of its own. Durable Objects provide [recovery to a point in time](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/#pitr-point-in-time-recovery-api) for a single object, which does not suit an engine whose objects depend on each other.

**PostgreSQL and MySQL:** use the database's own backups. A restored database must come from a single point in time, which standard backup methods guarantee.

**SQLite files:** take a snapshot of the volume holding the entire data directory at a single instant, or stop the server and copy the directory. Copying files while the server is running produces an unusable backup because different files come from different times.

### Restoring a backup

After a restore, the engine has no record of anything that happened after the backup. Some tasks run again, and some events arrive again with different sequence numbers.

1. Stop all instances and all executors.
2. Restore the data.
3. Run `stepwell-server recover`. This assigns every graph a new [incarnation](core.md#identity), rejecting messages and tokens from before the restore, and clears all pool slots.
4. Start the engine, then start the executors.
5. Submissions and amendments made after the backup are missing. The application compares its graphs with `GET /v1/graphs/{graph}` and sends the missing requests again.

Applications that follow the rule for [processing events](protocol.md#processing-events-exactly-once) recognize repeated events by graph, task, and generation.
