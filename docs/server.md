# Standalone server

This document specifies `stepwell-server`, the host for virtual machines and containers. [design.md](design.md#hosts) compares it with the Cloudflare host.

## Modes

| Storage | Instances | Suitable for |
|---|---|---|
| `sqlite:<directory>` | One, with a persistent local disk | Development and single machines |
| `postgres://…` | Several, without a disk | High availability |
| `mysql://…` | Several, without a disk | High availability |

All modes run the same core and offer the same protocol. Moving running graphs between storage backends is not supported. To switch backends, the operator starts a second engine for new graphs and stops the old one once its graphs have settled.

## Command line

| Command | Purpose |
|---|---|
| `stepwell-server init` | Write `stepwell.toml` for a first try, with SQLite and a signing key, and `stepwell.env` with one token for each scope. `--listen` and `--admin-listen` set the addresses |
| `stepwell-server serve` | Run the server |
| `stepwell-server migrate` | Create or upgrade the schema of a shared database |
| `stepwell-server check` | Check the configuration and the storage, then exit. While a server uses the SQLite directory, only the configuration is checked |
| `stepwell-server token --namespace <name> --scope <scope>` | Create an [API token](operations.md#api-tokens) and print its configuration entry |
| `stepwell-server key` | Create a [signing key](operations.md#secrets) for run tokens, or with `--sink` for the events of a sink |
| `stepwell-server recover` | Prepare data after [restoring a backup](operations.md#restoring-a-backup) |

Every command except `init`, `token`, and `key` reads the configuration file specified by `--config` (`stepwell.toml` in the current directory by default). The exit code is 0 for success, 1 for failure, and 2 for an invalid command line or configuration.

## Configuration

```toml
storage = "postgres://stepwell@db.internal/stepwell"
listen = "0.0.0.0:7400"
admin_listen = "127.0.0.1:7401"
log = "info"
log_format = "json"

[database]
connections = 16
tls = "verify"

[limits]
requests = 1024
waiting_requests = 10000
open_databases = 2048
shutdown_seconds = 30

[[tokens]]
name = "press-app"
namespace = "press"
scope = "client"
sha256 = "5e88…"

[sinks.press.app]
url = "https://app.internal/stepwell/events"
secrets = ["env:STEPWELL_SINK_APP"]

[keys]
current = 1
1 = "env:STEPWELL_KEY_1"
```

| Setting | Default | Meaning |
|---|---|---|
| `storage` | Required | See [Modes](#modes) |
| `listen` | `127.0.0.1:7400` | Address for the public protocol |
| `admin_listen` | `127.0.0.1:7401` | Address for health checks and metrics. It has no authentication and must not be public |
| `log` | `info` | `error`, `warn`, `info`, `debug`, or `trace` |
| `log_format` | `json` | `json` or `text` |
| `database.connections` | 16 | Connections from this instance to a shared database |
| `database.tls` | `verify` | `verify` or `off` |
| `database.ca_file` | None | Certificates in PEM format that are trusted in addition to those of the system |
| `limits.requests` | 1,024 | Requests processed at the same time |
| `limits.waiting_requests` | 10,000 | Requests waiting for attempts or events |
| `limits.open_databases` | 2,048 | SQLite databases that stay open at the same time, see [With SQLite](#with-sqlite) |
| `limits.shutdown_seconds` | 30 | Time for running requests to finish after a stop signal |
| `tokens` | Empty | API tokens, stored as hashes |
| `sinks.<namespace>.<name>` | Empty | Event destinations, each with one or two signing keys for key rotation |
| `keys` | Required | Signing keys for run tokens |

`storage`, the signing keys, and the `url` and `secrets` of a sink may be written as `env:NAME` or `file:/path` to read them from an environment variable or a file. Anything secret should be supplied this way. Unknown settings are an error.

On `SIGHUP`, the server reloads `tokens`, `sinks`, `keys`, and `log`. If the new configuration is invalid, the server logs the error and keeps the old configuration. Other settings require a restart.

The server does not terminate TLS. A reverse proxy or load balancer in front of it handles TLS.

Routes need no configuration. Any route named by a pool can be claimed using a token with the `executor` scope in the same namespace.

## Inside the server

The server uses [Tokio](https://tokio.rs) and [axum](https://github.com/tokio-rs/axum). Each graph or pool that has something to do gets a Tokio task. It handles all events that wait, up to 256, in one transaction and ends when none are left. While one transaction is on its way to the disk or the database, the next events collect, so a busy graph needs few commits.

Storage uses `rusqlite` (with bundled SQLite), `tokio-postgres` (which can send multiple statements without waiting for each response), and `mysql_async`.

If a transaction fails, for example because the connection to the database is lost, the callers get an error and send their requests again. Nobody waits for timers, for the messages between graphs and pools, and for the outcomes of pushes. The server handles these again itself, after 0.25, 1, 4, and 15 seconds, which is safe because the core expects [repeated messages](core.md#internal-messages). The core would repeat them as well, but only after 10 seconds to a minute.

If a bug interrupts a transaction, the callers that wait for it get the error `internal`, and the graph or pool is woken again one second later. With SQLite, the same happens after every failed transaction, and the time doubles up to a minute while a unit keeps failing, for example because its file is damaged.

### With SQLite

The data directory has this layout:

```
stepwell.lock
catalog.db
graphs/<first two digits>/<SHA-256 of "namespace|graph">.db
pools/<first two digits>/<SHA-256 of "namespace|pool">.db
```

- The server holds an exclusive lock on `stepwell.lock` while it runs. A second server on the same directory exits with an error.
- Transactions run on blocking threads, at most 64 at the same time. Requests for the same graph or pool wait for each other before they take one of these places, so many readers of a busy graph do not delay the others. A database is closed after 60 seconds without an event, or after about ten if its next timer comes more than a minute later, as in a graph that has settled. One that stays open frees its compiled statements and pages after the same ten seconds, which is about half of its memory. At most `limits.open_databases` are open at a time. If more are needed, the server closes the one that has been idle the longest, which costs about as much as a transaction. The limit should therefore be higher than the number of graphs and pools that are active at the same time. An open database uses about 0.4 MB of memory, and up to 1 MB more if the graph is large. A new one frees its compiled statements after its first transaction, because many of them create the tables and the tasks and are rarely needed again.
- Every open database needs two files. The server raises its own limit for open files as far as the system allows, up to 65,536, and uses at most a quarter of it for the number of databases. It logs a warning if that is less than the setting.
- Changes to the catalog are collected and written by one thread. A submission is confirmed only after the graph is in the catalog.
- Timers are kept in memory, ordered by time. The sweep is the same as on Cloudflare, except that it continues at once if more than 500 units are due. It starts when all units are [restored](#after-a-start).
- Time never goes backwards. If the system clock is set back, the time of the server continues at half the speed until the system clock has caught up. Leases and timers last up to twice as long during that time, which is safe.
- Attempts waiting for an executor are kept in memory for each route, ordered by class and age. They are lost when the server stops, and offered again [after the next start](#after-a-start).
- A request that waits for events reads the graph again only when the server announces a change. It announces every commit that appends an event or makes the graph disappear, right after the commit, and every transaction with an unknown outcome. The request starts to listen before it reads, so it cannot miss anything.

#### After a start

Timers, offers, and the knowledge of which pushes are on their way exist only in memory. The server reads the list of all units, accepts requests, and restores the units in the background, 16 at a time and in the order of their next check, so those with work come first. To restore a unit, it reads the next timer, offers all granted attempts again except those that [wait for a job outside](core.md#wait-and-wake), and treats a push that was interrupted as failed, so it is repeated soon.

Only the task that handles the events of a unit restores it, always before the first event. An early request to a graph therefore restores that graph at once. Since no transaction of the unit can run in between, an old timer never replaces a newer one, and an attempt that was started or withdrawn after the start is never offered again. Executors that ask before an attempt is offered wait for it as usual.

If a unit cannot be read, the server logs the error and tries again, first soon and then once a minute, or before the next event of that unit.

### With a shared database

Instances have no state that matters. [storage-shared.md](storage-shared.md) specifies locks, timers, and dispatch. Each instance runs:

- Request handlers, which give their events to the task of the graph or pool
- One loop that wakes units with a due timer, twice per second
- One loop that looks for attempts from other instances while executors wait

If the database does not answer when a server starts, the server tries again for 30 seconds and then exits with code 1.

When a graph sends a report, the same instance runs the transaction of the pool and then the transactions of the graphs that receive slots.

If an instance crashes while it sends events to a sink, the events are sent again after one minute, because the other instances cannot know whether it is still working.

### Pushing events

At most 256 pushes are on their way at the same time, and at most 64 to one sink. A sink that hangs keeps its places for up to 30 seconds, so three rules make sure that it does not delay the others, also in other namespaces:

1. A sink can start another push only if it has fewer than half as many on their way as there are free places. Some places therefore stay free for sinks that have none.
2. After three failures in a row, a sink has at most two pushes on their way until it accepts one, and all such sinks together have at most 64.
3. A free place goes to the sink with the fewest pushes on their way, and then to the one that has waited longest.

A push waits up to 20 seconds for its turn. If its sink is failing, it then counts as failed for the graph, which waits longer before the next one. Otherwise the sink is only slow or busy. With SQLite, the push then keeps its place for up to 15 minutes, and sends the newest events of its graph when its turn comes. On a shared database, another instance may repeat the push one minute after the last one, so this one gives up without telling the graph. Neither case counts in `stepwell_push_failures_total`, because nothing was sent.

### Overload

A client that is gone must not hold a place forever:

- The headers of a request have to arrive within 30 seconds after its first byte. Otherwise the server closes the connection. A connection without a request may stay open.
- A body can be slow, but it has to make progress: at most 30 seconds may pass without new data, and after the first 30 seconds, at least 1 KiB per second has to arrive on average. Otherwise the answer is 408 with code `request_timeout`.
- All large bodies together can use 256 MiB. The first 128 KiB of each body do not count, so heartbeats, results, and small graphs never wait for large submissions. A larger body takes all of its memory at once, or 8 MiB if it has no `Content-Length`. If it waits for that longer than 5 seconds, it is refused with 503.

A request that exceeds `limits.requests` or waits more than 5 seconds for a database connection receives 503 with code `overloaded` and `Retry-After: 1`. When `limits.waiting_requests` is reached, further `claim` and `events` requests return immediately, as if `wait_ms` were 0. The SDK then pauses for up to 5 seconds between its requests.

## Health and shutdown

These endpoints are served on `admin_listen`:

| Endpoint | 200 if |
|---|---|
| `GET /healthz` | The process is running. A failure means it should be restarted |
| `GET /readyz` | Storage responds, the schema is compatible, and the server is not shutting down |
| `GET /metrics` | Always. Returns [metrics](operations.md#metrics) in Prometheus text format |

On `SIGTERM` or `SIGINT`, the server:

1. Reports that it is not ready and, after `SIGTERM`, continues accepting requests for 5 seconds so load balancers notice.
2. Responds to new requests with 503 and code `shutting_down`, and ends waiting `claim` and `events` requests with an empty result.
3. Lets running requests and commands finish for up to `shutdown_seconds`. Pushes have only 2 seconds, because a sink may hang and unanswered events are sent again anyway, after the next start or by another instance.
4. Closes storage and exits with code 0.

On a second signal, the server exits immediately; as with a crash, this is safe.

## Packages

Each release includes:

- A container image for `linux/amd64` and `linux/arm64` that runs as an unprivileged user. The working directory is `/data`, where the server looks for `stepwell.toml`.
- Archives containing the executable for Linux with glibc 2.35 or newer, and for macOS on Apple silicon.
- `cargo install stepwell-server`. With the environment variable `LIBSQLITE3_FLAGS=SQLITE_DEFAULT_MEMSTATUS=0`, it builds SQLite like the other packages: without counting its memory, which makes threads wait for each other when many graphs are active.

### Containers

Both addresses are `127.0.0.1` by default, which cannot be reached from outside a container. Create the configuration with other addresses:

```sh
mkdir stepwell && cd stepwell
docker run --rm --user "$(id -u)" -v "$PWD:/data" ghcr.io/kjmin-dev/stepwell:v0.2.0 \
  init --listen 0.0.0.0:7400 --admin-listen 0.0.0.0:7401
docker run -d --name stepwell --user "$(id -u)" -v "$PWD:/data" \
  -p 7400:7400 --stop-timeout 45 ghcr.io/kjmin-dev/stepwell:v0.2.0
```

Do not publish port 7401 to the internet, because health checks and metrics have no authentication. The server does not terminate TLS, so put a proxy in front of port 7400 if requests come from another network.

### Kubernetes

With a shared database, run a `Deployment` with at least two replicas:

- Run `stepwell-server migrate` as a job before rolling out the new version.
- Set `admin_listen` to `0.0.0.0:7401`. Use `/healthz` as the liveness probe and `/readyz` as the readiness probe.
- Set `terminationGracePeriodSeconds` to at least 45, which covers the 5 seconds before and the 30 seconds after the server stops accepting requests.

With SQLite, run a `StatefulSet` with one replica, using a volume that supports file locks and is not a network file system.
