# Standalone server

This document specifies `stepwell-server`, the host for virtual machines and containers. [design.md](design.md#hosts) compares it with the Cloudflare host. Nothing here is implemented yet.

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
| `stepwell-server serve` | Run the server |
| `stepwell-server migrate` | Create or upgrade the schema of a shared database |
| `stepwell-server check` | Check the configuration and storage connection, then exit |
| `stepwell-server token --namespace <name> --scope <scope>` | Create an [API token](operations.md#api-tokens) and print its configuration entry |
| `stepwell-server key` | Create a [signing key](operations.md#secrets) |
| `stepwell-server recover` | Prepare data after [restoring a backup](operations.md#restoring-a-backup) |

Every command except `token` and `key` reads the configuration file specified by `--config` (`stepwell.toml` in the current directory by default). The exit code is 0 for success, 1 for failure, and 2 for an invalid command line or configuration.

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
| `limits.requests` | 1,024 | Requests processed at the same time |
| `limits.waiting_requests` | 10,000 | Requests waiting for attempts or events |
| `limits.shutdown_seconds` | 30 | Time for running requests to finish after a stop signal |
| `tokens` | Empty | API tokens, stored as hashes |
| `sinks.<namespace>.<name>` | Empty | Event destinations, each with one or two signing keys for key rotation |
| `keys` | Required | Signing keys for run tokens |

Every string value may be written as `env:NAME` or `file:/path` to read it from an environment variable or a file. Keys, sink secrets, and database passwords should be supplied this way. Unknown settings are an error.

On `SIGHUP`, the server reloads `tokens`, `sinks`, `keys`, and `log`. If the new configuration is invalid, the server logs the error and keeps the old configuration. Other settings require a restart.

The server does not terminate TLS. A reverse proxy or load balancer in front of it handles TLS.

Routes need no configuration. Any route named by a pool can be claimed using a token with the `executor` scope in the same namespace.

## Inside the server

The server uses [Tokio](https://tokio.rs) and [axum](https://github.com/tokio-rs/axum). Storage uses `rusqlite` (with bundled SQLite), `tokio-postgres` (which can send multiple statements without waiting for each response), and `mysql_async`.

### With SQLite

The data directory has this layout:

```
stepwell.lock
catalog.db
graphs/<first two digits>/<SHA-256 of "namespace|graph">.db
pools/<first two digits>/<SHA-256 of "namespace|pool">.db
```

- The server holds an exclusive lock on `stepwell.lock` while it runs. A second server on the same directory exits with an error.
- Each graph or pool in use has a Tokio task that processes its events one at a time. Transactions run on a blocking thread pool. After 60 seconds without an event, the Tokio task closes the file and exits.
- At most 512 databases are open at a time. If more are needed, the server closes the ones idle the longest.
- Timers are kept in memory, ordered by time. At startup, the server wakes every unit in the catalog, 50 at a time. The sweep is the same as on Cloudflare.
- Attempts waiting for an executor are kept in memory for each route, ordered by class and age. They are lost when the server stops. At startup, the server therefore offers all granted attempts again, before it accepts requests.

### With a shared database

Instances have no state that matters. [storage-shared.md](storage-shared.md) specifies locks, timers, and dispatch. Each instance runs:

- Request handlers, which execute one transaction per event
- One timer loop, twice per second
- One claim loop per route with waiting executors
- A command queue with 8 workers. When a graph sends a report, the same instance runs the pool transaction and then the transactions for the graphs that receive slots

The command queue holds 10,000 entries. If it is full, new commands are dropped, and the timers repeat them.

### Overload

A request that exceeds `limits.requests` or waits more than 5 seconds for a database connection receives 503 with code `overloaded` and `Retry-After: 1`. When `limits.waiting_requests` is reached, further `claim` and `events` requests return immediately, as if `wait_ms` were 0.

## Health and shutdown

These endpoints are served on `admin_listen`:

| Endpoint | 200 if |
|---|---|
| `GET /healthz` | The process is running. A failure means it should be restarted |
| `GET /readyz` | Storage responds, the schema is compatible, and the server is not shutting down |
| `GET /metrics` | Always. Returns [metrics](operations.md#metrics) in Prometheus text format |

On `SIGTERM` or `SIGINT`, the server:

1. Reports that it is not ready and continues accepting requests for 5 seconds so load balancers notice.
2. Responds to new requests with 503 and code `shutting_down`, and ends waiting `claim` and `events` requests with an empty result.
3. Lets running requests and commands finish for up to `shutdown_seconds`.
4. Closes storage and exits with code 0.

On a second signal, the server exits immediately; as with a crash, this is safe.

## Packages

Each release includes:

- A minimal container image for `linux/amd64` and `linux/arm64` that runs as an unprivileged user. The data directory is `/data`.
- Archives containing the executable for Linux and macOS.
- `cargo install stepwell-server`.

### Kubernetes

With a shared database, run a `Deployment` with at least two replicas:

- Run `stepwell-server migrate` as a job before rolling out the new version.
- Use `/healthz` as the liveness probe and `/readyz` as the readiness probe.
- Set `terminationGracePeriodSeconds` to at least 45, which covers the 5 seconds before and the 30 seconds after the server stops accepting requests.

With SQLite, run a `StatefulSet` with one replica, using a volume that supports file locks and is not a network file system.
