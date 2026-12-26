# stepwell-server

The standalone engine of [stepwell](https://github.com/kjmin-dev/stepwell), a small, durable task-graph engine. It stores graphs in SQLite files, PostgreSQL, or MySQL.

To build it, you need a C and C++ compiler and CMake:

```sh
LIBSQLITE3_FLAGS=SQLITE_DEFAULT_MEMSTATUS=0 cargo install --locked stepwell-server
stepwell-server init    # writes stepwell.toml with the settings and stepwell.env with tokens
stepwell-server serve
```

The variable makes SQLite faster when many graphs are active. The [releases](https://github.com/kjmin-dev/stepwell/releases) contain executables that are built this way, and there is a [container image](https://github.com/kjmin-dev/stepwell/blob/main/docs/server.md#containers).

Applications and executors use the crate [`stepwell`](https://crates.io/crates/stepwell). The [documentation of the server](https://github.com/kjmin-dev/stepwell/blob/main/docs/server.md) describes its settings and commands.
