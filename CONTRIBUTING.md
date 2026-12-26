# Contributing

Bug reports and small fixes are welcome as they are. Please open an issue before you work on a larger change, because every feature also has to fit the core, all databases, and both hosts.

1. Read [docs/design.md](docs/design.md) and [AGENTS.md](AGENTS.md). The latter contains the rules for changes.
2. Change the specification in `docs/` together with the code.
3. Run the checks:

```sh
mise trust && mise install
mise run check       # formatting, lints, tests, and documentation
mise run simulate    # one minute of simulated runs with faults
mise run mutations   # checks that the tests find deliberate errors
```

The tests of PostgreSQL and MySQL are skipped unless the databases run:

```sh
docker compose -f scripts/databases.yaml up -d --wait
export STEPWELL_TEST_DATABASES="$(cat scripts/databases.txt)"
mise run check:databases
```

If the simulator finds a failure, it prints a seed. Mention the seed and the commit in the issue.

Contributions are published under the [MIT license](LICENSE).
