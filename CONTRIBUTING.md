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

## Releases

1. Set the version in `Cargo.toml`, in the example of `GET /v1/info`, and in the image names of [docs/server.md](docs/server.md#containers), and describe the changes in the [changelog](CHANGELOG.md).
2. After the merge, push the tag `v<version>`. [release.yml](.github/workflows/release.yml) builds the executables, the container image, and the Cloudflare archive, and creates a draft of the release. Then it publishes the crates.
3. Publish the draft.

The crates need the secret `CARGO_REGISTRY_TOKEN` in the environment `crates-io` of the repository, a token of crates.io with the scopes `publish-new` and `publish-update`. If only this step fails, run the workflow [Publish crates](.github/workflows/crates.yml) again with the tag. It uploads only what is missing.

Contributions are published under the [MIT license](LICENSE).
