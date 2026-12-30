# Semaphore

A self-hosted feature flag **relay proxy** and Go **engine**. Applications evaluate flags over HTTP
with the standard [OpenFeature](https://openfeature.dev) SDKs and the OFREP provider
(OpenFeature Remote Evaluation Protocol); Go programs can also embed the engine directly.

Semaphore is derived from GO Feature Flag by Thomas Poignant (MIT), `https://github.com/thomaspoignant/go-feature-flag`.
This is an independent project: it is not affiliated with, sponsored by or endorsed by the GO Feature Flag project or its
maintainers, and it is unrelated to other products or services that share the name Semaphore.

## Compatibility with GO Feature Flag

The wire protocol is unchanged: the relay proxy serves the same HTTP endpoints (`/ofrep/v1/...`, `/v1/...`), so the
standard OpenFeature SDKs work against it with OFREP. The GO Feature Flag OpenFeature providers use the `/v1` routes,
which need `server.inProcessEvaluation: true` in the bootstrap file. The compatibility
tests of `openfeature/provider_tests` run those upstream providers against this relay proxy. The names that GO Feature
Flag used (the `gofeatureflag` evaluation context key, the `gofeatureflag_cacheable` metadata, the
`X-GOFEATUREFLAG-VERSION` header, the `gofeatureflag_` metric prefix) are still accepted or emitted next to the Semaphore
ones. The relay proxy no longer looks for a configuration file by name: it reads the bootstrap file given with `--config` or `SEMAPHORE_CONFIG`. See the [migration table](docs/userguide/reference/rename-to-semaphore.md).

## How it differs from upstream

- The rules engine is vendored in-repo (`rules/`, a directory of the root Go module).
- No WASM / TinyGo build.
- No bundled provider SDKs: use the standard OpenFeature SDKs with OFREP, and read the docs at [semaphore.blackbirdworks.dev](https://semaphore.blackbirdworks.dev/) or in [`docs/`](docs/userguide/overview.md).

## Quick start

Build the relay proxy and run it on the example file store (requires Go, see `go.mod`, and [Task](https://taskfile.dev)):

```shell
task build-relayproxy        # binary: out/bin/semaphore
cd internal/relay/testdata/dockerhub-example   # a bootstrap file and a file store with flags
../../../../out/bin/semaphore --config bootstrap.yaml
```

Evaluate a flag through OFREP from another terminal (the example flag set has the API key `<your-api-key>`):

```shell
curl -s http://localhost:1031/ofrep/v1/evaluate/flags/flag-only-for-admin -X POST \
  -H 'Content-Type: application/json' -H 'X-API-Key: <your-api-key>' \
  --data-raw '{"context": {"targetingKey": "user-123", "admin": true}}'
```

Put your own flag files and flag set files in an S3 bucket, see [docs/userguide/relay-proxy/getting-started.md](docs/userguide/relay-proxy/getting-started.md). A complete example with a client is in [examples/full](examples/full/).

Then point an OpenFeature OFREP provider at `http://localhost:1031`, see [docs/userguide/openfeature/ofrep.md](docs/userguide/openfeature/ofrep.md).

## Development

```shell
export GOWORK=off
task build             # relay proxy, cli, jsonschema generator
task test-unit         # unit tests
task test-integration  # testcontainers tests (Docker)
task test-e2e          # end-to-end tests (Docker)
task lint
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and [AGENTS.md](AGENTS.md).

## Documentation

Read the hosted documentation at [semaphore.blackbirdworks.dev](https://semaphore.blackbirdworks.dev/). The site is built from [docs/userguide/](docs/userguide/); the other pages under `docs/` are developer material and are not published.

To preview or build the documentation site locally:

```shell
task docs-dev    # local dev server (hot reload)
task docs-build  # static build in docs/.vitepress/dist/
task docs-deploy # build locally and trigger GitHub Pages deployment
```

## License and attribution

Released under the MIT License, see [LICENSE](LICENSE). Semaphore is derived from GO Feature Flag,
Copyright (c) 2020 Thomas Poignant (MIT), `https://github.com/thomaspoignant/go-feature-flag`;
the `rules/` directory is derived from `https://github.com/nikunjy/rules`, Copyright (c) 2019 Nikunj Yadav
(MIT, see [rules/LICENSE](rules/LICENSE)). Modifications are Copyright (c) 2026 BlackbirdWorks under the
same license. See [NOTICE](NOTICE).
