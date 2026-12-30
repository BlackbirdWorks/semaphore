# AGENTS.md - the rules of the Semaphore repository

The single place to read before changing this repository (contributors and coding agents alike). Prefer the
`Taskfile.yml` (`task --list`). [CONTRIBUTING.md](CONTRIBUTING.md) covers issues and the pull request flow and points here.

## What this is

A self-hosted feature flag **relay proxy** plus the Go **engine** it is built on. Applications use the standard
OpenFeature SDKs over HTTP (OFREP / the relay proxy API). It is an independent derivative of GO Feature Flag by Thomas
Poignant (MIT); see `NOTICE` for attribution.

## Where things are

- Root `.go` files: the engine, `package semaphore` (`client.go`, `variation*.go`, `config*.go`, `tracking.go`).
- `cmd/relayproxy/`: `main.go` and `relayapp` (the wiring of the relay proxy); the relay itself is in `internal/relay/` (`net/http` ServeMux, huma operations, `log/slog`, Prometheus, OpenTelemetry); the OpenAPI document is generated from the registered operations at runtime (`api.OpenAPI`), `internal/relay/api/testdata/fixtures/openapi.json` pins it.
- `cmd/cli/`, `cmd/jsonschema-generator/`: command line (`evaluate`, `lint`, `generate`) and the schema generator.
- `modules/core/`: flag definitions, evaluation context, evaluation, segments, `clock` (directories of the root module, not separate modules).
- `flagspec/`: the document model of flag set files, flag files and segments files, and `flagspec/flagcheck`.
- `rules/`: the rules engine (query parser and evaluator, own `LICENSE`); `rules/parser` holds antlr generated files.
- `internal/cache/`: flag cache.
- `pkgs/`: shared helpers that know nothing of the application (one small package for each concern); look there and in the standard library before writing a helper. A scheduled loop (interval, jitter, backoff, stop) is `pkgs/poller`; no `time.NewTicker` or `time.Tick` outside it, and no `time.After`, `time.NewTimer`, `Timer.Reset` or `time.Sleep` wait inside a `for` loop outside it and `pkgs/ctxwait`.
- `retriever/`, `exporter/`, `notifier/`: integrations (flag sources, evaluation-data sinks, change notifications).
- `testhelpers/` (fakes of external services, `mock`, `fixture`, `gopherstack` emulator helpers), `testdata/`: test helpers and fixtures.
- `openfeature/provider_tests/`: compatibility tests of the relay proxy against real OpenFeature providers. The provider clients run in the driver images of [BlackbirdWorks/ofrep-providers](https://github.com/BlackbirdWorks/ofrep-providers) (SDK and provider behind HTTP, no tests), pinned in `compose.yaml`; all flag data, changes and expectations are the client x feature table of `ofrep-conformance/drivers_docker_test.go` (`task provider-images`). A few older suites in code are still to be ported.
- `.github/ci-scripts/`: repository-specific CI helpers and config (`test-groups.yml`, `coverage-exclude.txt`, PGO, Maven check, gitleaks self-test); shared CI tooling lives in `BlackbirdWorks/toolkit`; `docs/`: the user guide (`docs/userguide/`, with its overview `docs/userguide/overview.md`), developer notes (`docs/dev/`) and the VitePress site config (`docs/.vitepress/`).
- `.schema/flag-schema.json`: JSON schema of the flag file.
- Entry points: `semaphore.New()`, `cmd/relayproxy/main.go`, `cmd/cli/main.go`; interfaces `Retriever`, `Exporter`, `Notifier`.

## Tests

- Table-driven and parallel: `t.Parallel()` at the top of the test and in every `t.Run`.
- testify only: `require` stops the test, `assert` continues; `t.Fatal*`/`t.Error*` are forbidden (lint).
- Every test and every table case asserts the outcome against an expected value in a `want...` field; "no error" alone is
  not enough when a concrete result exists.
- Black-box tests only: `package x_test`, through the exported API. No `*_internal_test.go`, no `export_test.go`, no
  exported hook that only a test calls (`testpackage` enforces the package name).
  - Unexported logic is tested through the exported API that uses it, or moved to a small package with its own API, or
    its dependency (clock, ticker, filesystem, transport) is injected through a real option with a production default.
  - Behaviour a test cannot see (a counter, a queue depth) gets real, documented observability (for example
    `Service.Stats()`); each new exported symbol has a production use.
  - One table test per exported symbol, named after it (`TestExporter_Export`); rows carry explicit `want...` fields.
    Rows that need `t.Setenv` cannot be parallel: they get one table of their own (`TestExporter_Export_Environment`).
- Expected outputs and sample documents are fixtures: files under `testdata/fixtures`, embedded with
  `//go:embed testdata/fixtures` and read through `testhelpers/fixture` (`fixture.Read`, `fixture.Assert`), never by path.
  `UPDATE_FIXTURES=1 go test ./pkg` rewrites them from the output (review the diff); the tests of `testhelpers/fixture`
  fail for a fixture no test names or a test that reads the directory by path.
- No wall clock: read time through `clock.Now` (`modules/core/clock`), set it once per test package in `TestMain` with
  `clocktest` (fixed or stepping clock), and never reassign it in a test.
- Never call `require` off the test goroutine (goroutines, handlers): use `assert`.
- No `time.Sleep` as synchronisation: wait on a channel, `Eventually` or a signal.
- A test server keeps its listener open from the start (no pick-a-port-then-rebind).
- Fix a flaky test at its cause: no retries, skips or loosened thresholds.

## Design

- No mutable package-level state and no singletons (`gochecknoglobals`, `gochecknoinits`, `reassign` enforce it): state is
  owned by an object created at startup and passed in (`flag.Service`, the client, the registries).
- The only global is `clock.Now`; loggers and clients are injected. Everything logs through `log/slog`: the engine and the relay proxy through
  a `*slog.Logger` (the relay proxy builds its own with `pkgs/slogkit`, `json` or `logfmt` handler). Zap is
  forbidden (`depguard`). Log with `logger.LogAttrs(ctx, level, msg, slog.String(...), ...)` and typed attributes on hot
  paths (the `any` variadic form allocates even when the level is disabled), guard expensive values with `logger.Enabled`,
  and wrap secrets in `log.Secret`.
- The exporter and retriever ports take no logger parameter: the logger is in the context (`pkgs/logctx`: `logctx.With`, `logctx.From`), put in once at the edge (the request middleware, then `requestlog.From` in the relay; the component that runs a background process, which derives its own child with `component=<type>`). Never put a logger into the context of work that outlives its process.
- Spans start from the injected `tracing.Providers`, never from `otel.GetTracerProvider` or `otel.Tracer`, see [docs/dev/telemetry.md](docs/dev/telemetry.md).
- Background passes (a poll, a flush, a refresh) start a root span through `tracing.Background` (`pkgs/tracing`), never a child of a request; see [docs/dev/telemetry.md](docs/dev/telemetry.md).
- A function that takes a context does not take a logger: it pulls it with `logctx.From(ctx)`, or with `requestlog.From(ctx)` in the code of `internal/relay` that serves a request (the request logger is built when first asked for) (not both parameters); a component that runs its own background work puts its `component=<type>` child into the context of that work, see [docs/dev/logging.md](docs/dev/logging.md). Request data (bytes, evaluation contexts, member ids) is plain memory for the garbage collector: non-test code uses `sync.Pool` only in `pkgs/slogkit`.
- Use concrete types on the evaluation path.
- Constructor options: a functional option (`WithX`) for each optional seam (a clock, a limiter, a hook, a transport) with a production default, so that the call site names what it changes. A config struct, passed by value or pointer, when a constructor needs three or more required values (not three positional parameters of one type). Never both for the same value. A new constructor follows this; do not convert an old one in an unrelated change.
- An optional behaviour of a port (a store, a retriever, an exporter) is a method of the port, never found by a type assertion. See [docs/dev/architecture.md](docs/dev/architecture.md). A wrapper forwards every method of the port; review checks that, also for a wrapper that embeds the no-op default.
- Capabilities are stated by the port or by the constructor (a typed value such as `segment.StoreCapabilities`), never discovered by an assertion on `any`: a function that must know what a store can do takes that typed value, not `any`.
- Packages import in one direction (`pkgs`, `domain`, `ports`, `core`, `adapters`, `app`), and adapters never import each other (`depguard` holds both, with closed rules for exporters, retrievers, notifiers and object stores: a new adapter there needs no edit, except one allow line for the private code of an adapter, which lives under `<adapter>/internal/...`; the checklist for other new packages is in [docs/dev/architecture.md](docs/dev/architecture.md)). Fix the import.
- Read an untrusted stream with `pkgs/boundedio`, never `io.ReadAll` (`forbidigo` checks non-test code); a start of a span is never `otel.GetTracerProvider` or `otel.Tracer`; a nil logger becomes `nilguard.LoggerOrDiscard`, never a hand-built discard logger.
- `domain`, `ports` and `core` never import a cloud, database or queue client library (go-redis, valkey-go, the AWS, Google and Azure SDKs, Kafka, pgx, MongoDB): only an adapter package does, one package per adapter. The same layers may not import `pkgs/awsnotmodified`, `pkgs/googlecreds` or `pkgs/mongoclient` (the `pkgs` helpers that carry an SDK type), and `internal/eventaccel` imports no AWS SDK (only `internal/eventaccel/sqsqueue` does). `depguard` also holds the import direction: domain and ports list what they may import, the core and the adapters name no adapter and no app, the support packages import `pkgs`, domain and ports only, and non-test code imports no test support. `exporter/**` names no flag source package, `modules/core/**` (non-test files) names no `sdk/**` package, and `dynamosegment` names no `redisproto`.
- JSON: `encoding/json/v2` through the option sets of `pkgs/jsonkit` (`Wire` for output, `Lenient` for input, `Strict` for configuration input), never with the defaults of v2, which differ from what clients and GO Feature Flag expect; `encoding/json` (v1) is forbidden in code and tests, and a writer always passes an option set. A number that must keep its spelling is a `jsonkit.Number`.
- Panics: HTTP has the library recovery innermost (a handler panic is a 500, a log record, `semaphore_http_panics_recovered_total`) (no outer guard: it would add an allocation to every request, see Performance; a panic of a middleware is recovered per connection by `net/http` and logged through the server error log); background work goes through `pkgs/poller` (a panicking pass is logged and counts as failed) or `pkgs/panicguard` and catches, logs and continues; a goroutine that someone waits for turns a panic into its error result (the waiter is always released); there is no recover in `main`, start-up or shutdown.
- Return errors, do not panic. Sentinel or typed errors, never ad-hoc `errors.New` at the call site (`err113`).
- An error from another package is wrapped with words that say what the function was doing (`%w`), or returned as the package's own typed error where a client-visible text is fixed (`wrapcheck` enforces it, with no exclusions). Wrap only where the error is known to be non-nil. Code that inspects an error unwraps it (`errors.Is`, `errors.As`), never `==` or a text comparison.
- Ask before adding dependencies. Never commit secrets. Do not edit `vendor/` or `go.work` by hand.
- No secret-looking literal anywhere in the tree, fake ones included: passwords, API keys, tokens, `scheme://user:<password>@host` URLs, `Authorization` values, AWS key ids, private key blocks. Tests keep such a value base64-encoded and decode it with `internal/testsecret` (`testsecret.Decode("...")`); docs and examples use placeholders such as `<your-api-key>` and `user:<password>@host`. The `gitleaks` job in CI scans the whole tree with `.gitleaks.toml`; run it locally with `task secrets-check`. An allowlist entry needs a comment that proves the value is not a secret.

## Performance

- The evaluation hot path must not regress: `rules/`, `modules/core/flagdef`, `modules/core/ffcontext`, `internal/cache`, the
  root `variation*.go`, and the relay evaluation handlers (OFREP and eval). Allocations per operation must not increase.
- Some code there keeps a faster hand-written form under a `//nolint` with a measured reason (for example loops instead of
  `slices.Contains`, exact error type checks instead of `errors.As`). Do not modernise it.
- Never run lint autofix or `golangci-lint fmt` across the tree blindly: apply it per linter and per directory and review
  the hot path diffs by hand.
- Benchmark before and after with test binaries built once and run interleaved on pinned CPUs:

```shell
go test -c -o base/parser.test ./rules/parser        # same for ./modules/core/flagdef, ./internal/cache
go test -c -tags=bench -o base/root.test .           # scenario benchmarks of the root package
taskset -c 2,3 ./base/parser.test -test.run '^$' -test.bench . -test.benchmem -test.count 10 -test.cpu 1 > base.txt
taskset -c 2,3 ./new/parser.test  -test.run '^$' -test.bench . -test.benchmem -test.count 10 -test.cpu 1 > new.txt
benchstat base.txt new.txt                           # alternate base and new runs, and check `uptime` (load < 3) first
```

## Compatibility

- Clients are OpenFeature/OFREP providers over HTTP: responses, headers, config keys, CLI output and the legacy aliases
  below stay stable unless a change is decided explicitly. `openfeature/provider_tests` is the guard (`task provider-tests`).
- Struct field order is output order for JSON, CSV and Parquet exports and the CLI: the exporter events, the manifest and the
  evaluation results keep their order under a reasoned `//nolint:govet` (fieldalignment).
- The Go API is internal (nothing imports this module): it may change.

### Names: Semaphore first, GO Feature Flag still accepted on the wire

The names below are client contracts. The Semaphore name is canonical, the legacy GO Feature Flag name is an alias
that keeps working (one warning per owner (client, CLI command) and kind when it is used, `modules/core/legacy`). Do not remove an alias
without a coordinated migration, see `docs/userguide/reference/rename-to-semaphore.md` for the full table. The relay reads one
bootstrap file: its configuration file, folder and environment aliases are gone.

- Evaluation-context key `semaphore` (and its sub-keys), legacy `gofeatureflag`; OFREP metadata `semaphore_cacheable` and `gofeatureflag_cacheable`; headers `X-SEMAPHORE-VERSION` and `X-GOFEATUREFLAG-VERSION`.
- Prometheus prefix `semaphore_`, legacy `gofeatureflag_` behind `observability.metrics.legacyNames`. OpenTelemetry service name and scope default to `semaphore`.
- Wire paths, JSON field names and the flag file format are not renamed; the provider tests in `openfeature/provider_tests` run the upstream providers and must keep passing.
- Go module path `github.com/blackbirdworks/semaphore` (the root module; `openfeature/provider_tests/go-integration-tests` and `examples/full/client` are the only other modules of Go code, the second one a user-style program that imports nothing of this repository; `tools/lint` is a `go.mod` with no code of its own, it only pins golangci-lint).

## Lint

- `task lint` must be clean (golangci-lint plus `mulint` and `lint-idioms` through `go vet -vettool`, built from `tools/lint/go.mod`, the one place that pins their versions, and run on every module; see `.golangci.yml`, every linter is enabled
  or listed there with a reason). Run `task tidy-check` (tree stays clean) too.
- No blanket or path-wide exclusions, with one exception decided by the owner: test files (`_test\.go` in `.golangci.yml`) are not checked by `funlen` and `gosec` (findings there have no honest fix, table tests are long by nature). `gocognit`, `dupl` and every other linter run on tests. A suppression is one line, `//nolint:<linter> // <specific reason>`, and unused ones
  are removed (`nolintlint`). Generated files are excluded by their `Code generated` header only.

## Commits and pull requests

- Commits are signed; pull request titles and commit subjects follow Conventional Commits.
- `main` is squash-merged. Never force-push or rebase a shared branch.
- Verify every review finding, then fix it or answer it before merging.
- Keep pushes few: batch a round of changes and verify locally first:

```shell
export GOWORK=off
go build ./... && go vet -tags=docker,bench ./...
task lint && task tidy-check && task test-shards-check && task test-ci-scripts
go test -race -shuffle=on -count=1 ./...
task test-unit && task test-integration && task test-e2e   # integration and e2e need Docker
task coverage COVERAGE_MIN=92                              # coverage floor
task provider-tests                                             # needs Docker
```

## Upstream

- The project is an independent derivative: never push, open issues or pull requests, or comment on the upstream projects,
  and never publish to their registries. Write upstream names in backticks, without links or mentions.
- Provenance lives in `NOTICE`; keep `NOTICE`, `LICENSE` and `rules/LICENSE` intact and do not alter licence headers.
- Bugs found in this project are filed in this repository.

## Releases

Tags, releases and images are created only by the release workflow, run by hand with a bump type (minor or major); never tag or publish by hand, except that an owner may push a pre-release tag (`-alpha.N`, `-beta.N`, `-rc.N`) which the same workflow publishes. See [docs/dev/releasing.md](docs/dev/releasing.md).

## Documentation

- The VitePress site at `https://semaphore.blackbirdworks.dev/` is built from `docs/userguide/` (auto-deployed on stable releases; run `task docs-dev` to preview, `task docs-deploy` to publish). The other pages under `docs/` are developer material and are not published.
- **Style**: be concise and direct. Use simple, plain language, prefer bullet lists over long prose, and show quick code snippets for examples.
- Keep `docs/**/*.md` valid plain Markdown (no VitePress frontmatter outside `docs/userguide/index.md`, relative `.md` links, no blank lines inside HTML `<table>` blocks).
- When adding, removing, or renaming a page, update `docs/userguide/overview.md` and the sidebar in `docs/.vitepress/config.mts`, then check with `task docs-build`.
- **No machine specs**: keep benchmark/perf hardware vague (e.g. "commodity 4-core / 8-thread Linux machine"). Never include CPU models, exact RAM, hostnames, local paths, or kernel patch versions.
- **Two audiences, two places.**
  - User docs (everything under `docs/` except `docs/dev/`) are for people who run the relay or embed the Go module. They are the site navigation.
  - Developer docs live in `docs/dev/` (index: `docs/dev/README.md`). They are for people who work on Semaphore itself: releasing, PGO, the test fleet, performance and scale methods, and the internals of a feature. They are not in the site sidebar and no user page links to them, except the one "Contributing / internals" link of `docs/userguide/overview.md` and the site menu.
  - A new feature gets a user page. It gets a developer page only when a future developer needs something the code does not say (a method, a design reason, how to run a test). Keep the two apart: no internals in a user page, no usage guide in a developer page.
  - In user pages call the configuration "the configuration" or "the bootstrap file", never "config v2" or "version 2 configuration" (the file field `version: 2` and the error `version 2 required` are real identifiers and stay).
- **Audience of user docs**: user pages are for users of the product (people who run or integrate it), not for its maintainers. Maintainer material lives in `docs/dev/`.
  - A page says what the feature is and when you need it, in one or two sentences.
  - It shows a working example first: a configuration snippet, a command, or a request and its answer.
  - It lists the settings a user changes, with their defaults, and the few limits and warnings a user must know (an outage, data loss, a security mistake). The schema reference holds every key: link to it instead of repeating it.
  - Implementation mechanics, measurements, edge-case catalogues and design reasoning stay out of the user pages. They may go to a page in `docs/dev/`; otherwise git history keeps them.
  - Every example is validated against the code or loaded by a test (`internal/docstest` loads bootstrap files and flagspec documents that pages show).
- **Readable blocks**: break dense text up. A reviewer can check each rule below by looking at the page.
  - No paragraph or bullet runs longer than about four lines at normal width (about 340 characters). A block that is longer gets a short lead sentence and sub-bullets.
  - One rule per bullet. A bullet that holds a rule and its exception, or two conditions, becomes a lead bullet with one sub-bullet for each.
  - Lead sentence first, then the sub-bullets. The lead says what the block is about; the sub-bullets hold the details, one each.
  - A matrix of cases (for example redirect target against followed or refused) is a small table, not a long sentence.
  - The reason ("why") is a separate short bullet or note that starts with `Why:`, apart from the rule it explains.
  - One short example for a rule where it helps, as a code span or a small block, next to the rule.
  - A table that is wider than the content column scrolls inside it (`docs/.vitepress/theme/custom.css`). Check a new wide table in the built site at 1280 px and 1920 px: nothing may cover it, including the "On this page" outline.
  - A generated page (for example `docs/userguide/reference/schema.md`) is changed through its generator, then regenerated with its task (`task docs-schema`). Never edit it by hand.
  - Rewriting a page for readability changes form only: every fact, number, default, limit, condition, key name, command and code block stays.
