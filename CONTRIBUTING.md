# Contributing to Semaphore

Thank you for considering a contribution. Please read the [Code of Conduct](CODE_OF_CONDUCT.md) first.

## Issues

Use the issue templates in this repository for bugs and feature requests. Include steps to
reproduce, expected and actual behaviour, the version or commit, and relevant logs. Report
security problems privately, see [SECURITY.md](SECURITY.md).

## Pull requests

1. Fork the repository (or create a branch if you have write access) from `main`.
2. Make your change, with tests and, for user-facing changes, an update of [`docs/`](docs/userguide/overview.md).
3. Make sure `task lint` and the tests below pass.
4. Open a pull request against `main` of this repository and fill in the pull request template.

Rules enforced by CI and review:

- The pull request **title** must follow [Conventional Commits](https://www.conventionalcommits.org/)
  (for example `fix: handle empty targeting key`); no workflow checks it, so reviewers do.
- Commits must be **signed**; see [AGENTS.md](AGENTS.md#commits-and-pull-requests) for the rest of the rules.
- Do not remove the GO Feature Flag names that are still accepted, they are listed in [AGENTS.md](AGENTS.md#names-semaphore-first-go-feature-flag-still-accepted).

## Development setup

Everything is driven by the [`Taskfile.yml`](Taskfile.yml) (`task --list` lists the targets). The repository is a
single-module Go repository (`modules/core` and `rules` are directories of the root module) that CI builds with the Go workspace
disabled, so export `GOWORK=off` when you do not use a `go.work` file:

```shell
export GOWORK=off
task build            # builds the relay proxy, cli and jsonschema generator into out/bin/
task test-unit        # unit tests of all modules, no Docker
task test-all         # the tests without Docker of the root and of `examples/full/client` through gotestsum (the provider tests need relays and Docker: `task provider-tests`; extra go test flags: `task test-all -- -race`)
task test-integration # docker-only tests without E2E in the name (testcontainers), needs Docker
task test-e2e         # docker-only tests with E2E in the name (gopherstack and others), needs Docker
# "docker-only" is what Go says: a test file that `go list` compiles with -tags=docker and not without it, whatever its build line
# says. The packages of both jobs come from those files and test function names, not from file names; `task test-shards-check` fails when a test would run in no job
task lint             # golangci-lint (pinned in tools/lint/go.mod, built into ./bin) on all modules
task tidy-check       # go.mod / go.sum must be tidy
task apidiff          # exported API of ./flagspec/... against the last release tag (BASE=<ref> for another); local only, not in CI
UPDATE_FIXTURES=1 go test ./internal/relay/api   # refresh the fixtures (OpenAPI document, HTTP behaviour) after a deliberate change
```

If you still have a `go.work` from before `modules/core` and `rules` were folded into the root module, delete it or run
`go work edit -dropuse=./modules/core -dropuse=./rules` once from the repository root; otherwise Go fails reading the
removed go.mod files.

Optional: `pre-commit install` runs `gofumpt` and the import-order linter before each commit.

### Tests and project rules

Every change needs tests. The test style, the design, performance, compatibility and lint rules are in
[AGENTS.md](AGENTS.md), the single place for them.

## Fuzzing

Pull requests run every fuzz target for 10 seconds (job `fuzz` of `ci.yml`). The workflow `fuzz-weekly.yml` runs them for
5 minutes each, every Sunday at 04:23 UTC. Start it by hand with another time, from `10s` to `30m` for each target: `gh workflow run fuzz-weekly.yml -f fuzztime=15m`.
Locally: `task fuzz-dir MODULE=./ DIR=./internal/cache FUZZTIME=5m`. When a target fails, the run uploads the new files under
`testdata/fuzz/` as the artifact `fuzz-crashers-<n>` (kept 30 days). Commit that input as a seed in the same place in the
repository, so that every normal `go test` replays it, and fix the code until it passes.

## No secret-looking literals

The tree holds no secret-looking literal, fake ones included: no password, API key, token, `scheme://user:<password>@host` URL, `Authorization` value, AWS key id or private key block. Tests keep such a value base64-encoded and decode it with `internal/testsecret` (`testsecret.Decode("...")`), so the same value still reaches the container or the config. Docs and examples use placeholders such as `<your-api-key>` and `user:<password>@host`. The `gitleaks` job in CI scans the whole tree with the rules of `.gitleaks.toml`; run `task secrets-check` before you push.

## License

By contributing, you agree that your contributions are licensed under the [LICENSE](LICENSE) of the project.
See [NOTICE](NOTICE) for the attribution of the upstream work.
