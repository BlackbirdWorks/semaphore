# Profile-guided optimisation (PGO)

For developers who build the relay: how the profile is produced, reviewed and used.

The relay proxy is built with a CPU profile of a realistic workload, `cmd/relayproxy/default.pgo`. The Go compiler uses it
to inline and devirtualise the hot calls. It is part of [issue #84](https://github.com/BlackbirdWorks/semaphore/issues/84);
the workload is the generator of the [fleet test](fleet-test.md).

## Produce the profile

```shell
task pgo-profile                                                            # writes cmd/relayproxy/default.pgo, about 3 minutes
task pgo-profile PGO_OUT=/path/new.pgo PGO_REQUESTS=500000 PGO_SIZE=small   # a smaller one, elsewhere
```

The task runs `TestFleet_Profile` (`internal/fleet`). It only exists with the `pgo` build tag, so no test shard runs it.

- The relay is the in-process one of `internal/loadtest/relay`, on the generated fleet (file store, full size: 300 flag
  sets, 30,000 flags). PGO matches on function names, so this profile applies to the `cmd/relayproxy` binary.
- The work is a fixed number of requests, not a duration: a warm-up of one fifth, then 2,000,000 profiled requests.
  The profile starts after the warm-up.
- The mix is fixed by request number: 9 of 20 OFREP single, 7 of 20 OFREP bulk, 4 of 20 `/v1` evaluation. One reload is
  published in the middle.
- The client shares the process. The script keeps only the samples whose stack goes through the relay's HTTP server
  (`-focus='net/http\.\(\*conn\)\.serve$'`), so client and test code is dropped.
- One frame is hidden, `Evaluator.RawVariation` (callers and callees stay). See [the hidden frame](#the-hidden-frame).

## Use it

The profile is `cmd/relayproxy/default.pgo`, in the directory of the `main` package. The Go toolchain applies it by itself
(`-pgo=auto` is the default): no build sets a path. Only the relay binary uses it.

- A plain `go build ./cmd/relayproxy` uses the profile. The first build after a dependency change is slower, about a
  minute, then it is cached. Measured on a warm cache: 3.4 s without the profile, 63 s (4m40 CPU) with it.
- To skip it, use `GOFLAGS=-pgo=off` (or `go build -pgo=off`).
  - CI sets it for the jobs that test, lint and vet, and the `task` tasks for tests and lint set it too.
  - Without it the docs test `TestGettingStartedFileStoreRunsAsWritten` (it runs `go build ./cmd/relayproxy`) recompiles every dependency with the profile and runs far beyond its 300 s bound.

The jobs and builds that must carry the profile do not set it: GoReleaser, the Docker build and `task pgo-check`.

- The build proves it: GoReleaser runs `pgo.sh check` after each relay build, and the `build` job of CI runs `task pgo-check`
  (a plain build, whatever `GOFLAGS` says). The check fails unless `go version -m` shows
  `build -pgo=.../cmd/relayproxy/default.pgo`. A build with `-pgo=off` fails it.
- The profile is part of the source, so the same commit gives the same binary. The setting records the profile path:
  without `-trimpath` it is the absolute path of the build directory, so two directories give two different binaries.
- `.gitattributes` marks `*.pgo` as binary.

## The hidden frame

With `Evaluator.RawVariation` in the profile, the compiler inlines it and its result escapes, which adds an allocation
per evaluation. `pgo.sh profile` hides that frame in every profile, so the weekly refresh keeps it. Remove the hide once
the result stays on the stack after inlining (`cmd/relayproxy/flagruntime/evaluator.go`).

## Measured gain

Measured on a quiet machine: the handler benchmarks of `corehttp` and `handler/ofrep`, built with `-pgo=off` and with the
committed profile, run interleaved on pinned CPUs, count 10, `benchstat`.

- Each row below is the time per operation without the profile and with it (10 runs each, `benchstat`). A row is
  significant when p is 0.05 or less (0.000 is printed for p below 0.0005); the others are marked "no change".

  | Benchmark | Change | p |
  |---|---|---|
  | OFREP single, static, 200 | 2.36% slower | 0.000 |
  | OFREP single, query, 200 | 2.21% slower | 0.000 |
  | OFREP bulk, 200 | 3.22% faster | 0.000 |
  | OFREP bulk, 304 | 3.13% faster | 0.000 |
  | version 1 single (`eval`) | no change | 0.128 |
  | version 1 all flags (`allflags`) | 1.56% faster | 0.001 |
  | flag change, 200 | 2.09% faster | 0.000 |
  | flag change, 304 | 4.50% slower | 0.000 |
  | `Evaluate` serial | 4.51% faster | 0.000 |
  | `Evaluate` parallel | 4.17% faster | 0.000 |
  | `BulkEvaluate` `query` serial | 3.27% faster | 0.000 |
  | `BulkEvaluate` `query` parallel | 3.12% faster | 0.000 |
  | `BulkEvaluate` `query?other=1` serial | 2.62% faster | 0.000 |
  | `BulkEvaluate` `query?other=1` parallel | 3.05% faster | 0.000 |

  The geometric mean is 1.56% faster. In plain words: the profile gives a small gain on the bulk paths and a small loss
  on single evaluation (and on the 304 of a flag change), so the result is mixed, and the profile does not change which
  path is the cost.
- Allocations change by one per request in `corehttp` (43 to 42 for a single evaluation, 29 to 28 for a 304), and the
  bytes by about 1%. The guard of the allocations is therefore measured without the profile (`-pgo=off`).
- The weekly refresh no longer checks this: it updates the profile without a benchmark.
- To repeat it, use `task pgo-bench`, see [Measure it yourself](#measure-it-yourself).

## The weekly workflow

`.github/workflows/pgo.yml` runs every Monday at 03:17 UTC, and on demand. The order is: the tests, then the profile, then
the pull request. There is no benchmark gate: the profile is refreshed every week, and the pull request merges by itself
when CI passes.

| Job | Needs | What it does | Token permissions | Duration |
|---|---|---|---|---|
| `fleet-full` | | the fleet test at the full size, `-race`, on the file store and on the S3 emulator | `contents: read` | about 50 minutes |
| `profile` | `fleet-full` | runs the fleet workload (full size), checks that the file is a real profile with samples, prints its overlap with the committed one | `contents: read` | about 10 minutes |
| `open-pr` | `profile` | checks the profile again, commits it, opens or updates the pull request, starts CI on its branch, enables auto-merge | `contents: write`, `pull-requests: write`, `actions: write` | a few minutes |

About 1 hour in all.

- A failure of `fleet-full` means no profile and no pull request.
- A profile that does not parse, or has no samples, fails the `profile` job: nothing is committed.
- `open-pr` runs only on `main`. If the new file is byte-identical to the committed one, there is nothing to commit: the
  run ends green with a notice, and no pull request is opened.
- The overlap with the committed profile (share of the top 30 functions by flat time, `pgo.sh overlap`) is printed in the
  pull request body as information. It decides nothing.

Run it by hand:

```shell
gh workflow run pgo.yml -R BlackbirdWorks/semaphore
```

### The pull request and its merge

- The workflow opens it with the `GITHUB_TOKEN` of the job: no third-party action. The setting "Allow GitHub Actions to
  create and approve pull requests" must be on for the repository and the organisation.
- The body has the date, the commit profiled, the workload, the top functions of the new profile and the overlap.
- The branch is `automation/pgo-refresh`, committed with the GraphQL `createCommitOnBranch` mutation, so GitHub signs it
  (the ruleset requires signed commits).
  - The branch is recreated from the current `main` commit when no pull request is open, so a new pull request is never
    behind `main`. A rerun with the pull request still open adds a commit on top and updates it.
- The ruleset requires no approving review, so the workflow approves nothing. It enables auto-merge
  (`gh pr merge --auto --squash`): the pull request merges when the required checks pass.
- A pull request opened with `GITHUB_TOKEN` starts no workflow, so the job dispatches `ci.yml` on the branch
  (`workflow_dispatch`). Its `ci-ok` job reports on the head commit of the branch, which is the head of the pull request.
- The ruleset is strict: the branch must be up to date with `main`. If `main` moves before CI ends, auto-merge waits; the
  pull request stays waiting. Close it: the next run (weekly, or by hand) then recreates the branch from `main`. A rerun while
  it is open only adds a commit on top and does not bring it up to date.
- A merge made with `GITHUB_TOKEN` does not start the `push` workflows on `main`. The change is one binary file, and the
  pull request's own CI tested it.
- Optional secret `PGO_PR_TOKEN`: a GitHub App token or a fine-grained token with contents, pull requests and actions
  write. When it is set, the workflow uses it instead of `GITHUB_TOKEN`; its pull request starts CI itself (the job then
  does not dispatch), and its merge starts the `push` workflows. Needed only if a required rule cannot be satisfied by a
  dispatched run, for example code scanning. Without the secret, nothing changes.
- `open-pr` never runs code from the artifact. It checks the profile first (4 KB to 2 MB, parses with `go tool pprof`,
  has samples) and then only commits that one file.

## Review checklist

- `go tool pprof -top cmd/relayproxy/default.pgo` shows relay and engine functions, not test or client code.
- The file stays small (the committed one is about 250 KB).
- Optional: `task pgo-bench` for numbers, see [Measure it yourself](#measure-it-yourself).
- `task pgo-check` passes.

## Measure it yourself

`task pgo-bench` is a manual tool, not a gate: use it when you want numbers for a profile. It follows the benchmark protocol of `AGENTS.md`:

- builds the test binaries once per variant (`-pgo=off`, the committed profile, and `PGO_NEW`);
- runs them interleaved, one round at a time, pinned to two CPUs (`PGO_BENCH_CPUS`, default `2,3`);
- prints the `benchstat` tables.

Check that `uptime` shows a load under 3 first. The packages: the root package (`-tags=bench`), `rules/parser`,
`modules/core/flagdef`, `internal/cache`, `cmd/relayproxy/corehttp` and `cmd/relayproxy/handler/ofrep`.

For a profile from the weekly pull request:

```shell
git fetch origin automation/pgo-refresh
git show origin/automation/pgo-refresh:cmd/relayproxy/default.pgo > /path/new.pgo
task pgo-bench PGO_NEW=/path/new.pgo      # no profile, committed profile, new profile
```
