# Profile-guided optimisation (PGO)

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

The jobs and builds that must carry the profile do not set it: GoReleaser, the Docker build, `task pgo-check`, and the
build and benchmark steps of the weekly workflow.

- The build proves it: GoReleaser runs `pgo.sh check` after each relay build, and the `build` job of CI runs `task pgo-check`
  (a plain build, whatever `GOFLAGS` says). The check fails unless `go version -m` shows
  `build -pgo=.../cmd/relayproxy/default.pgo`. A build with `-pgo=off` fails it.
- The profile is part of the source, so the same commit gives the same binary. The setting records the profile path:
  without `-trimpath` it is the absolute path of the build directory, so two directories give two different binaries.
- `.gitattributes` marks `*.pgo` as binary.

## The hidden frame

With `Evaluator.RawVariation` in the profile, the compiler inlines it and its result escapes. The single evaluation of
`corehttp` goes from 2 to 3 allocs/op (72 to 216 B/op), `EvaluationTracking` by one. AGENTS.md forbids that.

- `pgo.sh profile` applies the hide to every profile, so the weekly refresh keeps it.
- Remove the hide once the result stays on the stack after inlining (`cmd/relayproxy/flagruntime/evaluator.go`).
- Check: build `corehttp` with a profile made with and without `-hide`, run `-test.benchmem`, compare with `benchstat`.

## Measured gain

The time gain is not measured. No result of this page shows one.

- Bytes and allocations per operation do not change (relay handlers, `-benchmem`, 10 runs: every row equal or within
  0.2%, geomean 0.00%). That is the only measured effect.
- Time: the machine was shared (load average 3 to 5, the protocol asks for under 3) and the spread of the runs is 20% to
  70%. Every row of `corehttp` and `handler/ofrep` is `~` (no significant change). The time geomeans (-2%, +8%) are noise.
- No row shows a significant slowdown of 3% or more. A gain of a few percent is what PGO usually gives; it cannot be seen
  under this noise.

To measure it, use a quiet machine (see [Measure it yourself](#measure-it-yourself)):

```shell
uptime                        # load average under 3
task pgo-bench                # no profile against the committed profile, 10 runs, pinned CPUs
```

## The weekly workflow

`.github/workflows/pgo.yml` runs every Monday at 03:17 UTC, and on demand (`workflow_dispatch`).

| Job | What it does | Token permissions |
|---|---|---|
| `fleet-full` | the fleet test at the full size, `-race`, on the file store and on the S3 emulator | `contents: read` |
| `profile` | new profile from the full fleet, comparison, benchmarks of no profile, committed and new profile | `contents: read` |
| `open-pr` | checks the profile, commits it, opens or updates the pull request | `contents: write`, `pull-requests: write` |

A failure of `fleet-full` fails the run. `open-pr` runs only on `main`, and only when both conditions hold:

- The profile differs: less than 80% of the top 30 functions by flat time of the committed profile are in the new one
  (`pgo.sh overlap`). Two runs of the same code share 28 of 30 (93%).
- Nothing regresses: no significant slowdown, and no increase of bytes or allocations, of 3% or more in the hot-path
  benchmarks (`pgo.sh regressions`). It compares the new profile with the committed one, and with no profile.

If a benchmark table is missing, empty or unparsable, or the overlap cannot be computed, there is no pull request.

### The pull request

- The workflow opens it with the `GITHUB_TOKEN` of the job: no personal access token, no third-party action. The setting
  "Allow GitHub Actions to create and approve pull requests" must be on for the repository and the organisation.
- The workflow never merges, approves, or enables auto-merge. A maintainer approves and merges it by hand.
- A pull request opened with `GITHUB_TOKEN` does not start CI. Close and reopen it to start the required `ci-ok` check.
- The branch is `automation/pgo-refresh`, committed with the GraphQL `createCommitOnBranch` mutation, so GitHub signs it.
  - A rerun with the pull request still open adds a commit on top and updates it: edits on the branch stay.
  - A branch without an open pull request (a merged or closed one) is deleted and recreated from `main`.
- `open-pr` never runs code from the artifact. It checks the profile first (4 KB to 2 MB, parses with `go tool pprof`,
  has samples) and then only commits that one file.

Numbers from a shared runner are indicative. Before merging, run the local protocol:

```shell
git fetch origin automation/pgo-refresh
git show origin/automation/pgo-refresh:cmd/relayproxy/default.pgo > /path/new.pgo
task pgo-bench PGO_NEW=/path/new.pgo      # no profile, committed profile, new profile
```

## Review checklist

- `go tool pprof -top cmd/relayproxy/default.pgo` shows relay and engine functions, not test or client code.
- The file stays small (the committed one is about 250 KB).
- `task pgo-bench` shows no regression against the committed profile and against no profile.
- `task pgo-check` passes.

## Measure it yourself

`task pgo-bench` follows the benchmark protocol of `AGENTS.md`:

- builds the test binaries once per variant (`-pgo=off`, the committed profile, and `PGO_NEW`);
- runs them interleaved, one round at a time, pinned to two CPUs (`PGO_BENCH_CPUS`, default `2,3`);
- prints the `benchstat` tables.

Check that `uptime` shows a load under 3 first. The packages: the root package (`-tags=bench`), `rules/parser`,
`modules/core/flagdef`, `internal/cache`, `cmd/relayproxy/corehttp` and `cmd/relayproxy/handler/ofrep`.
