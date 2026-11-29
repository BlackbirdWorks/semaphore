# Profile-guided optimisation (PGO)

The relay proxy is built with a CPU profile of a realistic workload, `cmd/relayproxy/default.pgo`. The Go compiler uses it to
inline and devirtualise the hot calls. It is the second part of [issue #84](https://github.com/BlackbirdWorks/semaphore/issues/84);
the first part is the [fleet test](fleet-test.md), whose generator is the workload.

## How the profile is produced

`task pgo-profile` (script `.github/ci-scripts/pgo.sh profile`) runs the test `TestFleet_Profile` of `internal/fleet`,
which only exists with the `pgo` build tag, so no test shard runs it.

- The relay is the in-process one of `internal/loadtest/relay`, started on the generated fleet (file store, full size:
  300 flag sets, 30,000 flags). It is the code of the relay, the same functions as the `cmd/relayproxy` binary: PGO
  matches on function names, so a profile of the in-process relay applies to the binary.
- The workload is a fixed amount of work, not a duration: a warm-up of one fifth of the requests, then the profiled
  requests (default 2,000,000). The profile starts after the warm-up and covers the steady state only.
- The request mix is weighted like production: 9 of 20 requests are OFREP single evaluations, 7 of 20 are OFREP bulk
  evaluations, 4 of 20 are `/v1` evaluations. The request is chosen by its number, so the mix is the same every run.
- One reload is published and refreshed in the middle of the profiled part, while the requests go on.
- The client side is cheap (keep-alive connections, prebuilt bodies, the answer is drained and not decoded). The test and
  the client still share the process with the relay, so the script keeps only the samples whose stack goes through the
  HTTP server of the relay (`go tool pprof -proto -focus='net/http\.\(\*conn\)\.serve$'`). Client and harness code is
  dropped.

The committed profile is about 260 KB. By flat time the top is the socket write system call, JSON encoding of the answers,
map access and hashing, the SHA-1 of the percentage bucketing, and the evaluation of the flags (`flagdef`,
`flagstate`). By cumulative time the relay dominates: the middleware chain, `ofrep.(*EvaluateCtrl).BulkEvaluate` (62%)
with `bulkFlags` and the JSON writer. These are relay and engine functions, as intended.

Regenerate it locally (about 3 minutes):

```shell
task pgo-profile                       # writes cmd/relayproxy/default.pgo
task pgo-profile PGO_OUT=/path/new.pgo PGO_REQUESTS=500000 PGO_SIZE=small   # a smaller one, elsewhere
```

## How it is used

- `cmd/relayproxy/default.pgo` sits in the directory of the main package, so `go build` finds it with `-pgo=auto`
  (the default of the toolchain). `-pgo=auto` is written explicitly in `.goreleaser.yaml` (the `semaphore` and
  `semaphore-fips` builds) and in `cmd/relayproxy/Dockerfile.local`. The release images only copy the binary that
  GoReleaser built.
- The CLI (`cmd/cli`) and the other commands have no `default.pgo`: they are built without a profile.
- The build proves it. After each relay build GoReleaser runs `.github/ci-scripts/pgo.sh check`, which fails unless
  `go version -m <binary>` shows `build -pgo=.../default.pgo`; the line is in the release log. The `build` job of CI
  runs the same check on a local build (`task pgo-check`).

## Measured gain

Method: the protocol of `AGENTS.md` through `task pgo-bench` (`-pgo=off` against the committed profile): test binaries built
once, run interleaved one round at a time, pinned to two CPUs, 10 runs of every benchmark (`-test.benchtime 200ms`,
`-test.cpu 1`), `benchstat`. Measured on a commodity 4-core / 8-thread Linux machine. 857 benchmark rows in the packages
named at the end of this page.

- Allocations: no change. Bytes and allocations per operation are equal in every package (geomean change 0.00% in the
  root package and the relay handlers; the few rows that `benchstat` marks are within 1%).
- Time: not resolved. The machine was shared with other work (the load average was above 3 for a good part of the run,
  against the limit of 3 in the protocol), and the spread of the runs is 40% to over 100% on many benchmarks, so almost
  every row is `~` (no significant change). The geomeans of time per operation move both ways (from -31% to +27%, by
  package) and follow the noise, not the profile. No row shows a significant slowdown of 3% or more.
- Read it as: the profile costs nothing measurable on these benchmarks and a gain is not demonstrated by them. The
  benchmarks measure the engine in isolation; the profile is weighted to the whole relay (HTTP, JSON, evaluation), where
  the expected gain of PGO is a few percent. Repeat `task pgo-bench` on a quiet machine before relying on a number.
- An earlier profile, without the `-hide` below, raised the allocations of the single evaluation of `corehttp` from 2 to 3
  per operation (72 to 216 B/op) and of `EvaluationTracking` by one: with it, the compiler inlines
  `Evaluator.RawVariation` into its caller and its result escapes. That profile was not committed. The profile script
  hides that one frame (callers and callees stay in the profile), which restores the allocations. Remove the hide when the
  result stays on the stack after inlining (`cmd/relayproxy/flagruntime/evaluator.go`).

## The weekly workflow

`.github/workflows/pgo.yml` runs every Monday and on demand (`workflow_dispatch`). It has three jobs:

| Job | What it does | Token permissions |
|---|---|---|
| `fleet-full` | the fleet test at the full size, with `-race`, on the file store and on the S3 emulator | `contents: read` |
| `profile` | produces a new profile from the full fleet, compares it with the committed one, runs the hot-path benchmarks of no profile, the committed profile and the new profile | `contents: read` |
| `open-pr` | commits the new profile and opens or updates the pull request | `contents: write`, `pull-requests: write` |

- A failure of `fleet-full` fails the run, which shows as a failed scheduled workflow.
- The new profile differs meaningfully when less than 80% of the top 30 functions by flat time of the committed profile
  are in the new one (`pgo.sh overlap`). Two profiles of the same code taken one after the other share 28 of 30 (93%),
  so the sampling noise stays above the limit.
- Nothing regresses when no hot-path benchmark shows a significant slowdown (`benchstat` marks only significant changes) or
  more bytes or allocations of 3% or more, for the new profile against the committed one and against no profile.
- `open-pr` runs only when the profile differs and nothing regresses. The branch is `automation/pgo-refresh`, fixed, so a
  rerun adds a commit to the same branch and updates the same pull request. The commit is made through the GraphQL
  `createCommitOnBranch` mutation, so GitHub signs it; there is no signing key and no `git push`. The pull request is
  made with `gh pr create`: no third-party action is used, and the only secret is the workflow token.
- The pull request body holds the decision, the overlap and the `benchstat` tables.

The benchmarks on a shared runner have no pinned CPUs and other jobs on the machine: the numbers in the pull request are
indicative. Before merging, run the local protocol on the branch:

```shell
git fetch origin automation/pgo-refresh                       # on main, with the committed profile
git show origin/automation/pgo-refresh:cmd/relayproxy/default.pgo > /path/new.pgo
task pgo-bench PGO_NEW=/path/new.pgo                         # no profile, committed profile, new profile
```

The usual rules apply: a profile is merged only if no hot-path benchmark regresses beyond noise.

## Review checklist

- The top functions (`go tool pprof -top cmd/relayproxy/default.pgo`) are relay and engine functions, not test or client code.
- The size stays small (the committed file is under 1 MB).
- `task pgo-bench` shows no regression of the new profile against the committed one and against no profile.
- `task pgo-check` passes.

## Measure it yourself

`task pgo-bench` follows the benchmark protocol of `AGENTS.md`: it builds the test binaries of the hot-path packages once per
variant (`-pgo=off`, the committed profile and, with `PGO_NEW`, a new one), runs them interleaved, one after the other for
each round, pinned to two CPUs with `taskset` (`PGO_BENCH_CPUS`, default `2,3`), and prints the `benchstat` tables. Check
that `uptime` shows a load under 3 first. The packages are the root package (`-tags=bench`), `rules/parser`,
`modules/core/flagdef`, `internal/cache`, and the relay handlers `cmd/relayproxy/corehttp` (bulk evaluation) and
`cmd/relayproxy/handler/ofrep`.
