# Performance: the soak harness, the benchmarks and the allocation guard

For developers. The user page is [Performance](../performance.md). The numbers of the first paragraph come from the harness, the table of figures from the benchmarks.

On a commodity 4-core machine, one relay proxy answers about 60,000 single-flag evaluations per second over HTTP/1.1
with a median latency around 0.1 ms. A bulk request that returns 48 flags answers about 20,000 times per second, which
is about 950,000 flag evaluations per second. The numbers come from the soak harness in `internal/loadtest`, with the
client and the server on the same machine. Treat them as a comparison between modes, not as a capacity promise.

Repeat one measurement with:

```shell
go run ./internal/loadtest/cmd/soak -target relay -endpoint ofrep-bulk -protocol h2c \
  -workers 64 -exporter discard -duration 40s -interval 5s -warmup 2
```

## Object and array values

Object and array variation values are encoded once, when the flags are loaded, so a bulk answer of large objects (about
2 KiB each) costs roughly 40% less time.

- A stored value takes its encoded size plus about 250 bytes: 1,000 flags with two 2 KiB object variations hold about
  4.5 MiB. The gauge `semaphore_config_encoded_bytes` reports the bytes of the running generation.
- A value larger than 64 KiB is not stored, and once the stored values of one flags object reach 16 MiB the others are
  not stored. They are encoded by the request instead. A flag with `scheduledRollout` is never stored.
- The relay needs the default JSON implementation of Go 1.27. Building with `GOEXPERIMENT=nojsonv2` is not supported.

## Conditional requests

A request that holds the tag of the flag change or configuration answer is answered `304` without building the body, so
the cost does not depend on the number of flags. A bulk request that holds a tag the relay remembers is answered without
an evaluation, see [ETag on the bulk evaluation](../openfeature/ofrep.md#etag-on-the-bulk-evaluation).

## Benchmarks of the hot paths

The benchmarks measure one thing each, without a network. Run them on a quiet machine, with test binaries built once and
pinned to CPUs, as in [the rules of the repository](../../AGENTS.md#performance):

```shell
# the base: a worktree of the revision to compare with (it must have the benchmark); both are built with -pgo=off
git worktree add /tmp/semaphore-base <revision>
(cd /tmp/semaphore-base && go test -pgo=off -c -o /tmp/corehttp-base.test ./cmd/relayproxy/corehttp)
go test -pgo=off -c -o /tmp/corehttp.test ./cmd/relayproxy/corehttp
cd cmd/relayproxy/corehttp
# ten rounds, one measurement of each binary per round, so a change of the machine hits both alike
: > base.txt; : > new.txt
for round in $(seq 10); do
  taskset -c 2,3 /tmp/corehttp-base.test -test.run '^$' -test.bench 'BenchmarkHotPaths/.*/.*/.*/^serial$' \
    -test.benchmem -test.benchtime 0.3s -test.cpu 1 -test.count 1 >> base.txt
  taskset -c 2,3 /tmp/corehttp.test -test.run '^$' -test.bench 'BenchmarkHotPaths/.*/.*/.*/^serial$' \
    -test.benchmem -test.benchtime 0.3s -test.cpu 1 -test.count 1 >> new.txt   # one core at a time
done
taskset -c 0-3 /tmp/corehttp.test -test.run '^$' -test.bench 'BenchmarkHotPaths/.*/.*/.*/^parallel$' \
  -test.benchmem -test.cpu 4 -test.count 10 > new-parallel.txt                  # the production shape
benchstat base.txt new.txt
```

- Always pass `-test.cpu`: without it the number of threads follows the machine and the figures do not compare.
- Check `uptime` first (load under 1), and run one thing at a time. Alternate the base and the new binary, one
  measurement each per round, as the loop does.
- A comparison needs the same benchmark code on both sides. Before the harness of this pull request, the benchmarks
  built the request and the recorder inside the timed loop, so a base from before it measures a different operation.
  Build both binaries from the benchmark files of the new revision (copy them into the base worktree), or do not
  compare across that change.
- A sub-benchmark name is split at every `/` and each part is a regular expression that matches anywhere:
  `flags=100` also selects `flags=1000`. Anchor it, `^flags=100$`.
- `-tags=bench` builds the benchmarks of the root package and of the stream service.

What the benchmarks of the relay do:

- `BenchmarkHotPaths` (`cmd/relayproxy/corehttp`) sends one request again and again through the whole handler chain
  (authentication, routing, middleware, handler, encoding) with a writer that keeps the status only. Every endpoint of the
  evaluation path has a row for 1, 100 and 1,000 flags, serial and from all the cores; the conditional ones also have a
  `304` row.
- `BenchmarkCollector`, `BenchmarkReload`, `BenchmarkRefusal` and `BenchmarkRefusalParallel` measure the event
  collector, a swap of a generation and the refusal of a bad key.
- The engine, the rule engine, the stream fan-out and the load of flags have their own benchmarks in their packages.

Rules for a benchmark: build the inputs before the timer, call `b.ReportAllocs()`, keep the result, and never call
`require` in the loop (`require.NoError(b, nil)` costs 150 ns because it calls `b.Helper`, `require.Equal` 350 ns): check
with a plain `if` and call `require` only on failure. Goroutines of `RunParallel` build nothing and call no `require`.

## Allocation guard

Every main path has a test, `Test..._AllocationsBudget`, with the exact number of allocations of one operation:

| Package | Paths |
|---|---|
| `cmd/relayproxy/corehttp` | OFREP single and bulk, version 1 single and all flags, flag change, configuration, collector, a refused key, through the whole chain |
| root | one evaluation (no rule, query, percentage) and the state of all flags |
| `rules/parser` | `Process` on ten kinds of rule |
| `cmd/relayproxy/service/stream` | a broadcast to 1 and 100 clients |
| `cmd/relayproxy/flagruntime` | the build of a generation of 1,000 flags |

- A figure that rose fails the row: remove the allocation, or, if it is needed, say why in the pull request and set the
  new figure in the row. A figure that fell fails it too: an optimisation worked, set the new figure so the gain is kept.
- The failure message of a row names the path, the budget and the measured figure, and says whether it ROSE or FELL.
  To find the new allocation of a path that rose, run the test in the package directory with a memory profile that
  records every allocation, and list the top functions:

  ```shell
  go test -pgo=off -run '^TestXxx_AllocationsBudget$' -memprofile mem.out -memprofilerate=1
  go tool pprof -sample_index=alloc_objects -top mem.out
  ```

- One naming rule: every test that counts allocations with `testing.AllocsPerRun` (directly or through a helper) is
  named `Test..._AllocationsBudget`. `task test-alloc-guard` selects the packages and the tests by that name, and first
  runs `.github/ci-scripts/alloc_guard.py check`, which fails and lists a test that counts allocations under another
  name.
- To read the figures of every row, run the test with `-v`: it logs them. Under `-race` the rows have their own figures
  (`wantRaceAllocs`).
- The figure is the least of 100 single runs (15 for the build row) with the garbage collector off, after one
  collection. A minimum is the right measure because the noise is only ever added: `testing.AllocsPerRun` counts the
  mallocs of the whole process, and the Go runtime refreshes its type-assertion and type-switch caches at random, about
  1 call in 1024 (`runtime/iface.go`), and each refresh allocates. A run can therefore measure one or two more than
  the real figure, never fewer, and the least sample is the real one. The collection
  empties the `sync.Pool`s once, before the runs, and no collection runs during them. The race detector drops one item in
  four from a pool at random, so a row that evaluates a query uses a flag set without one, and the build row is a floor
  under `-race`: `task test-alloc-guard` runs the guards without the race detector, in CI, at their exact figures.
- What the least of 100 can hide: the minimum is a best case. It hides any allocation that a request does not make in
  every run, however often it makes it: one request in 1,000, one in 10, even one in two. A single run without it sets
  the figure. The guard counts only what every request allocates, and it measures the request that finds everything in
  place (a warm cache, a full pool).
- The bulk and all-flags rows use flags without a query (see above), so a query that allocates once per flag (33 per
  request of 100 flags, `pkgs/evalcore/serializer.go`) is not guarded by them. The rows for a single evaluation with a
  query are.

## Figures

One core, 100 flags in the flag set unless said otherwise, whole handler chain, no network, built with `-pgo=off` (the
relay binary with its committed profile allocates one less per request, see [PGO](pgo.md#measured-gain)). Each figure
is the median of five runs. A 304 does not depend on the number of flags except for the configuration (derived from the flags it lists).

The B/op and allocs/op columns are current and measured (the rows of 1,000 flags too). The ns/op columns are the figures of the first measurement, before the
changes of [the second phase](#phase-2-the-collector-and-the-handler-chain): a time taken on another machine does not
compare, so those rows keep their old figure and the gain is in the table below.

| Path | ns/op | B/op | allocs/op | four cores, ns/op |
|---|---|---|---|---|
| OFREP single, static | 10,050 | 2,971 | 35 | 2,630 |
| OFREP single, query | 11,200 | 3,000 | 37 | 2,930 |
| OFREP bulk, 100 flags | 108,500 | 13,994 | 163 | 26,200 |
| OFREP bulk, 1,000 flags | 983,000 | 115,324 | 1,363 | 241,000 |
| OFREP bulk, 304 | 6,400 | 2,160 | 22 | 1,720 |
| Version 1 single | 9,280 | 2,811 | 29 | 2,400 |
| Version 1 all flags | 160,600 | 52,494 | 273 | 39,100 |
| Flag change, 200 (1,000 flags) | 212,900 | 5,858 | 1,024 | 54,900 |
| Flag change, 304 | 4,840 | 1,840 | 22 | 1,320 |
| Configuration, 200 (1,000 flags) | 2,149,000 | 279,659 | 7,373 | 541,000 |
| Configuration, 304 (1,000 flags) | 39,000 | 2,297 | 29 | 9,860 |
| Refused key | 3,050 | 856 | 10 | |
| Collector, 100 events | 1,905,000 | 26,030 | 431 | 507,000 |
| Reload, 1,000 flags | 50,200,000 | 14,662,582 | 250,201 | |
| Engine, static / query / percentage | 177 / 781 / 342 | 24 / 40 / 24 | 1 / 2 / 1 | |
| `Process` of one rule (rule engine) | 37 to 111 | 0 | 0 | |
| Stream broadcast, 100 clients | 132,800 | 53,050 | 903 | |
| Load of 1,000 flags with distinct queries | 21,200,000 | 10,028,302 | 165,121 | |

The engine, the rule engine and the single evaluation do not depend on the size of the flag set.

## Phase 2: the collector and the handler chain

Two changes of the second phase, measured with the loop above (ten rounds, one measurement of each binary per round,
pinned to two cores, `-test.cpu 1`; four pinned cores, `-test.cpu 4`, for the parallel column) on one second machine, so
the times are only comparable with each other. 100 flags, the median of ten.

- The collector reads each event straight from the bytes of the request into its feature or tracking event: no map per
  event and no `mapstructure`. What it accepts and refuses, the text of each refusal and the events the exporters receive
  are the same, with one difference: two keys of one event that differ only in case and name one field. `main` took one
  of them at random, now the key that is the name of the field wins, otherwise the last in the order of the body, as
  `encoding/json` does.
- `collect_eval_data_reference_test.go` in `cmd/relayproxy/handler/semaphore` holds a copy of the old reading and compares
  the two for recorded bodies and under fuzzing (a body for which the old reading disagrees with itself is skipped).
- The chain around every request sets its constant headers from one slice each, takes the recorder of the metrics from a
  pool, builds the label of a route once, and builds the access log record only for a line that is written.

| Path | before | after | allocs before | allocs after |
|---|---|---|---|---|
| Collector, 1 event | 18.7 µs | 6.3 µs | 169 | 35 |
| Collector, 100 events | 1,274 µs | 145 µs | 13,238 | 431 |
| Collector, 10,000 events | 133.3 ms | 14.4 ms | 1,320,111 | 40,051 |
| Collector, 100 events, four cores | 358 µs | 38.6 µs | 13,240 | 431 |
| Refused key | 2.31 µs | 2.08 µs | 18 | 10 |
| OFREP bulk, 304 | 3.98 µs | 3.78 µs | 29 | 22 |
| Flag change, 304 | 3.13 µs | 2.96 µs | 29 | 22 |
| OFREP single, static | 5.75 µs | 5.50 µs | 43 | 35 |

- The memory of a request of 10,000 events falls from 86.6 MiB to 6.2 MiB (8.7 kB to 0.26 kB per event).
- What is left in the chain is the request logger, the access log and the panic recovery of `huma-middleware` (one
  allocation each, 4 of 22 in a 304), the two contexts of the key check, and the routing of `net/http`.

## Hostile collector bodies

One request of the collector can be as large as `server.collector.maxBodySize` (16 MiB by default) and its keys ship in
external clients, so a body must cost time and memory in proportion to its size, and no more than before.

- The decoder reads each byte of a value once, whatever the nesting (it returns the end of a value as it decodes it), and
  keeps one member for each distinct key of a tracking event. The nesting depth is the one of the JSON decoder that runs
  first (a limit of 10,000 levels, then `400` with `exceeded max depth`, the same text as `main`).
- `TestCollectEvalData_HostileBodies_AllocationsBudget` sends 16 shapes at 1 and 4 MiB. 4 times the body must allocate at
  most 4.5 times the bytes, and no row may allocate more than the old reading (`referenceIngest`). The count of bytes
  is exact, so the test has no clock. It cannot see a loop that costs time without memory: `BenchmarkCollectEvalData_Hostile`
  times each shape at 1, 4 and 16 MiB, and a row that grows more than 4 times from 4 to 16 MiB is not linear.
- The shapes (`collect_eval_data_shapes_test.go`) also seed the differential fuzz target.

Measured on one pinned core, the median of three, one request of 16 MiB (`main` against this branch), and the 4 MiB
body of the branch for the scaling:

| Shape | main, 16 MiB | branch, 16 MiB | branch, 4 MiB | 16 / 4 |
|---|---|---|---|---|
| deep array around a long string in `value` | 0.039 s, 16.8 MiB | 0.042 s, 16.3 MiB | 0.013 s | 3.2x |
| deep object around a long string in `metadata` | 0.040 s, 19.7 MiB | 0.041 s, 18.8 MiB | 0.013 s | 3.2x |
| deep array around a long string in `evaluationContext` | 0.079 s, 87.2 MiB | 0.040 s, 16.3 MiB | 0.013 s | 3.1x |
| case variants of `trackingEventDetails`, descending | 0.715 s, 307 MiB | 0.362 s, 199 MiB | 0.082 s | 4.4x |
| case variants of `trackingEventDetails`, ascending | 0.685 s, 307 MiB | 0.250 s, 199 MiB | 0.057 s | 4.4x |
| case variants of every tracking field | 0.299 s, 138 MiB | 0.171 s, 86 MiB | 0.040 s | 4.3x |
| case variants of every feature field | 0.176 s, 28.6 MiB | 0.126 s, 1.5 MiB | 0.032 s | 3.9x |
| duplicate `kind` keys | 0.207 s, 45.2 MiB | 0.076 s, 0 | 0.019 s | 4.0x |
| duplicate `trackingEventDetails` keys | 0.295 s, 211 MiB | 0.074 s, 0 | 0.019 s | 3.9x |
| non-ASCII keys naming a field | 0.315 s, 64.0 MiB | 0.213 s, 0 | 0.054 s | 3.9x |
| non-ASCII keys of other words | 0.286 s, 51.2 MiB | 0.193 s, 0 | 0.049 s | 3.9x |
| escaped keys naming a field | 0.435 s, 64.0 MiB | 0.175 s, 0 | 0.043 s | 4.1x |
| huge `metadata` | 0.990 s, 448 MiB | 0.311 s, 175 MiB | 0.061 s | 5.1x |
| huge `evaluationContext` | 1.150 s, 495 MiB | 0.315 s, 175 MiB | 0.063 s | 5.0x |
| an element with unknown fields | 2.167 s, 511 MiB | 0.115 s, 0 | 0.030 s | 3.8x |

- An earlier version of the decoder measured a value again for each level of nesting: 9,000 levels around
  a 16 MiB string took 70 s (0.15 s on `main`), and many spellings of one field name in descending order took 16.7 s at
  1 MiB (53 ms on `main`). Both are closed.
- A value that the old reading also builds (a huge `metadata`) allocates its map and its values, and takes the 5x of
  a map that outgrows the cache from 4 to 16 MiB, as `main` does.
