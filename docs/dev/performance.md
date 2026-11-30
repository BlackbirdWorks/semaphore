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
the cost does not depend on the number of flags (for the configuration, of the answer that lists every flag: the tag of
a list is made from the flags it lists). A bulk request that holds a tag the relay remembers is answered without an
evaluation, see [ETag on the bulk evaluation](../openfeature/ofrep.md#etag-on-the-bulk-evaluation).

## Stored answers

The `200` of the flag change and configuration endpoints is made from bytes that the flag set stored, not encoded for
each request. Nothing is stored at a swap: each piece is made by the first request that needs it and kept for the
life of the flag set. A flag set that a later generation carries over by pointer keeps its pieces.

- Flag change: the body (`{"flags":{...},"hash":n}` and its newline) is encoded once, and the tag is made from the same
  bytes. A request writes them as they are.
- Configuration: the member of each flag (`"key":{...}`, with the default of `trackEvents` and the segments the flag
  uses) is encoded once. A request lists its flags in key order and copies the members into one buffer. The shown
  enrichment is encoded once, with the evaluator. The tag of the answer that lists every flag is kept for the flag
  set and the enrichment.
- What each costs in memory, measured on flags of about 120 bytes of JSON (a real flag is larger, and the members grow
  with it):

  | Flags in the flag set | Flag change body | Configuration members | One configuration answer (transient) |
  |---|---|---|---|
  | 1,000 | 22 KB | 244 KB (244 bytes a flag) | 124 KB |
  | 10,000 | 228 KB | 2.3 MB (230 bytes a flag) | 1.25 MB |

  The built flag set itself is 1.2 MB at 1,000 flags and 9.6 MB at 10,000, so the members add about a fifth, and only
  for a flag set whose configuration was asked for. The bound is the JSON of the flags of the flag set plus about 100
  bytes a flag. The gauge `semaphore_config_encoded_bytes` counts the encoded variation values only, not these.
- Each flag set stores its own pieces, so two flag sets on the same source store them twice: a keyed flag set and a
  public one (a flag set with no key) built from the same flag object. Measured on 1,000 flags, the heap grew by 477 KB
  for the first answers of a keyed set alone, 467 KB for a public set alone, and for both 468 KB and then 433 KB more
  for the second. The public flag set made from one source shares the flags with it, not the stored pieces; sharing
  them would need the two flag sets to be built from one parsed object, which they are not today, so the cost is
  stated, not removed. A public flag set that is the only user of its source (the usual case) stores them once.
- The first request after a swap pays what a request paid before (about 2 ms for the configuration of 1,000 flags), once
  for each flag set that changed. A swap itself costs the same as before (1,000 flags: 50.5 ms, 250,185
  allocations before and 50.4 ms, 250,190 after; 10,000 flags: 1.150 s before, 1.170 s after, +1.7%, 2,494,647 and
  2,494,654 allocations).

## The views of a swap

The HTTP adapter makes the views of the flag sets of a runtime when the runtime is stored (the holder calls it right
after the store), not on the first keyed request. Until then the adapter held the previous runtime, with its flag sets
and tables: about 8 MB at 300 flag sets and 30,000 flags. `TestFleet_Memory` (`SEMAPHORE_FLEET_SIZE=full`) reads the
heap right after a refresh: 110.0 MB before, 100.6 MB now (101.6 MB after a request to every flag set). A request that
loaded a runtime before a swap gets views that are not kept, so it cannot hold the old runtime again.

- The adapter registers its function with `Holder.OnStore` first, then makes the table from the runtime that is current
  at that moment: a store before the registration is the runtime the table is made from, a store after it reaches the
  function, so no store is missed.
- A function of `OnStore` must not panic. If it does, the holder recovers it, logs it at the error level through the
  logger of the engine and goes on with the other functions and the rest of the swap, so the status and the
  statistics always match the runtime that readers see.
- There is no unregister. The adapter of a core lives as long as the holder of the core, which is as long as the relay
  (nothing closes an adapter); a test builds a core for each adapter.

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
- The bulk and all-flags rows named "pool free" use flags without a query (see above). The rows "a third with a query"
  have queries and run without `-race` only.
- The rows that evaluate a query on the tier ("on the tier") come twice, "same key again" and "new key". The flags of
  these rows query an attribute of the context, so every key takes the same path through them. The map of a query
  context keeps the box of the targeting key it was last filled from, so "same key again" (one user over and over)
  allocates less than "new key" (a different user with every request, the keys made before the measure). Real traffic
  is "new key": read that row for the cost a request pays, and the other for the best case. The rows without "on the
  tier" query the key (only one user matches) and send one user, as they did before.

  | Row | main, same key | main, new key | now, same key again | now, new key |
  |---|---|---|---|---|
  | OFREP single, query on the tier (whole chain) | 45 | 46 | 42 | 44 |
  | OFREP bulk, 100 flags, a third with a query on the tier | 202 | 202 | 169 | 170 |
  | Version 1 all flags, 100 flags, a third with a query on the tier | 312 | 312 | 279 | 280 |
  | Engine, `BoolVariation` with a query | 3 | 3 | 2 | 3 |
  | Engine, `AllFlagsState`, 100 flags, a third with a query | 82 | 82 | 49 | 50 |
  | Engine, one flag with a rule (`Value`: a nikunjy rule, a jsonlogic rule) | 2 and 10 | 2 and 10 | 1 and 9 | 2 and 10 |

  So for new users the gain of a single evaluation of the relay is 2 allocations, not 3 (the key box does not help
  it), the engine's single query evaluation gains nothing, and a request that evaluates many flags (a bulk request, all
  flags) gains about 32 or 33 either way: one box serves the rest of the request.

## Figures

One core, 100 flags in the flag set unless said otherwise, whole handler chain, no network, built with `-pgo=off` (the
relay binary with its committed profile allocates one less per request, see [PGO](pgo.md#measured-gain)). Each figure
is the median of five runs (ten for the serial figures that changed). A 304 does not depend on the number of flags, except for the configuration of a list of flags (derived from the flags it lists).

| Path | ns/op | B/op | allocs/op | four cores, ns/op |
|---|---|---|---|---|
| OFREP single, static | 9,495 | 2,846 | 41 | 2,470 |
| OFREP single, query (same user again) | 10,764 | 2,856 | 42 | 2,789 |
| OFREP bulk, 100 flags | 107,745 | 13,602 | 137 | 25,870 |
| OFREP bulk, 1,000 flags | 974,565 | 110,146 | 1,037 | 235,800 |
| OFREP bulk, 304 | 6,400 | 2,299 | 29 | 1,720 |
| Version 1 single | 8,490 | 2,638 | 35 | 2,214 |
| Version 1 all flags | 159,172 | 52,094 | 247 | 38,570 |
| Flag change, 200 (1,000 flags) | 4,693 | 2,008 | 28 | 1,286 |
| Flag change, 304 | 4,750 | 2,024 | 29 | 1,308 |
| Configuration, 200 (1,000 flags) | 91,131 | 133,606 | 37 | 24,480 |
| Configuration, 304 (1,000 flags) | 7,440 | 2,480 | 36 | 1,900 |
| Refused key | 3,050 | 979 | 16 | |
| Collector, 100 events | 1,905,000 | 868,323 | 13,238 | 507,000 |
| Reload, 1,000 flags | 50,200,000 | 14,662,582 | 250,201 | |
| Engine, static / query / percentage | 177 / 781 / 342 | 24 / 40 / 24 | 1 / 2 / 1 | |
| `Process` of one rule (rule engine) | 37 to 111 | 0 | 0 | |
| Stream broadcast, 100 clients | 132,800 | 53,050 | 903 | |
| Load of 1,000 flags with distinct queries | 21,200,000 | 10,028,302 | 165,121 | |

The engine, the rule engine and the single evaluation do not depend on the size of the flag set.
