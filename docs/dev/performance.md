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

## Reload and load

A reload reads the flags object again when its bytes changed. Where the time went, on the profile of a reload of
1,000 flags (allocated objects, before the change):

| Where | Share |
|---|---|
| The YAML library: parsing nodes, scalars, resolving tags | about 85% of a reload that changes little |
| Decoding into the flag structs (reflection, new values) | about 15 to 20% |
| Walking the tree for the unknown fields and the paths | about 5% |
| Query compile on load (rule parser) | about 54% of the CPU of a load of 1,000 flags; no single site above 8% |

- The file was parsed twice (the engine parser, then the format reader that reports the unknown fields), and the
  format reader decoded every flag again into a value it threw away.
- The decoder of the YAML library compares each key of a mapping with every key after it: with 10,000 flags that was
  70% of the CPU of a reload.

What a reload does now:

- One parse. The file is read once into a node tree, and the same tree gives the flags and the unknown fields.
- A digest of the node tree of each flag (SHA-256 of kind, style, tag and text of every node, in order).
- A flag whose digest equals the one of the same flag in the running generation is not decoded, converted, validated,
  hashed or checked again: the definition, hash, segment references and format check of the running generation are
  taken over. `Stats.FlagsReused` counts them.
- The flags that changed are decoded in chunks of 128 entries, so the duplicate-key check of the library works on a
  small mapping and the time grows with the number of flags, not with its square.
- A source that names its objects by their content (the direct way, [flag sources](../relay-proxy/flag-sources.md)) gives
  a changed file a new name. The reader says where an object is read from (`Origin`: connection and key), and an object
  with a new name takes its flags over from the running object of the same origin.

Why taking a flag over is safe:

- What a flag becomes depends on its own text and on the validation service of the builder. The service is the same for
  every generation of a builder, and the relay gives it no segment catalogue (a catalogue only adds a warning).
  Nothing of the flag set that serves the flags enters it.
- The digest covers the whole node tree of the flag, so a flag written another way (flow style, another quoting) is read
  again. The key of the flag is its name: the same text under another name is read again.
- A flag is taken over only when it was accepted with the hash of its content in the running generation, and the format
  is the same. A rejected flag, a flag whose hash is not exact (for example a NaN in a metadata value) and a flag of
  another format is read again.
- A file that is not a plain mapping (a merge key, an alias, a duplicate key, a decode error, JSON
  text, another format) is read by the whole-file readers: the answers, the errors and their text are the same as before.
  A name that is written twice is found before any chunk is decoded, so the error is the one of the whole file.
- A flag that is taken over does not write again the log lines that validation writes when a flag is built. The only
  line of that kind is the warning about a rule that uses a segment the service does not define, and it is written
  only when the service has a segment catalogue, which the relay never gives it: a user of the relay sees no
  difference. (Evaluation log lines are not part of the build.)
- Flags are immutable after a build: two generations hold the same flag value and nobody writes it. A test holds the
  old generation with weak pointers and shows that it is collected once the new one runs (what only it held is
  released; what was shared stays).

Measured with test binaries built once (`-pgo=off`), pinned to two cores, ten alternating rounds, `benchstat`
(`BenchmarkReload`, `BenchmarkReloadChanged` in `cmd/relayproxy/corehttp`; `BenchmarkBuildFull` in
`cmd/relayproxy/flagruntime`, build tag `bench`). The base is the revision before the change with the same benchmark
files:

| Row | Time, base to now | Bytes per op | Allocations per op |
|---|---|---|---|
| Reload, 1,000 flags, 0% changed | 29.6 ms to 10.1 ms (-66%) | 13.98 to 4.85 MiB | 250.1k to 69.0k |
| Reload, 1,000 flags, 1% changed | 29.8 ms to 9.9 ms (-67%) | 13.98 to 4.89 MiB | 250.2k to 69.9k |
| Reload, 1,000 flags, all changed | 30.2 ms to 19.1 ms (-37%) | 14.33 to 8.72 MiB | 255.1k to 157.4k |
| Reload, 10,000 flags, 0% changed | 829 ms to 94.8 ms (-89%) | 137.9 to 46.5 MiB | 2.49M to 684k |
| Reload, 10,000 flags, 1% changed | 832 ms to 96.2 ms (-88%) | 137.9 to 46.9 MiB | 2.50M to 693k |
| Reload, 10,000 flags, all changed | 827 ms to 195 ms (-76%) | 141.3 to 85.1 MiB | 2.55M to 1.57M |
| Cold build of the benchmark fleet (load) | 812 ms to 481 ms (-41%) | 429 to 254 MiB | 7.69M to 4.73M |
| One flags object changes in the fleet | 3.7 ms to 2.0 ms (-45%) | 2.29 to 1.95 MiB | 20.1k to 14.3k |

What is left in the profile:

- Parsing the YAML into nodes is about 85% of a reload that changes little. Only a reader that does not build the
  nodes of an unchanged flag, or another parser, takes it down.
- The decode into the flag structs (reflection) is the next share, for the flags that changed.
- The query compile on load: the rule parser, spread over many sites. It is not touched.
- A file with a merge key or an alias is read as a whole and pays the quadratic duplicate-key check of the library.
- JSON and TOML flag files are not on the new path.

### The validation before the build

Before a flag file reaches the builder, the flag data validates it (`cmd/relayproxy/flagdata`, a flag set file is
refused as a whole when one of its files fails). Three readers look at a YAML flag file: the strict read of the format
package (`controlplane.ValidateObject`: the size and shape limits, duplicate and non-string keys, the validation of every
flag), the flag check of the engine (`flagcheck.Check`: the loader of the relay and the validation of its flags) and
the list of the flag keys (`controlplane.UnmarshalFlags`, which is the strict read again). In the pull request that
moved the format package to a strict reader (#265) each of them read the whole text, so a reload read it three more
times before the builder, and the digest reuse of the builder started only after that. The reload of 1,000 flags with
nothing changed went from 12 ms to 62 ms, and at 10,000 flags from 125 ms to 1.65 s (the decoder of the YAML library
compares the keys of a mapping with each other, so the time grew with the square of the number of flags).

What the validation does now:

- A file that did not change (the SHA-256 of its bytes, never its date or its store marker) is not validated again:
  the answer, with the list of its keys, is kept for the content while a flag set file names it. A rewrite of the same
  bytes under a new date costs a few hundred allocations. Two flag set files that name the same bytes share the answer;
  the names and the API keys of each stay its own.
- A changed YAML file that is a plain mapping is read once into a node tree. The strict read, the flag check and the
  key list use that tree, and the flags are decoded a chunk at a time (the same way as the builder). Each flag has the
  digest of its nodes and its key, and a flag that passed all the checks in the last good read of the same file is not
  checked again. The steps that the check counts are kept with it, because the limit of a file counts all its flags.
- Only a file that passes takes this path. A file that is refused, JSON text, TOML, a file with a merge key, an alias, a
  duplicate key or a second document, and a file whose check is within 16 steps of the limit are read by the three
  readers as before, so what they refuse and the text of the refusal are the same as before. The answer that is kept
  for a flag is a function of its key and its digest only, so it cannot leak from one content to another.
- What is not shared: the strict read and the flag check decode into different types (the typed format and the engine
  loader), so each decodes the flags that changed, from one tree. The builder reads the file again, with its own tree: the
  file is parsed twice per change (the validation and the build), and the rest is taken over per flag.

Measured with test binaries built once (`-pgo=off`), pinned to two cores (`taskset -c 2,3`), ten alternating rounds,
`benchstat`, the same benchmark files on both sides (`BenchmarkReloadChanged` in `cmd/relayproxy/corehttp`). The base
is the revision before the change; the reload before the validation of #265 (`8575cf86c`, the pull request #262) is
in the last column, from the bisect of the performance run of 2026-12-01 (the allocations are exact):

| Row | Before | Now | Change | #262 |
|---|---|---|---|---|
| Reload, 1,000 flags, 0% changed | 62.7 ms, 410.0k allocations | 23.5 ms, 137.9k | -62.5% | 12.2 ms, 69.0k |
| Reload, 1,000 flags, 1% changed | 62.8 ms, 410.9k | 23.4 ms, 139.8k | -62.8% | |
| Reload, 1,000 flags, all changed | 72.5 ms, 491.4k | 44.7 ms, 325.0k | -38.4% | |
| Reload, 10,000 flags, 0% changed | 1,645 ms, 4.088M | 239 ms, 1.368M | -85.4% | 125 ms |
| Reload, 10,000 flags, 1% changed | 1,640 ms, 4.096M | 242 ms, 1.387M | -85.3% | |
| Reload, 10,000 flags, all changed | 1,750 ms, 4.902M | 464 ms, 3.238M | -73.5% | |

A reload that changes little is two parses of the file (the validation and the build) and the per-flag work of
what changed, so it stays about twice the figure of #262: sharing the tree of the validation with the builder would
take it to that figure, and needs the builder to be handed a parsed tree (a wider trust than it has now).

The guard rows are in `TestConsumer_Reload_AllocationsBudget` (package `flagdata`): they measure a reload through the
consumer, so the validation is in the figure. The row of the builder guard measures the builder alone, which is why it
did not see the regression of #265.

## Allocation guard

Every main path has a test, `Test..._AllocationsBudget`, with the number of allocations of one operation (the budget is the figure that was measured):

| Package | Paths |
|---|---|
| `cmd/relayproxy/corehttp` | OFREP single and bulk, version 1 single and all flags, flag change, configuration, collector, a refused key, through the whole chain |
| root | one evaluation (no rule, query, percentage) and the state of all flags |
| `rules/parser` | `Process` on ten kinds of rule, and on the shapes that allocated once (a missing attribute, an operand of the wrong type, an upper-case literal or value, a version with a prerelease or one that is not valid, paths of 6 and 12 segments, lists of 16 and 64 strings, a complex query that matches and one that does not); `NewEvaluator` for 1, 5 and 20 terms and for the worst query that each limit accepts |
| `cmd/relayproxy/service/stream` | a broadcast to 1 and 100 clients |
| `cmd/relayproxy/flagruntime` | the build of a generation of 1,000 flags: cold, nothing changed, 1% changed, every flag changed |
| `cmd/relayproxy/flagdata` | the validation of a reload of 1,000 flags through the consumer: first load, nothing changed, one flag changed, every flag changed, the same bytes under a later date |

- A figure more than 10% above its budget fails the row (one more for a budget under 10: `measured <= budget + budget/10`).
  Remove the allocation, or, if it is needed, say why in the pull request and set the new figure in the row. The race
  rows follow the same rule.
- A figure below its budget passes. When it is more than 10% below, the test logs a hint (`-v`): an optimisation worked,
  set the new figure so the gain is kept. Keep every budget at the figure that is measured, so the 10% is real headroom.
- The failure message of a row names the path, the budget and the measured figure, and says that it ROSE.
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
  under `-race`: `task test-alloc-guard` runs the guards without the race detector, in CI, where their figures are the most stable.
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
  | OFREP single, query on the tier (whole chain) | 45 | 46 | 34 | 36 |
  | OFREP bulk, 100 flags, a third with a query on the tier | 202 | 202 | 162 | 163 |
  | Version 1 all flags, 100 flags, a third with a query on the tier | 312 | 312 | 272 | 273 |
  | Engine, `BoolVariation` with a query | 3 | 3 | 2 | 3 |
  | Engine, `AllFlagsState`, 100 flags, a third with a query | 82 | 82 | 49 | 50 |
  | Engine, one flag with a rule (`Value`: a nikunjy rule, a jsonlogic rule) | 2 and 10 | 2 and 10 | 1 and 9 | 2 and 10 |

  So for new users the gain of a single evaluation of the relay is 2 allocations, not 3 (the key box does not help
  it), the engine's single query evaluation gains nothing, and a request that evaluates many flags (a bulk request, all
  flags) gains about 32 or 33 either way: one box serves the rest of the request.

## The rules package

The language is parsed by a generated ANTLR parser and compiled once for each distinct text. Hostile and realistic figures, from the benchmarks of `rules/parser` (`ops_bench_test.go`, `complex_bench_test.go`, `in_bench_test.go`). The allocation counts are exact; the times were taken one run each on a machine that was not idle, so read them as indicative.

- Limits before parsing: `NewEvaluator` refuses a query over 8 MiB, and counts the other limits on the tokens of the generated lexer, as it reads them, before the parser runs (nesting 200, path 32 segments, 500,000 list elements, 100,000 tokens outside lists). The first token over a limit, and the first byte that no token starts with, stops the lexer. The generated parser recurses once for each level of nesting, and 2,000,000 levels overflow the stack (a fatal error that `recover` does not catch); 200 levels use 0.5 MB. The cost of the worst query that each limit accepts is a row of `TestNewEvaluator_LimitsAllocationsBudget`:

  | Worst accepted query | Allocations | Heap allocated |
  |---|---|---|
  | 1, 5, 20 terms | 97, 286, 918 | 0.01, 0.02, 0.06 MiB |
  | nesting 200 | 2,099 | 0.16 MiB |
  | path of 32 segments (27 s at 8,000 segments before) | 570 | 0.03 MiB |
  | 500,000 equal ints | 4.5 million | 351 MiB |
  | 500,000 strings | 4.0 million | 414 MiB |
  | 100,000 tokens (12,500 terms) | 525,000 | 41 MiB |
  | one string of 8 MiB | 95 | 48 MiB |
  | 8 MiB of blanks | 97 | 8 MiB |

- There is one tokenizer: the generated lexer. The limits are computed from its tokens, so they cannot disagree with it (an earlier scan of the text did, and was bypassed with paths that start with `_`, `:`, `.`, `-` or a digit, and with a junk byte between paths). The path limit counts the attribute names that the dots of the grammar join (`attrPath : ATTRNAME subAttr?`). A byte that starts no token is a syntax error, reported once: the lexer does not drop it and go on, and the parser stops at its first error.
- The attribute path stays recursive in the grammar (`attrPath : ATTRNAME subAttr?`). The tool that generates the parser (ANTLR 4.13.2, `gen.sh`) is not installed on the build machines, and generated code is not edited by hand, so the quadratic cost is bounded by the path limit instead (32 segments, counted on the lexer's tokens).
- A list of equal elements made the hash set quadratic (500,000 equal ints took 58 s): an element that is in the table already is no longer added.
- The debug error is not built by `Process`. A missing attribute went from 368 ns and 5 allocations to 37 ns and none, a type mismatch from 330 to 440 ns and 5 to 6 allocations to 37 to 44 ns and none. `ProcessDebug` returns it as the result of the call.
- A string literal is lower-cased once at compile (an upper-case literal: 108 ns and 1 allocation, then 48 ns and none). The upper-case context value still allocates once.
- A version with a prerelease is parsed in a buffer on the stack (365 ns and 4 allocations, then 209 ns and none), and one that is not a version costs 1,026 ns and 12 allocations before, 64 ns and none now.
- The attribute stack holds 8 entries inline (a path of 6 segments allocated, now a path of up to 9 does not); a longer path reserves the rest in one allocation.
- `IN` on strings uses the hash set from 16 elements (64 before): 16 strings, 72 ns to 44 ns (hit); the set holds less than the list from 16 (745 bytes against 880 for 16 strings, 1,641 against 2,400 for 63) and has 8% fewer allocations to build. Ints stay at 64.

## Figures

One core, 100 flags in the flag set unless said otherwise, whole handler chain, no network, built with `-pgo=off` (the
relay binary with its committed profile allocates one less per request, see [PGO](pgo.md#measured-gain)). Each figure
is the median of five runs (ten for the serial figures that changed). The B/op and allocs/op columns are measured on the
branch (the rows of 1,000 flags too) and current; the ns/op columns are the figures of the earlier measurements, a time
taken on another machine does not compare, and the gain of the second phase is in the table below. A 304 does not depend on the number of flags, except for the configuration of a list of flags (derived from the flags it lists).

| Path | ns/op | B/op | allocs/op | four cores, ns/op |
|---|---|---|---|---|
| OFREP single, static | 9,495 | 2,635 | 33 | 2,470 |
| OFREP single, query (same user again) | 10,764 | 2,648 | 34 | 2,789 |
| OFREP bulk, 100 flags | 107,745 | 13,466 | 130 | 25,870 |
| OFREP bulk, 1,000 flags | 974,565 | 109,999 | 1,030 | 235,800 |
| OFREP bulk, 304 | 6,400 | 2,160 | 22 | 1,720 |
| Version 1 single | 8,490 | 2,475 | 27 | 2,214 |
| Version 1 all flags | 159,172 | 51,966 | 240 | 38,570 |
| Flag change, 200 (1,000 flags) | 4,693 | 1,880 | 21 | 1,286 |
| Flag change, 304 | 4,750 | 1,896 | 22 | 1,308 |
| Configuration, 200 (1,000 flags) | 91,131 | 133,470 | 30 | 24,480 |
| Configuration, 304 (1,000 flags) | 7,440 | 2,344 | 29 | 1,900 |
| Refused key | 3,050 | 856 | 10 | |
| Collector, 100 events | 1,905,000 | 26,037 | 431 | 507,000 |
| Reload, 1,000 flags | 9,680,000 | 5,091,000 | 69,090 | |
| Engine, static / query / percentage | 177 / 781 / 342 | 24 / 40 / 24 | 1 / 2 / 1 | |
| `Process` of one rule (rule engine) | 37 to 111 | 0 | 0 | |
| Stream broadcast, 100 clients | 132,800 | 53,050 | 903 | |
| Load of 1,000 flags with distinct queries | 21,200,000 | 10,028,302 | 165,121 | |

The engine, the rule engine and the single evaluation do not depend on the size of the flag set.

## Phase 2: the collector and the handler chain

Two changes of the second phase, measured with the loop above (ten rounds, one measurement of each binary per round,
pinned to two cores, `-test.cpu 1`; four pinned cores, `-test.cpu 4`, for the parallel column) on one second machine, so
the times are only comparable with each other. 100 flags, the median of ten. The base is `main` with the stored answers and the tables built at the swap.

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
| Collector, 1 event | 18.4 µs | 6.3 µs | 169 | 35 |
| Collector, 100 events | 1,264 µs | 144 µs | 13,238 | 431 |
| Collector, 10,000 events | 132.3 ms | 14.4 ms | 1,320,105 | 40,053 |
| Collector, 100 events, four cores | 357 µs | 38.4 µs | 13,240 | 431 |
| Refused key | 2.22 µs | 2.03 µs | 18 | 10 |
| OFREP bulk, 304 | 3.81 µs | 3.62 µs | 29 | 22 |
| Flag change, 304 | 3.05 µs | 2.88 µs | 29 | 22 |
| OFREP single, static | 5.25 µs | 5.13 µs | 41 | 33 |

- The memory of a request of 10,000 events falls from 86.6 MiB to 6.2 MiB (8.7 kB to 0.26 kB per event).
- What is left in the chain is the request logger, the access log and the panic recovery of `huma-middleware` (one
  allocation each, 4 of 22 in a 304), the two contexts of the key check, and the routing of `net/http`.

## Hostile collector bodies

One request of the collector can be as large as `server.collector.maxBodySize` (16 MiB by default) and its keys ship in
external clients, so a body must cost time and memory in proportion to its size, and no more than before.

- The decoder reads each byte of a value once, whatever the nesting (it returns the end of a value as it decodes it), and
  keeps one member for each distinct key of a tracking event. The nesting depth is the one of the JSON decoder that runs
  first (a limit of 10,000 levels, then `400` with `exceeded max depth`, the same text as `main`).
- `TestCollectEvalData_HostileBodies_AllocationsBudget` sends 16 shapes at 512 KiB and 2 MiB. 4 times the body must allocate at
  most 4.4 times the bytes, and no row may allocate more than 110% of what the old reading does (`referenceIngest`). The
  test counts bytes, so it has no clock. It cannot see a loop that costs time without memory: `BenchmarkCollectEvalData_Hostile`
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
