# loadtest

Tools to measure the throughput and the memory stability of the evaluation hot path.

## Benchmarks

| What | Where | Run |
| --- | --- | --- |
| Library variations per scenario (no rule, rule, multiple rules, JsonLogic, percentage, progressive, scheduled, large `in` list), tracking off/on, serial/parallel, all-flags state (10/100/1000) | `variation_scenarios_bench_test.go` (build tag `bench`) | `go test -tags bench -run xxx -bench 'Scenarios\|AllFlagsState' -benchmem .` |
| Relay proxy handlers in-process (Semaphore eval/allflags, OFREP eval/bulk) | `internal/loadtest/relay/handlers_bench_test.go` | `go test -run xxx -bench Handlers -benchmem ./internal/loadtest/relay` |
| Event store, flush cycle, manager with discard/slow/failing exporter | `exporter/exporter_bench_test.go` | `go test -run xxx -bench . -benchmem ./exporter` |
| Flag cache reads, with concurrent `UpdateCache` | `internal/cache/cache_bench_test.go` | `go test -run xxx -bench . -benchmem ./internal/cache` |

Compare two runs with `benchstat old.txt new.txt` (use `-count=10`).

## Soak

`internal/loadtest/cmd/soak` evaluates at max rate with N goroutines against the embedded library
or a real relay proxy over loopback HTTP, with event tracking on and a selectable exporter
behaviour (`discard`, `slow` = 2s per batch, `failing`), and prints one line per interval:
evals/s, p50/p99 latency (1 evaluation out of 16 is timed), post-GC heap (HeapAlloc, HeapInuse,
HeapObjects), NumGC and goroutines.

```
go run ./internal/loadtest/cmd/soak -target library -exporter slow -duration 60s
go run ./internal/loadtest/cmd/soak -target relay -endpoint semaphore-eval -exporter failing -duration 60s
go run ./internal/loadtest/cmd/soak -target relay -endpoint ofrep-bulk -flag x -duration 60s
```

Endpoints: `semaphore-eval`, `semaphore-allflags`, `ofrep-eval`, `ofrep-bulk`. Only `semaphore-eval` and `ofrep-eval` queue events: `-exporter slow|failing` is rejected on the bulk
endpoints (they would bypass the exporter). Unknown `-endpoint`/`-exporter` values are rejected, a failed evaluation
(for example an unknown `-flag`) counts as an error, and Ctrl+C stops the run without a verdict (exit status 130). `-cpuprofile` writes a CPU profile.
`-protocol http1|h2c` (relay target) selects HTTP/1.1 with keep-alive or HTTP/2 over cleartext with prior knowledge (the proxy is started
with `server.enableH2C`; a response that does not use the expected protocol counts as an error). For the bulk endpoints the
report gives flags evaluated per second next to calls per second (one probe request counts the flags of a response), and the last
lines print the window after the warm-up: calls/s, flags/s, errors and p50/p95/p99 latency. See
[the performance page](../../docs/userguide/reference/performance.md) for a measured matrix.
For the relay target the proxy runs in the same process as the load generator (the heap and the
CPU are shared), the exporter is the webhook exporter pointed at a local sink with the chosen
behaviour.

The final line is the verdict (PASS or FAIL, exit status 1 on FAIL). The heap is reported (the `heap` columns of the time
series and the growth of the median post-GC HeapInuse over the window) and never judged:

- no evaluation may fail;
- the goroutine count must not exceed its value at the end of the warm-up by more than 64.

A memory safety stop protects the machine from a runaway run: when the live heap of the process passes 6 GiB
(`Options.MaxHeapBytes`), the run is cancelled, the last line says `STOPPED by the memory safety limit` and the run has no
verdict (exit status 1, like a FAIL). It is a safety stop, not a judgment of heap growth.

The run needs at least 3 samples after the warm-up: use `-duration` >= 6 x `-interval`.
