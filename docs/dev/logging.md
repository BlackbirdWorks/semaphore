# Logging

One rule: **a function that takes a context does not take a logger.** The logger is in the context, and the function
pulls it with `logctx.From(ctx)` (package `pkgs/logctx`), or with `requestlog.From(ctx)` when it is code of
`internal/relay` that runs in the flow of a request (handlers, helpers, services): the request logger is built by the
logging middleware the first time it is asked for, and only `requestlog.From` finds it. `internal/archtest` fails for a
non-test function that takes both a `context.Context` and a `*slog.Logger`, and for a `logctx.From` call in the request
path packages of the relay.

```go
func (s *Store) report(ctx context.Context, table string) {
	logctx.From(ctx).WarnContext(ctx, "items left out", slog.String("table", table))
}
```

## Where the logger is put in

The logger goes into the context once, at the edge, never in the middle of a call chain.

- **A request.** The request middleware (`internal/relay/requestlog`) puts the request logger, with the attributes of
  the request (the request id among them), into the request context. Everything below a handler logs with it. Do not
  copy it into work that outlives the request.
- **A background process.** A component that starts its own work (a loop, a poller, a flush, a store read, a start-up or
  a shutdown) keeps the service logger it was built with (a constructor parameter or a `WithLogger` option), derives
  **one child** with `logctx.Component(logger, "<type>")`, and puts that child into the context of its own work with
  `logctx.With`. The child is never put in a request context, never handed to another component and never made the
  default logger.
- **The start-up wiring** (`cmd/relayproxy/relayapp`) puts the service logger, with no component, into the context of
  the run.
- A function that has a logger and no context (a constructor) takes the logger as a parameter: that is how a
  component gets the service logger.
- A context that is made fresh (`context.Background()`) has no logger and logs through `slog.Default()`: carry the logger
  over with `logctx.With`. `context.WithoutCancel` keeps it.

## Components

The `component` attribute names the kind of background process that wrote the line.

| Value | Component | Where the child is put in the context |
| --- | --- | --- |
| `exporter` | the exporter manager (`exporter`); its flush span has the same value in `semaphore.component` | every `Export` call |
| `flagsource` | the polling lane of the flag sources | the lane (the logger of the source) |
| `segments` | the segment version loop (`segmentruntime.RunVersions`) | the loop |
| `eventqueue` | the event accelerator | the loop |
| `configsync` | the flag source check that a request asks for (`configsync.Gate`) | the check |
| `retriever` | the retriever manager | every `Retrieve` call |
| `engine` | the flag runtime engine (`internal/relay/flagruntime`) | the reconcile loop (`Run`) |
| `dynamostore`, `mongostore`, `postgresstore` | the object stores | the read of a table, a collection or a table |
| `statedir` | the cache directory (`internal/statedir`) | the writer (`Run`) and the opening of the directory |
| `segmentsync` | the sync of a segment (`segmentadmin.SyncRound`) | the line of each round |

A request line carries the attributes of the request instead and no `component`.

### Trace and span IDs

Every line logged with a context that carries a span has `trace_id` and `span_id`; the handler of the service logger
(`pkgs/slogkit`) adds them from the context, so a log call passes the context (`InfoContext`, `LogAttrs(ctx, ...)`).
A line that already has them (the logger of a request) gets them once. A call with no context (`Info`) has none: use
the context form in background passes.

### The same words in the traces

The span of a background pass has `semaphore.component` (see [telemetry](telemetry.md)). Where a component has both, the
word is the same:

| Component | Log `component` | Span `semaphore.component` |
| --- | --- | --- |
| flag source polling lane | `flagsource` | `flagsource` |
| exporter flush | `exporter` | `exporter` |
| segment version check and snapshot refresh | `segments` | `segments` |
| event accelerator (SQS queue) | `eventqueue` | `eventqueue` |
| flag source check that a request asks for | `configsync` | `configsync` |
| retriever manager | `retriever` | none (no span) |
| flag runtime engine | `engine` | none |
| object stores (Dynamo, Mongo, Postgres) | `dynamostore`, `mongostore`, `postgresstore` | none (client spans only, under the span of the pass; none for Mongo for now) |
| cache directory | `statedir` | none |
| segment sync (`segmentadmin.SyncRound`) | `segmentsync` | none |

## Pools

Request data is never kept in a `sync.Pool`: a buffer, an evaluation context map or a list of member ids that is used
for one request is a local value that the garbage collector takes (the body dump, the response recorder of the metrics,
the buffer of a bulk evaluation, the maps of the targeting queries, the plan of a segment lookup). A pool keeps what it
was last given until a collection, and the extra allocations are accepted for the safety.

`internal/archtest` fails for a `sync.Pool` in non-test code outside `pkgs/slogkit`; there is no allow-list. The log
handler is the one exception: its buffer holds one bounded log line (at most 16 KiB), is taken and returned inside a
single call, and keeps nothing but the last log line until the next one overwrites it, which is already in the log.
