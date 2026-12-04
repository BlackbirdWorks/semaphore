# Logging

One rule: **a function that takes a context does not take a logger.** The logger is in the context, and the function
pulls it with `logctx.From(ctx)` (package `pkgs/logctx`). `internal/archtest` fails for a non-test function that takes
both a `context.Context` and a `*slog.Logger`.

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
| `exporter` | the exporter manager (`exporter`) | every `Export` call |
| `retriever` | the retriever manager | every `Retrieve` call |
| `engine` | the flag runtime engine (`internal/relay/flagruntime`) | the reconcile loop (`Run`) |
| `dynamostore`, `mongostore`, `postgresstore` | the object stores | the read of a table, a collection or a table |
| `statedir` | the cache directory (`internal/statedir`) | the writer (`Run`) and the opening of the directory |
| `segmentsync` | the sync of a segment (`segmentadmin.Sync`) | the line of each round |

A request line carries the attributes of the request instead and no `component`.

## Pools

Request and response bytes are never kept in a `sync.Pool`: a buffer that is used for one request is a local value that
the garbage collector takes (the body dump, the response recorder of the metrics, the buffer of a bulk evaluation).
