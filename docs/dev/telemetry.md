# Telemetry: instrumented clients and export

## Instrumented clients

Every outgoing client of the relay is built through its seam, and the seam gives it the OpenTelemetry providers. The providers are plain values, `tracing.Providers` of `pkgs/tracing` (a tracer provider, a meter provider and a propagator), that the startup wiring (`cmd/relayproxy/relayapp`) takes from the OpenTelemetry service and puts in `relaycore.Deps.Tracing`. Nothing is process-wide for them: a client built through a seam never reads the global provider (the Google Cloud exporters below are the exception). With OpenTelemetry off the value is zero, `Enabled()` is false, and a client is built without any instrumentation: nothing wraps it and no call costs anything.

| Family | Seam | Instrumentation (stock, with the options of the library) |
|---|---|---|
| `net/http` | `tracing.Providers.Transport` and `HTTPClient`, over `pkgs/httpclient` | `otelhttp.NewTransport`: client span and `traceparent` and `baggage` headers |
| S3, SQS, STS | `internal/connection` (`Factory`, `WithTracing`) | the tracing of the AWS SDK: `smithyoteltracing.Adapt(tracerProvider)` in the options of the client |
| Redis | `internal/relay/segmentstore/redisdial` | `redisotel.InstrumentTracing`, the statement is not recorded |
| Valkey | `internal/relay/segmentstore/valkeydial` | `valkeyotel.NewClient` |
| SQS, Kinesis, Redshift exporters | `internal/relay/events` (`Builder`), with `connection.Factory.SQSOptions`, `KinesisOptions` and `RedshiftOptions` | the same tracing of the AWS SDK, given as the option of the client; the exporter packages take `[]func(*Options)` and import no instrumentation |
| Google Cloud Storage and Azure Blob Storage flag stores | `gcsstore.Config.Tracing`, `azurestore.Config.Tracing` | `otelhttp` on the transport the store gives the client (`azblob` starts no span, so `azotel` would record nothing) |
| Redis flag store | `redisdial.NewClient` (the `redisotel` hook; the statement is not recorded, so no key or value is in a span) | one client span for each command |
| MongoDB flag store | `mongostore.Config.Tracing` | `otelmongo`, the stock monitor of the driver, with the command attribute off; the message of a failed command is replaced, so no span holds a filter, a document or the URI |
| PostgreSQL flag store | `postgresstore.Config.Tracing` | `otelpgx`, the stock tracer of the driver, wrapped so that a span holds no statement, no parameter, no user and no message of a failure (only its SQLSTATE); it makes spans below a recording span only, so a read is traced as a child of the poll pass |
| Kubernetes ConfigMap flag store | `configmapstore.Config.Tracing` | `otelhttp` as the `WrapTransport` of the client-go setting; the token is added outside it, so no span holds it |
| Azure exporter | `events.Builder` (`azureOptions`) | `otelhttp` on the transport, through `azblob.ClientOptions` |
| Google Cloud exporters (Storage, Pub/Sub, BigQuery) | the Google API transport | the library's own `otelhttp` and `otelgrpc` with the global providers that the relay installs |
| exporter flush | `countingExporter.Export` (`internal/relay/events`) | one root `exporter flush` span (`Providers.Background`): the parent of the calls of the flush |

The relay adds no span processor, sampler, propagator or exporter wrapper, and it rewrites no attribute except to remove secrets (the MongoDB and PostgreSQL rows above): what a library records is what the backend gets. Background work (a poll pass, the refresh of a segment set, a turn on the event queue, a flush) starts a root span with `Providers.Background`, so that the requests it makes are children and not loose spans. Work for a request uses the context of the request, so its calls are children of the server span.

**Rule: background passes start a root span through `tracing.Background`; never parent background work under a request.** `Background` makes a new trace even when the context carries a request span, names the span `<component> <operation>` (no key, URL or identifier in the name), and sets `semaphore.work=background` and `semaphore.component`. The server span of a request has `semaphore.work=request`. Work that a request causes gets a span link to the request (`trace.WithLinks`, a bounded number), never a parent. The one instrumentation scope of the relay is `tracing.ScopeName`. Trace and span IDs on log lines come from the handler of the service logger (`pkgs/slogkit`), from the context; the component words of the spans and of the log lines are one table in [logging](logging.md). A goroutine that outlives a request (the control plane check, `configsync.Gate`) is not started on the context of the request at all: the gate runs the checks in `Gate.Run`, started by the server on its run context, so no value of the request (its logger, its span, its identity) is reachable from a check. The claim of a round queues its check for `Run` in one step, so the check runs whatever becomes of the request that claimed it. `Run` stops when the servers have stopped (or when the run context of the relay ends, which is after them), so a request in flight during the drain still gets its check; a gate that is not running answers false at once. The check uses the logger of its component and starts a root span that links the requests.

**Rule: start spans from the injected providers, never from the global one.** A handler, a store or an exporter that starts a span takes the `tracing.Providers` of the server (`Providers.StartSpan` for a child of the request span, `Providers.Start` and `Providers.Background` for the rest) through an option or its config; with OpenTelemetry off the value is zero and the span records nothing. `internal/archtest` (`TestGlobalTracer_Repository`) fails for non-test code outside `pkgs/tracing` that calls `otel.GetTracerProvider` or `otel.Tracer`; there is no allow-list. `otel.SetTracerProvider`, which the install code calls so that third-party instrumentation finds the providers, is another call and is not restricted. A test gives the provider it records with to the code under test and sets no global.

`internal/archtest` (`TestClients_Repository`) fails when non-test code builds an HTTP client or transport, an AWS, Redis, Valkey, Google Cloud, Azure, Kafka, Pub/Sub, MongoDB, PostgreSQL or Kubernetes client outside its seam. The clients that have no seam yet are in the allow-list of that test, each with its reason (a client that is built by a library package for an embedding program, a client of the CLI, which runs no OpenTelemetry, or one left untraced by decision); the list only shrinks (an entry for a client that is gone fails too).

### Adding a client

1. Build the client in the package of its seam, and pass `tracing.Providers` to the function that builds it (a field of its config, or an argument). Use the instrumentation that the library offers or recommends, with its own options. Do not write a middleware, a wrapper around the spans or a propagator.
2. With `providers.Enabled()` false build the client exactly as before.
3. Start a root span with `providers.Background` for work that no request starts, and give its context to the calls.
4. Test it with the in-memory exporter (`tracetest.SpanRecorder`): the span, its kind, its parent, the error status of a failing call, the headers where the protocol has them, and that no attribute holds a credential. No test may change the global OpenTelemetry state.
5. Remove the entry of the client from the allow-list of `internal/archtest/repo_clients_test.go`, or add the seam to the rules there.

## OpenTelemetry export

Export is always asynchronous and non-blocking: spans go through the batch span processor (a full queue drops spans) and metrics through a periodic reader. A slow or dead collector costs dropped telemetry, never request latency, and OpenTelemetry stops last, after the core, and waits at most its own stop bound (3 seconds) for a final flush. `internal/archtest` fails for non-test code that references `sdktrace.WithSyncer`, `sdktrace.NewSimpleSpanProcessor` or `sdktrace.WithBlocking`; there is no allow-list.
