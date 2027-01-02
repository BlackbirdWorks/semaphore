# Observability

## Overview

The Semaphore relay proxy provides built-in structured logging, OpenTelemetry tracing and metrics, and Prometheus/health monitoring endpoints.

## Logging

The relay proxy logs through Go's [`log/slog`](https://pkg.go.dev/log/slog) package with the `json` and `logfmt` formats.

By default, it logs to stdout in `json` format at `info` level. Configure this in the [bootstrap file](../relay-proxy/bootstrap-config.md#observability):

```yaml
observability:
  logging:
    level: error
    format: json
```

| Key | Type | Default | Allowed |
|---|---|---|---|
| `observability.logging.level` | string | `info` | `debug`, `info`, `warn`, `error` |
| `observability.logging.format` | string | `json` | `json` (JSON lines) or `text` (`key=value` logfmt lines) |

The flags `--log-level` and `--log-format`, and the variables `SEMAPHORE_LOG_LEVEL` and `SEMAPHORE_LOG_FORMAT`, override the file.

### Log output

- **`json` records**: single line with `level` (`debug`, `info`, `warn`, `error`, or `fatal`), `ts` (decimal seconds since epoch), `caller` (`directory/file.go:line`), `msg`, and record attributes.
- **`text` records (logfmt)**: `ts=... level=... caller=... msg=... key=value` (durations in seconds; values with spaces, `=`, or `"` are quoted).
- **Request attributes**: access logs, handler errors, and recovered panics include `method` (inside `request` on access logs), `request_id` (from `X-Request-ID` when present), `flagset` (after API key resolution on endpoints that look it up), and `trace_id` / `span_id` when [tracing](#tracing) is enabled.
- **Redaction**: configuration logs redact secrets, replacing API keys, tokens, and connection strings with `[REDACTED]`.

## Tracing

OpenTelemetry is **off by default**. This is the one deliberate difference from the OpenTelemetry SDK, which exports to `localhost` when nothing is set. It starts when you give it a destination, in the [bootstrap file](../relay-proxy/bootstrap-config.md#observability) or with the standard `OTEL_*` variables:

```yaml
observability:
  tracing:
    otlpEndpoint: "localhost:4317"
    serviceName: semaphore
    sampler: parentbased_traceidratio
```

```shell
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
```

Precedence: a value set in the bootstrap file wins, then the `OTEL_*` variable, then the default. With neither a file key nor a variable, OpenTelemetry is off.

- **Endpoint**: `observability.tracing.otlpEndpoint`, then `OTEL_EXPORTER_OTLP_ENDPOINT` (a signal endpoint variable is ignored when the file sets one).
- **Service name**: `observability.tracing.serviceName`, then `OTEL_SERVICE_NAME`, then `service.name` of `OTEL_RESOURCE_ATTRIBUTES`, then `semaphore`.
- **Sampler**: `observability.tracing.sampler`, then `OTEL_TRACES_SAMPLER` (with `OTEL_TRACES_SAMPLER_ARG`), then `parentbased_always_on`.
- Why: the file has no default for the service name and the sampler. A default would always beat the variables, and `parentbased_always_off` would drop every trace of a relay that is set up with variables only.

See the [OpenTelemetry SDK environment variables docs](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/) for the options. The OpenTelemetry [example](https://github.com/BlackbirdWorks/semaphore/tree/main/internal/relay/testdata/opentelemetry) runs Jaeger locally.

### What is traced

With tracing on, the relay records a span for each call it makes to serve flags, and passes the trace on:

- **A request to the relay** is a server span. A caller is untrusted by default: its `traceparent` is a span link of a new trace (the span has no parent), its `tracestate` and `baggage` are dropped, and `client.address` is the connection peer. With `observability.tracing.trustedCaller: true` (a gateway or mesh that you control sets the headers) the span joins the caller's trace, the `baggage` is taken, and the client is the right-most `X-Forwarded-For` entry. The calls the request causes are its children: for example the lookup in a Redis or Valkey segment store, with one client span for each command.
- **Background work** has a trace of its own, so its calls are never loose spans: each poll of the flag sources (`flagsource poll`, with the list and read requests to S3 or to an HTTP source under it), the refresh of the segment sets (`segments snapshot refresh` and `segments version check`), and each turn of the event accelerator on its SQS queue (`eventqueue receive`, with the receive and the delete request under it, also when the long poll brings nothing). See "Requests and background work" below.
- **HTTP sources** are traced with the standard OpenTelemetry HTTP client instrumentation, and the request carries the headers of the propagator that `OTEL_PROPAGATORS` selects: `traceparent` and `baggage` by default. The span attribute `url.full` holds the scheme, the host and the path of the request: the query string (a pre-signed S3 or Azure SAS signature, a `private_token`) and the user info are never recorded, and neither is the URL in the status of a failed call. Traces exported by an older version may hold such URLs: signed URLs expire, and a long-lived token that was in a query should be rotated.
- **S3 and SQS** are traced by the AWS SDK itself: one client span for each operation (`S3.GetObject`, `SQS.ReceiveMessage`), with the attempts of a retry and the HTTP call below it. The SDK does not add trace headers to its requests.
- **Redis and Valkey** use the standard instrumentation of their clients. The commands are traced by name; the arguments (the members of a set, the keys and the values of a flag source) are not recorded. A Redis flag source has one client span for each command (`get`, `scan`), a child of the span of the poll.
- **Exporters** have one span for each flush (`exporter flush`, with the name and the kind of the exporter and the number of events, an error status when the flush fails), and the calls of the flush are its children. The SQS, Kinesis and Redshift exporters use the tracing of the AWS SDK (one client span for each operation, like S3). The Google Cloud Storage, Pub/Sub and BigQuery exporters get their client spans from the Google client libraries' own OpenTelemetry support, which uses the global tracer provider (the relay passes no tracing option to them): Cloud Storage and BigQuery make one client span `POST` (HTTP client instrumentation) and one internal span of the library (`cloud.google.com/go/storage.Object.Writer`, `cloud.google.com/go/bigquery.Inserter.Put`, BigQuery also `bigquery.tabledata.insertAll`), Pub/Sub makes one client span `google.pubsub.v1.Publisher/Publish` (gRPC client instrumentation). This was checked by recording the spans of one export to a local fake endpoint; it was not checked against the real services. The Azure Blob Storage exporter uses the standard HTTP client instrumentation, and its requests carry the `traceparent` header (the Azure SDK has no tracing for its blob client). The Kafka exporter makes one producer span `send <topic>` for each send (a child of the flush span, with the `messaging.*` attributes) and puts the W3C trace context, never baggage, in the headers of the messages (not for a producer set to a Kafka version before 0.11, which has no message headers). The webhook exporter and the notifiers are traced with the scheme and the host only (see below).
- **MongoDB sources** have no command spans for now: the MongoDB driver v2 has no released stock OpenTelemetry instrumentation yet (the spans of the poll itself are there). **PostgreSQL sources** are traced with the stock PostgreSQL driver instrumentation (`otelpgx`): one span for each connection and each statement (`SELECT`), below the span of the poll, with the server address and the database, and no statement, parameter, row, user or URI. **Google Cloud Storage, Azure Blob Storage, HTTP, GitHub, GitLab, Bitbucket and Kubernetes ConfigMap sources** are traced with the standard HTTP client instrumentation, and their requests carry the headers of the propagator that `OTEL_PROPAGATORS` selects: `traceparent` and `baggage` by default.

### Requests and background work

A trace is either a request or one pass of the relay's own work, never both.

- A request is one trace: the server span and what it calls.
- A background pass (one poll, one flush, one segment refresh, one queue turn) is a trace of its own: a root span, with its calls under it.
- A request that asks for work (a forced refresh) is not the parent of that work. The poll that answers it has a span link to the span of the request, at most 8 links.
- A batch of events that was flushed has no link to the requests that made them.

Filter on one attribute, set on the root span of both kinds:

| Attribute | Values |
|---|---|
| `semaphore.work` | `request` (the server span), `background` (the root span of a pass) |
| `semaphore.component` | on background roots: `flagsource`, `exporter`, `segments`, `eventqueue`, `configsync` |
| `semaphore.flagsource.prefixes` | the configured prefix or key of each flag source, never a query string |

Example filters, in the words of any backend:

- Only real requests: `semaphore.work = "request"`.
- Only the relay's own work: `semaphore.work = "background"`.
- The polls of the flag sources: `name = "flagsource poll"` or `semaphore.component = "flagsource"`.
- Failed flushes: `name = "exporter flush" and status = error`.

The log lines of a pass carry its `trace_id` and `span_id`, as the lines of a request do.

How many background traces with the defaults:

- `flagsource poll`: one for each source each minute.
- `exporter flush`: one for each flush of an exporter (every minute, sooner when a batch is full).
- `segments version check`: one for each version interval of a binding (5 seconds by default), when the set has a version key.
- `segments snapshot refresh`: one for each snapshot interval of a binding (the shortest interval its segments set, 5 seconds by default).
- A snapshot binding that has not loaded yet retries about once a second: up to 60 roots a minute until it loads.
- `eventqueue receive`: one for each long poll turn of the event accelerator.

Sampling does not tell the two apart. `parentbased_traceidratio` samples requests and background roots alike. To keep requests and drop (or sample apart) the background work, filter or sample in the collector on `semaphore.work`. The relay has no setting of its own for it.

A shutdown is not an error: a poll, a flush or a refresh that is cut because the relay stops has no error status (this includes the Kafka `send` span). A flush or a send that is cut because its deadline passed is a failure and has one, also while the relay keeps running.

How many spans, and what happens to them:

- Each S3 request is about 11 spans (the operation, its attempt and the HTTP call below it, and the SDK's internal steps), and the poll is one more.
- A poll pass with nothing changed asks for the flag set folder and, for the flag files, the folder they are in (a listing) or each file alone (a `HEAD`). Measured on the S3 emulator:

| Steady-state pass | Requests | Spans |
|---|---|---|
| 1 flag file | 2 | 23 |
| 10 flag files in one folder | 2 | 23 |
| 10 flag files, each in a folder of its own | 11 | 122 |

- Export is asynchronous: the spans wait in the queue of the batch processor, and a full queue drops spans. It never blocks the relay.
- The standard variables keep the volume in check: `OTEL_BSP_MAX_QUEUE_SIZE` (default 2048) and `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` for the queue, `OTEL_TRACES_SAMPLER` with `OTEL_TRACES_SAMPLER_ARG` (for example `parentbased_traceidratio` and `0.1`) to keep a share of the traces.

Baggage is passed on to the HTTP calls and nothing more: it never reaches the evaluation of a flag, and it is not copied onto the spans. A cancelled call is recorded as an error span, as the libraries record it. An HTTP span holds the URL of the request as it is, query string included: the relay puts no credential in a URL (the headers carry them, and no header is recorded).

To see the traces of the sources and the stores, turn tracing on as above, for example:

```yaml
observability:
  tracing:
    otlpEndpoint: "collector:4317"
    sampler: parentbased_traceidratio   # with OTEL_TRACES_SAMPLER_ARG=0.1 for a tenth of the traces
```

What is not traced, and why. These are decisions, not work still to do:

| Client | Reason |
|---|---|
| Webhook exporter, webhook, Slack, Discord and Microsoft Teams notifiers | Traced with the scheme and the host only: the URL path of these kinds is the secret (Slack and Discord put the token in it), so `url.full` has no path and no query, and their errors are reduced the same way. The span stays in the relay: no trace context or baggage header (`traceparent`, `tracestate`, `baggage`) is sent to the receiver. See [URLs in logs, errors and traces](../relay-proxy/security.md#urls-in-logs-errors-and-traces). |
| HTTP retriever | Left untraced on purpose: the retriever URL can carry a token in its query, and a retriever is built by the program that embeds it, which passes its own client. |
| Google Cloud Storage, Pub/Sub and BigQuery exporters | Left as they are: the Google client libraries instrument their own calls through the global providers that the relay installs, so they are traced when OpenTelemetry is on (spans recorded once with a throwaway test against a local fake endpoint, see above). The relay adds nothing and has no test for them (a test needs process-wide state). |
| Retrievers of the embedded engine | The relay builds none. A program that embeds the engine passes the retriever a client it instrumented (`SetHTTPClient`, `AwsConfig` and `S3ClientOptions`, ...). The CLI does not run OpenTelemetry. |

### Standard OpenTelemetry variables

| Variable | Honoured | Note |
|---|---|---|
| `OTEL_SDK_DISABLED` | yes | `true` turns everything off |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | yes | the endpoint of a signal is used as given; with `http/protobuf` the general one gets `/v1/traces` and `/v1/metrics` appended; any of them alone switches the signal on; `observability.tracing.otlpEndpoint` wins over all of them |
| `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` | yes | `otlp`, `console` switch the signal on; `none` switches it off |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | yes | used when `observability.tracing.sampler` is not set; `jaeger_remote` is built by the relay |
| `OTEL_PROPAGATORS` | yes | read by the official `autoprop` package; default `tracecontext,baggage`; `b3`, `jaeger`, `ot` work |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | yes | used when `observability.tracing.serviceName` is not set; `OTEL_SERVICE_NAME` wins over `service.name` of the attributes; the other attributes are always added |
| `OTEL_EXPORTER_OTLP_PROTOCOL`, `_HEADERS`, `_TIMEOUT`, `_COMPRESSION`, the TLS variables | yes | read by the SDK exporters (`autoexport`); with no protocol the default is `http/protobuf` |
| `OTEL_BSP_*`, `OTEL_METRIC_EXPORT_INTERVAL` | yes | read by the SDK |

Beside them the bootstrap file has `observability.tracing.otlpEndpoint`, `serviceName` and `sampler`; a key that is set in the file wins over the variable. They are read at start: a change needs a restart.

> [!WARNING]
> OpenTelemetry metrics use the same OTLP endpoint as traces. Trace-only backends (such as Jaeger) return `404` for metrics, causing an `OTel error` log once per export interval (60s by default) without affecting requests. Set `OTEL_METRICS_EXPORTER=none` to disable metrics export, or send telemetry to a collector that supports both.

### OpenTelemetry metrics

When OpenTelemetry is configured (an OTLP endpoint is set and `OTEL_SDK_DISABLED` is not `true`), the relay proxy also exports OpenTelemetry **metrics** to the same endpoint under service name `semaphore`:

- **Go runtime metrics**: `go.memory.used`, `go.memory.allocated`, `go.goroutine.count`, `go.processor.limit`, `go.schedule.duration`, `go.config.gogc`, etc.
- **HTTP server metrics**: `http.server.request.duration`, etc., with the `http.route` attribute.
- **Client metrics** of the calls the relay makes, from the libraries that trace them (the table below).

Protocol, endpoint, and headers use standard `OTEL_EXPORTER_OTLP_*` environment variables, with the SDK's default export interval.

- Set `OTEL_METRICS_EXPORTER=none` for trace-only backends.
- Export failures are logged and never block requests. When OpenTelemetry is unconfigured, nothing is initialized.
- This does not change the Prometheus [`/metrics`](#metrics) endpoint.

The client metrics are emitted by the libraries, with their own names and attributes, and only when OpenTelemetry metrics are on:

| Metric | Library | When |
|---|---|---|
| `http.client.request.duration` (s) | `otelhttp` | each request to an HTTP flag source |
| `http.client.request.body.size` (By) | `otelhttp` | each request to an HTTP flag source |
| `valkey_command_duration_seconds` (s) | `valkeyotel` | each command sent to a Valkey segment store |
| `valkey_command_errors` | `valkeyotel` | each command that failed |
| `valkey_dial_attempt`, `valkey_dial_success` | `valkeyotel` | each connection attempt to a Valkey store |
| `valkey_dial_conns` | `valkeyotel` | the open connections to a Valkey store (up and down counter) |
| `valkey_dial_latency` (s) | `valkeyotel` | the time of each connection attempt |
| `valkey_do_cache_hits`, `valkey_do_cache_miss` | `valkeyotel` | only for client-side caching, which the relay does not use: no point is recorded |

- Redis (`redisotel`) and S3 and SQS (the AWS SDK) record spans only: they emit no metric.
- These are OpenTelemetry metrics, sent to the OTLP endpoint. They are not on the Prometheus `/metrics` endpoint, and no existing metric changed its name.

### Is it running?

- The start writes one `INFO` line, always (the signals are keys such as `traces.exporter`):

```json
{"level":"info","ts":1796139465.312006,"caller":"api/server_lifecycle.go:63","msg":"OpenTelemetry","enabled":true,"service_name":"semaphore","service_name_source":"default","propagators":["baggage","traceparent","tracestate"],"traces.exporter":"otlp","traces.protocol":"http/protobuf","traces.endpoint":"collector:4318","traces.source":"environment","traces.sampler":"parentbased_always_on","traces.sampler_source":"default","metrics":"off"}
```

  Each `*_source` is `bootstrap`, `environment` or `default`. `sampler` is the sampler that runs: an unknown `OTEL_TRACES_SAMPLER` falls back to `parentbased_always_on` (the SDK default) and `traces.sampler_configured` then shows what was written. When it is off the line says `"enabled":false` and the `reason`. The endpoint is the host and port only, never a path, query, header or credential.
- `GET /info` (on the `ops` listener) has the same facts in `openTelemetry`.
- At the `debug` level the logs of the SDK itself (exporter created, spans exported, batch dropped) go to the log of the relay; at the other levels they are silent.
- Export is always asynchronous and non-blocking (a batch processor and a periodic reader): a slow or dead collector costs dropped telemetry, never request latency.
- At shutdown OpenTelemetry stops last, after the servers have drained and the core has stopped, so that the spans of the whole shutdown are sent. It has 3 seconds of its own, not taken from `server.shutdown.timeout`. A collector that does not answer costs one `warn` line, the spans and metrics not yet sent, and at most those 3 seconds more: the longest shutdown is the drain delay plus the timeout plus 3 seconds.
- A failing collector gives an `OTel error` line at `error` level for each failed export, one per export attempt: the batch processor exports in batches, so the rate is about one line per batch or per metric interval, not one per span.

---

## Monitoring

### `/health`

`GET /health` reports whether the relay proxy is ready to serve traffic (useful for load balancer readiness checks).

### `/info`

`GET /info` returns the current state of the relay proxy, with `openTelemetry`: whether OpenTelemetry is on, and per signal the exporter, the protocol and the host and port of the endpoint.

### `/metrics`

`GET /metrics` exposes relay proxy metrics in Prometheus format.

> [!NOTE]
> The relay proxy supports [Prometheus native histograms](https://prometheus.io/docs/specs/native_histograms/) for higher-precision latency percentiles when scraped with Prometheus (especially over protobuf), while preserving classic histogram buckets for backward compatibility.

All relay proxy series use the `semaphore_` prefix. To also emit series under the legacy `gofeatureflag_` prefix while migrating dashboards and alerts, set [`observability.metrics.legacyNames`](../relay-proxy/bootstrap-config.md).

### HTTP request metrics

`semaphore_requests_total`, `semaphore_request_duration_seconds`, `semaphore_request_size_bytes` and `semaphore_response_size_bytes` carry the labels `code`, `method`, `host` and `url`.

- `url` is the route pattern (`/ofrep/v1/evaluate/flags/:flagKey`). A request that no route serves (a path that does not exist, a CORS preflight, a `CONNECT`) has the one value `unmatched`, whatever its path, so a client cannot make new series by choosing paths.
- The label values are bounded: `method` is one of the nine standard methods or `other`, and `code` is a status from 100 to 999 (any other number is `other`).
- `host` is folded before it is counted (lower case, one trailing dot dropped, the port kept: `Example.COM.` and `example.com` are one host). The first 64 distinct hosts of served requests (status below 400) each take a value, and any other host shows as `other`; a host over 256 bytes is `other` at once. On a relay that is open to the internet, a client can fill the 64 values before your real host names arrive, so read the host label as a hint, not as a list of your names.
- A request that ends with a panic after its answer had started is counted with the status that was sent. A panic after a websocket upgrade is not counted (no status was sent), and its access record has the status `0`.
- The response size is the bytes of the body that were sent: `0` for a `HEAD` request, a `204` and a `304`.
- A wrong API key is logged at `debug` only.
  - Count them with `semaphore_requests_total{code="401"}` and alert on its rate, for example `sum(rate(semaphore_requests_total{code="401"}[5m]))`.
  - A rise is a wrong key in a client, or a flood (see [wrong keys and floods](../relay-proxy/security.md#wrong-keys-and-floods)).
  - `403` and `5xx` are still logged as before, except for the refused CORS preflight on the main port, below.
- A CORS preflight that the main port refuses (`403`, before any API key is checked) is logged at `debug` only.

The metrics of the configuration (generations, reloads, rejected flags, objects by state), the reload log line and the probes are on the [probes page](probes.md#metrics).

---

## Define the ops listener

`/info` and `/metrics` are served by the `ops` listener only (`/health` and the probes are on the main listener too). Give the relay one, on a separate port from the main API:

```yaml
version: 2
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: ":1032", role: ops}
```

> [!NOTE]
> Without an `ops` listener the relay serves no `/info` or `/metrics`: they answer `404` on the `api` listener, and
> the start log says so. `/health` and the probes are served by the `api` listener anyway.
