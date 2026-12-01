# Observability

## Overview

The Semaphore relay proxy provides built-in structured logging, OpenTelemetry tracing and metrics, and Prometheus/health monitoring endpoints.

## Logging

The relay proxy logs through Go's [`log/slog`](https://pkg.go.dev/log/slog) package with the `json` and `logfmt` formats.

By default, it logs to stdout in `json` format at `info` level. Configure this in the [bootstrap file](bootstrap-config.md#observability):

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

OpenTelemetry is **off by default**. This is the one deliberate difference from the OpenTelemetry SDK, which exports to `localhost` when nothing is set. It starts when you give it a destination, in the [bootstrap file](bootstrap-config.md#observability) or with the standard `OTEL_*` variables:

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

See the [OpenTelemetry SDK environment variables docs](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/) for the options. The OpenTelemetry [example](https://github.com/BlackbirdWorks/semaphore/tree/main/cmd/relayproxy/testdata/opentelemetry) runs Jaeger locally.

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

Protocol, endpoint, and headers use standard `OTEL_EXPORTER_OTLP_*` environment variables, with the SDK's default export interval.

- Set `OTEL_METRICS_EXPORTER=none` for trace-only backends.
- Export failures are logged and never block requests. When OpenTelemetry is unconfigured, nothing is initialized.
- This does not change the Prometheus [`/metrics`](#metrics) endpoint.

### Is it running?

- The start writes one `INFO` line, always (the signals are keys such as `traces.exporter`):

```json
{"level":"info","ts":1796139465.312006,"caller":"api/server_lifecycle.go:63","msg":"OpenTelemetry","enabled":true,"service_name":"semaphore","service_name_source":"default","propagators":["baggage","traceparent","tracestate"],"traces.exporter":"otlp","traces.protocol":"http/protobuf","traces.endpoint":"collector:4318","traces.source":"environment","traces.sampler":"parentbased_always_on","traces.sampler_source":"default","metrics":"off"}
```

  Each `*_source` is `bootstrap`, `environment` or `default`. `sampler` is the sampler that runs: an unknown `OTEL_TRACES_SAMPLER` falls back to `parentbased_always_on` (the SDK default) and `traces.sampler_configured` then shows what was written. When it is off the line says `"enabled":false` and the `reason`. The endpoint is the host and port only, never a path, query, header or credential.
- `GET /info` (on the `ops` listener) has the same facts in `openTelemetry`.
- At the `debug` level the logs of the SDK itself (exporter created, spans exported, batch dropped) go to the log of the relay; at the other levels they are silent.
- Export is always asynchronous and non-blocking (a batch processor and a periodic reader): a slow or dead collector costs dropped telemetry, never request latency.
- At shutdown the relay flushes the spans and metrics for at most 3 seconds. A collector that does not answer costs one `warn` line and the lost data, never a longer or failed shutdown.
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

All relay proxy series use the `semaphore_` prefix. To also emit series under the legacy `gofeatureflag_` prefix while migrating dashboards and alerts, set [`observability.metrics.legacyNames`](bootstrap-config.md).

### HTTP request metrics

`semaphore_requests_total`, `semaphore_request_duration_seconds`, `semaphore_request_size_bytes` and `semaphore_response_size_bytes` carry the labels `code`, `method`, `host` and `url`.

- `url` is the route pattern (`/ofrep/v1/evaluate/flags/:flagKey`). A path that no route serves has no pattern.
- The label values are bounded: `method` is a standard method or `other`, and `host` and the `url` of an unrouted path
  keep at most 64 values each. Only a served request (status below 400) takes a new value, so a flood of refused
  requests cannot fill them; a refused request with an unknown value shows as `other`.
- A wrong API key is logged at `debug` only.
  - Count them with `semaphore_requests_total{code="401"}` and alert on its rate, for example `sum(rate(semaphore_requests_total{code="401"}[5m]))`.
  - A rise is a wrong key in a client, or a flood (see [wrong keys and floods](security.md#wrong-keys-and-floods)).
  - `403` and `5xx` are still logged as before.

The metrics of the configuration (generations, reloads, rejected flags, objects by state), the reload log line and the probes are on the [probes page](probes.md#metrics).

---

## Define the ops listener

`/health`, `/info`, `/metrics` and the probes are served by the `ops` listener only. Give the relay one, on a separate port from the main API:

```yaml
version: 2
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: ":1032", role: ops}
```

> [!NOTE]
> Without an `ops` listener the relay serves no monitoring endpoint at all: they answer `404` on the `api` listener, and
> the start log says so.
