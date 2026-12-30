# Tracing

The relay can send OpenTelemetry traces to any OTLP collector. Tracing is off until you give it an endpoint.

```yaml
version: 2
observability:
  tracing:
    otlpEndpoint: "http://localhost:4318"
    serviceName: semaphore
    sampler: parentbased_traceidratio
```

You can set the same with the standard variables, for example `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318`.
The default exporter sends HTTP/protobuf (port 4318). For gRPC set `OTEL_EXPORTER_OTLP_PROTOCOL=grpc` and port 4317.
The ratio of the `*traceidratio` samplers is not a key of the file: set it with `OTEL_TRACES_SAMPLER_ARG`, for example
`OTEL_TRACES_SAMPLER_ARG=0.1` to keep one trace in ten.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `otlpEndpoint` | string | none | An `http` or `https` URL (the default exporter needs the URL form), with no user name or password. Left out: `OTEL_EXPORTER_OTLP_ENDPOINT` |
| `serviceName` | string | none | Left out: `OTEL_SERVICE_NAME`, then `service.name` of `OTEL_RESOURCE_ATTRIBUTES`, then `semaphore`, see [service name](#service-name-and-resource-attributes) |
| `sampler` | string | none | `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio`. Left out: `OTEL_TRACES_SAMPLER`, then `parentbased_always_on` |
| `trustedCaller` | boolean | `false` | `true` only when a gateway or mesh that you control sets the trace headers and `X-Forwarded-For` and the relay is reachable through it only: the spans then join the caller's trace (`traceparent` is the parent, `tracestate` and `baggage` are taken) and the client address is the right-most `X-Forwarded-For` entry. Off: the `traceparent` of a request is a span link of a new trace, `tracestate` and `baggage` are dropped, and the client address is the connection peer |
| `skipPaths` | list of strings | none | Request paths that start no trace, see [skip paths](#skip-paths) |
| `spanAttributes.requestHeaders` | list of strings | none | Request headers to put on evaluation spans as `http.request.header.<lowercase name>` |
| `spanAttributes.flagMetadata` | list of strings | none | Flag metadata keys to put on single evaluation spans as `flagEvaluation.metadata.<key>` |
| `spanAttributes.refusedHeaders` | list of strings | none | More header names that may never be put on a span |

A key in the file wins over its variable. The tracing keys apply at start. A `SIGHUP` does not change them.

## What you see

- Each request is a server span with the attribute `semaphore.work` set to `request`. Send `traceparent` and `baggage`
  headers and the span links to your trace; it joins it (parent, `baggage`) only with `trustedCaller: true`.
- The calls a request makes are child spans. The handlers start these spans themselves: `flagEvaluation`,
  `AllFlagsState`, `flagConfiguration`, `collectEventData`, `validateFlags`, `retrieverRefresh` and `getManifest`.
- Background work has its own root trace, never a child of a request: one pass of a poll, a flush, a segment check.
  The root span has `semaphore.work` set to `background` and `semaphore.component` set to the part that does the
  work, and its name is `<component> <operation>`. Filter on `semaphore.work` to split request traces from the rest.
  Work that a request causes carries a span link to the request.
- Evaluation spans of a single flag (sampled like any span) record the flag name, variant and reason. The evaluated
  value is never recorded.

### Background spans

| `semaphore.component` | Span names |
|---|---|
| `flagsource` | `flagsource poll`, `flagsource kubernetes watch`, `flagsource mongodb watch` |
| `exporter` | `exporter flush`, `exporter usage open`; the DynamoDB exporter also `exporter rollup`, `exporter retry` and `exporter close` |
| `segments` | `segments accelerator check`, `segments store check`, `segments snapshot refresh`, `segments version check`, `segments hold refresh`, `segments transaction recheck`, `segments reconnect` |
| `eventqueue` | `eventqueue receive` |
| `configsync` | `configsync check` |
| `schedule` | `schedule tick` (one span for each tick that made a scheduled step take effect, with the attribute `semaphore.schedule.flagsets`, the number of flag sets it changed) |

### Calls to other services

Each client below records a client span for each call. Statements, query arguments and flag content are not on the
spans. A URL on a span has no user name, query or fragment; for webhook URLs it is the scheme and host only.

| Client | What records the spans |
|---|---|
| AWS connections (S3, SQS, DynamoDB, Kinesis, Redshift, STS) | the tracing of the AWS SDK |
| DAX | one client span for each call |
| HTTP, GitHub, GitLab, Bitbucket, Google Cloud Storage and Azure sources; webhook exporter and notifiers; Azure exporter | `otelhttp` on the HTTP transport |
| Kubernetes ConfigMap source | `otelhttp` on the client transport |
| Redis and Valkey (segment stores and usage exporters) | the Redis and Valkey tracing hooks of the clients |
| PostgreSQL source and exporter | `otelpgx`, below the span of the pass or the flush; no statement, parameter, user or error message |
| Google Cloud exporters (Storage, Pub/Sub, BigQuery) | the Google library, with the global providers the relay installs |
| Kafka exporter | the exporter itself (the Kafka client has no OpenTelemetry instrumentation): one `send <topic>` producer span for each send, a child of the `exporter flush` span, with the `messaging.*` attributes (system, destination name, operation, batch message count) and the topic from the configuration only |

These calls have no client span: the calls to MongoDB (a MongoDB source still has the `flagsource poll` and
`flagsource mongodb watch` spans of its passes), and the calls of the MongoDB exporter (its flush still has an
`exporter flush` span).

The Kafka exporter puts the W3C trace context (`traceparent`, and `tracestate` when there is one) in the headers of every
message it sends, so that a consumer can continue the trace. Baggage is never put in a message: a message stays in the
topic for every consumer. A producer set to a Kafka version before 0.11 has no message headers: it gets the span and no
header. With tracing off there is no span and no header. A send that is cut because the relay stops is not an error
span.

## Reading the traces

One evaluation request is one trace. Checked against the relay binary with a Collector (debug exporter), an S3 flag
source and a Valkey lookup segment:

```text
POST /ofrep/v1/evaluate/flags/{flagKey}      (server span, semaphore.work=request)
  flagEvaluation                              (the evaluation; bulk requests: AllFlagsState)
    segmentLookups                            (only when the flag uses a segment)
      MULTI SMISMEMBER EXEC                   (client span of the store, only when the store was asked)
```

- Whether the store was asked is on the `flagEvaluation` span: `semaphore.segment.cache_hits` (answered from the
  cache), `semaphore.segment.store_lookups`, `semaphore.segment.coalesced` (joined a call that was open already),
  `semaphore.segment.store_calls` (calls that
  this evaluation started to the store, a refused one included: each reaching the store has a client span) and
  `semaphore.segment.error_class` when the call failed. A request that started no call has `store_calls` 0 and no
  client span: read `cache_hits` and `coalesced` to tell a cache answer from a joined call. A store that could not be reached has one client span (`valkey lookup`, status Error, attribute
  `error.type` with the class) so the failure is in the trace.
- A request with a wrong key (401) or a body the relay cannot read (400) is refused before an evaluation runs: its trace
  is the server span alone.
- A poll, a flush and a segment check are separate traces by design, each with its own
  root span (`flagsource poll`, `exporter flush`, `segments store check`, `segments version check`,
  `segments hold refresh`, and the client spans of the stores they use). Filter on `semaphore.work` to tell them apart
  from requests. They arrive every poll interval or flush interval, which is why a quiet relay still shows traces.
- The result of the start-up connection check is a log line and a metric. Only the Kafka check of an exporter has a
  span of its own, `exporter kafka connect`.
  - The calls of other checks can still record client spans, for example the AWS calls of the `s3`, `sqs` and
    `dynamodb` exporter checks. They are root spans of their own, not under a request.
- The trace of a caller continues in the relay only with `observability.tracing.trustedCaller: true`. Without it the
  `traceparent` of a request is a span link of a new trace: the trace of your gateway then has no relay spans under it,
  and the relay's trace has a link back. If you look for the relay's spans under the span of your gateway, set
  `trustedCaller: true` when the gateway is a proxy you control.

## Skip paths

A load balancer that checks `/` every few seconds gets a `404` from the relay, and every check makes a trace that says
nothing. List the paths that start no trace:

<!-- full-example -->
```yaml
version: 2
connections:
  control: {type: file, path: /srv/control}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
observability:
  tracing:
    otlpEndpoint: "http://localhost:4318"
    skipPaths:
      - /
      - /favicon.ico
      - /internal/*
```

- An entry is an exact path: `/` matches only `/`, not `/v1/allflags`. An entry that ends in `*` matches every path
  that starts with the text before it, `/internal/*` for example. Nothing more elaborate is read.
- Each entry starts with `/`. A file with another entry does not start.
- The list applies to the main and the ops listener. A request for a listed path has no span, and nothing below it makes
  one. It stays out of the trace even when `trustedCaller` is `true` and the caller sends a `traceparent`.
- The entry `/*` is accepted and starts no trace for any request: it is what the entry says.
- The match is on the cleaned request path, without the query string. It is case sensitive. An encoded slash (`%2F`)
  is not decoded for the match. A prefix entry `/a/*` does not match `/a` itself: list `/a` as well.
- Only traces change. The access log lines and the request metrics of these paths are the same as before.
- The default is an empty list. The keys apply at start.

## Span attributes

Put chosen request headers and flag metadata on the spans.

```yaml
version: 2
observability:
  tracing:
    otlpEndpoint: "http://localhost:4318"
    spanAttributes:
      requestHeaders: [x-tenant, x-request-id]
      flagMetadata: [owner]
```

- Header names are written without wildcards and must be valid HTTP header names.
- These headers are always refused: `authorization`, `cookie`, `proxy-authorization`, `set-cookie`,
  `x-access-token`, `x-amz-security-token`, `x-amzn-oidc-data`, `x-api-key`, `x-auth-token`, `x-csrf-token`,
  `x-forwarded-authorization`, `x-goog-iam-authorization-token`, `x-jwt-assertion`, `x-original-authorization`,
  `x-vault-token` and `x-xsrf-token`. Any case matches. In `requestHeaders` the start fails and the error names the
  entry.
- Add your own refused names with `refusedHeaders`. A name in both `requestHeaders` and `refusedHeaders` is an error.
- Flag metadata values must be strings, booleans or numbers. A value is cut at 256 bytes, and a header at 8 values.

```yaml
version: 2
observability:
  tracing:
    otlpEndpoint: "http://localhost:4318"
    spanAttributes:
      requestHeaders: [x-tenant]
      refusedHeaders: [x-internal-session]
```

A flag can add its own lists with `spanAttributes` in the flag file. This is a relay setting, not part of the flag as a
client sees it:

- It is not in the flag configuration the relay serves. A change to it alone changes no ETag and no flag hash, and is
  not a change in the diff that the streams send.
- A scheduled rollout step cannot set it: the flag is invalid.
- A flag that asks for a refused header is invalid. A flag that is not valid is not served and, as for any invalid
  flag, the relay keeps the last good version of the file.

A single evaluation over OFREP of a flag that is not found carries the request
headers of the bootstrap `requestHeaders` on its span. It has no flag metadata and none of the flag's own entries.

## Service name and resource attributes

Every span carries the resource of the relay: `service.name`, `service.version` (the version of the relay),
the host, the operating system, the process, the container (when there is one) and the OpenTelemetry SDK. The service
name is the first of these that is set:

1. `observability.tracing.serviceName` in the bootstrap file.
2. `OTEL_SERVICE_NAME`.
3. `service.name` in `OTEL_RESOURCE_ATTRIBUTES`.
4. `semaphore`.

Add your own attributes with the standard variable, for example
`OTEL_RESOURCE_ATTRIBUTES=deployment.environment=prod,k8s.cluster.name=eu-1`. There is no bootstrap key for them. A value
from the variable wins over the detected one and over the default.

The start line tells where the name came from (`service_name_source`: `bootstrap`, `environment` or `default`) and which
sampler is on. With `OTEL_RESOURCE_ATTRIBUTES=service.name=checkout-relay`, an endpoint and
`sampler: parentbased_traceidratio` in the file, and `OTEL_TRACES_SAMPLER_ARG=0.1`, it is (JSON, shortened):

```json
{"level":"info","msg":"OpenTelemetry","enabled":true,"service_name":"checkout-relay","service_name_source":"environment","propagators":["baggage","traceparent","tracestate"],"traces.exporter":"otlp","traces.protocol":"http/protobuf","traces.endpoint":"127.0.0.1:1","traces.source":"bootstrap","traces.sampler":"parentbased_traceidratio(0.1)","traces.sampler_source":"bootstrap","trusted_caller":false}
```

Without an endpoint or exporter the line says `enabled=false` and a `reason`.

When the receiver does not answer, the relay logs one warning and then stays quiet until the export works again:

```json
{"level":"warn","msg":"trace export is failing: spans are dropped until it recovers","error":"refused","cause":"nothing listens at the address: check the host, the port and the firewall","failedBatches":1}
```

The `error` is one of the classes of the table in
[troubleshooting](troubleshooting.md#the-connection-check-at-start). A failing export is reminded of at most once every
15 minutes, and the line `trace export recovered` ends it.

## No traces in your backend

The relay says at the start whether tracing is on (the `OpenTelemetry` line: `enabled`, the protocol, the host and port of the endpoint, the sampler, `trusted_caller` and the names, never the values, of the OTLP headers). When it warns `tracing is configured but no span can leave the relay`, the line gives the reason. Then it logs `trace export delivered its first batch`, or `trace export is failing` once, with the class of the failure and the gRPC status code or the HTTP status number the receiver answered with, and `trace export recovered` when it works again. Check, in this order:

1. Tracing is enabled: the start line says `enabled=true`.
2. The endpoint and the protocol match the receiver: gRPC is usually port 4317, HTTP port 4318.
3. The receiving agent accepts OTLP. An agent such as the Datadog Agent has to have its OTLP receiver switched on: check this in its own documentation.
4. The endpoint is reachable from the pod: use the address of the node agent or the collector service, not `localhost`.
5. TLS matches: an `https` endpoint needs a receiver with TLS, and a plain receiver needs `http`.
6. The sampler is not 0 (`always_off`, a ratio of 0). Read `sampler` and `sampler_source` of the `OpenTelemetry` start line: with neither set the sampler is `parentbased_always_on`, which exports every request that has no parent, and every request when `trustedCaller` is off, because the relay then ignores the sampling decision of the caller. With `trustedCaller: true` (`trusted_caller=true` on the line) the relay obeys the decision of the caller: a request that comes with a `traceparent` whose flags are `00` (a load balancer or a gateway that does not sample) is not exported, and no request is exported when the ratio is 0 and the caller sends none. A trusted caller that sends `00` for every request is the usual cause of a relay with no traces: set `sampler: always_on` (the caller's decision is then ignored), or make the caller sample.
7. The trace of the caller continues only with `observability.tracing.trustedCaller: true`; otherwise the relay starts its own trace and links it to the caller. The `service_name` and `service_name_source` of the line (`bootstrap`, `environment` or `default`) say which name the backend shows: look for that service, `semaphore` unless you set one.
8. The background passes (flag source reads, segment refreshes) are separate traces by design, not children of a request.

## Limits

- With no endpoint and no `OTEL_*` variable, nothing is sent.
- Export never blocks the relay. A full queue drops spans.
- Bulk OFREP answers carry the configured request headers only, never flag metadata.

Next: [security](security.md).
