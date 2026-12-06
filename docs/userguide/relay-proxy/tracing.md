# Tracing

The relay can send OpenTelemetry traces to any OTLP collector. Tracing is off until you give it an endpoint.

```yaml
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
| `serviceName` | string | none | Left out: `OTEL_SERVICE_NAME`, then `semaphore` |
| `sampler` | string | none | `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio`. Left out: `OTEL_TRACES_SAMPLER`, then `parentbased_always_on` |
| `spanAttributes.requestHeaders` | list of strings | none | Request headers to put on evaluation spans as `http.request.header.<lowercase name>` |
| `spanAttributes.flagMetadata` | list of strings | none | Flag metadata keys to put on single evaluation spans as `flagEvaluation.metadata.<key>` |
| `spanAttributes.refusedHeaders` | list of strings | none | More header names that may never be put on a span |

A key in the file wins over its variable. The tracing keys apply at start. A `SIGHUP` does not change them.

## What you see

- Each request is a server span. Send `traceparent` and `baggage` headers and it joins your trace.
- The calls a request makes (a segment store lookup, for example) are child spans.
- Background work (a look at a source, an exporter flush) has its own traces. The attribute `semaphore.work` is
  `request` or `background`: filter on it.
- Calls to S3, SQS, HTTP sources, Redis, Valkey and PostgreSQL are traced. Query arguments and flag content are not
  recorded on these spans.
- Evaluation spans of a single flag (sampled like any span) record the flag name, variant, reason and the
  evaluated value as `flagEvaluation.value`. Account for that before you send traces to a collector you do not run.

## Span attributes

Put chosen request headers and flag metadata on the spans.

```yaml
observability:
  tracing:
    otlpEndpoint: "http://localhost:4318"
    spanAttributes:
      requestHeaders: [x-tenant, x-request-id]
      flagMetadata: [owner]
```

- Header names are written without wildcards and must be valid HTTP header names.
- Credential headers such as `Authorization` and `Cookie` are always refused. The start fails and the error names
  the entry.
- Add your own refused names with `refusedHeaders`. A name in both `requestHeaders` and `refusedHeaders` is an error.
- Flag metadata values must be strings, booleans or numbers. A value is cut at 256 bytes, and a header at 8 values.

## Limits

- With no endpoint and no `OTEL_*` variable, nothing is sent.
- Export never blocks the relay. A full queue drops spans.
- Bulk OFREP answers carry the configured request headers only, never flag metadata.

Next: [security](security.md).
