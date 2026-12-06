# Tracing

The relay can send OpenTelemetry traces to any OTLP collector. Tracing is off until you give it an endpoint.

```yaml
observability:
  tracing:
    otlpEndpoint: "localhost:4317"
    serviceName: semaphore
    sampler: parentbased_traceidratio
```

You can set the same with the standard variables, for example `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317`.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `otlpEndpoint` | string | none | `host:port` or an `http` or `https` URL, with no user name or password. Left out: `OTEL_EXPORTER_OTLP_ENDPOINT` |
| `serviceName` | string | none | Left out: `OTEL_SERVICE_NAME`, then `semaphore` |
| `sampler` | string | none | `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio`. Left out: `OTEL_TRACES_SAMPLER`, then `parentbased_always_on` |
| `spanAttributes.requestHeaders` | list of strings | none | Request headers to put on evaluation spans as `http.request.header.<lowercase name>` |
| `spanAttributes.flagMetadata` | list of strings | none | Flag metadata keys to put on single evaluation spans as `flagEvaluation.metadata.<key>` |
| `spanAttributes.refusedHeaders` | list of strings | none | More header names that may never be put on a span |

A key in the file wins over its variable. The tracing keys apply at start. A `SIGHUP` does not change them.

## What you see

- Each request is a server span. Send `traceparent` and `baggage` headers and it joins your trace.
- The calls a request makes (a segment store lookup, for example) are child spans.
- Background work has its own traces: each look at a source, each exporter flush. Use the attribute `semaphore.work`
  to tell them apart: `request` or `background`.
- Calls to S3, SQS, HTTP sources, Redis, Valkey and PostgreSQL are traced. Query arguments and flag content are not
  recorded.

## Span attributes

Put chosen request headers and flag metadata on the spans.

```yaml
observability:
  tracing:
    otlpEndpoint: "localhost:4317"
    spanAttributes:
      requestHeaders: [x-tenant, x-request-id]
      flagMetadata: [owner]
```

- Header names are written without wildcards and must be valid HTTP header names.
- These headers are always refused: `authorization`, `cookie`, `proxy-authorization`, `set-cookie`, `x-access-token`,
  `x-amz-security-token`, `x-amzn-oidc-data`, `x-api-key`, `x-auth-token`, `x-csrf-token`,
  `x-forwarded-authorization`, `x-goog-iam-authorization-token`, `x-jwt-assertion`, `x-original-authorization`,
  `x-vault-token`, `x-xsrf-token`. The start fails and the error names the entry.
- Add your own refused names with `refusedHeaders`. A name in both `requestHeaders` and `refusedHeaders` is an error.
- Flag metadata values must be strings, booleans or numbers. A value is cut at 256 bytes, and a header at 8 values.

## Limits

- With no endpoint and no `OTEL_*` variable, nothing is sent.
- Export never blocks the relay. A full queue drops spans.
- Sampling treats requests and background work alike. To sample them apart, filter in the collector on `semaphore.work`.
- Bulk OFREP answers carry the configured request headers only, never flag metadata.
