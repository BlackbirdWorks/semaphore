# OpenTelemetry

Records each evaluation as an OpenTelemetry span. Use it to see flag evaluations in your tracing backend, next to the
rest of your traces.

## Example

The exporter sends its spans through the tracing of the relay, so set `observability.tracing` too:

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
observability:
  tracing:
    otlpEndpoint: http://otel-collector:4318
exporters:
  evaluations:
    kind: opentelemetry
```

## What arrives

One span named `feature_flag.evaluate` for each evaluation, with these attributes: `feature_flag.key`,
`feature_flag.user_key`, `feature_flag.context_kind`, `feature_flag.variation`, `feature_flag.default`,
`feature_flag.version`, `feature_flag.source`, `feature_flag.value` (as JSON text) and `feature_flag.metadata.<key>`
for each metadata entry. When the default value was served, the span has the status Error with the text
`default value used`; otherwise it has the status Ok.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `opentelemetry` |
| `tracerName` | string | `semaphore` | The name of the tracer, which appears as the scope of the spans |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes), except that
it takes `feature` events only: `eventType: tracking` makes no spans and `usage` is refused.

## Limits

- Without `observability.tracing` the spans go nowhere.
- The spans are subject to the sampler of the tracing setup.

Next: [Valkey](valkey.md).
