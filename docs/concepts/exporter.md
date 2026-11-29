# Exporters

An **exporter** sends flag evaluation and tracking events to an external system, for analytics, debugging or
monitoring. Exporters are configured in the `exporters` section of the
[bootstrap file](../relay-proxy/bootstrap-config.md#exporters-name).

## Example

```yaml
exporters:
  archive:
    kind: s3
    connection: archive
    flushInterval: 60s
```

`connection` names an entry of `connections`, see [connections](connections.md). Setup examples for every kind are in
[Configure exporters](../integrations/exporters/README.md).

## Supported kinds

AWS S3, MinIO, Azure Blob Storage, File System, Apache Kafka, AWS Kinesis, Google Cloud Storage, Google Cloud Pub/Sub,
Google Cloud BigQuery, AWS SQS, AWS Redshift, Webhook, Log and OpenTelemetry.

## Feature and tracking events

`eventType` of an exporter chooses the events it receives:

- `feature` (default): one event per flag evaluation, see [flag usage tracking](../tracking/flag-usage-tracking.md).
- `tracking`: custom events of the [OpenFeature Tracking API](../tracking/tracking-api.md). The relay proxy accepts them
  on `POST /v1/data/collector` and drops them: an exporter with `eventType: tracking` fails to build there. The Go
  module delivers them.

A feature event holds the flag key, the returned variation, `userKey`, `contextKind`, the evaluation source (for example
`SERVER` or `PROVIDER_CACHE`) and the exporter metadata. The full evaluation context is exported only on tracking events.

See [events and notifiers](events-and-notifiers.md) for queues, retries and what is dropped.
