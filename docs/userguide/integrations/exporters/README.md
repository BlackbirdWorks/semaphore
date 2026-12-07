# Exporters

An exporter receives the events of the relay (flag evaluations, tracked events and usage records) and sends them to a
file, a queue, a bucket, a warehouse or an HTTP endpoint. You declare each one under `exporters` in the
[bootstrap file](../../relay-proxy/bootstrap-config.md); a relay runs only the exporters it lists.

## Example

Write the events of the evaluations as JSON files to a directory:

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: file
    outputDir: ./exports
```

## Every kind

| `kind` | Sends events to | Page |
|---|---|---|
| `file` | A directory on the relay's disk | [File](file.md) |
| `webhook` | An HTTP endpoint, as signed JSON | [Webhook](webhook.md) |
| `log` | The log of the relay | [Log](log.md) |
| `s3` | An Amazon S3 bucket, MinIO or another S3-compatible store | [AWS S3](aws-s3.md) |
| `kinesis` | An Amazon Kinesis stream | [AWS Kinesis](aws-kinesis.md) |
| `sqs` | An Amazon SQS queue | [AWS SQS](aws-sqs.md) |
| `redshift` | A table of Amazon Redshift | [AWS Redshift](aws-redshift.md) |
| `googleStorage` | A Google Cloud Storage bucket | [Google Cloud Storage](google-cloud-storage.md) |
| `pubsub` | A Google Cloud Pub/Sub topic | [Google Cloud Pub/Sub](google-cloud-pubsub.md) |
| `bigquery` | A table of Google BigQuery | [Google Cloud BigQuery](google-cloud-bigquery.md) |
| `azureBlobStorage` | An Azure Blob Storage container | [Azure Blob Storage](azure-blob-storage.md) |
| `kafka` | A Kafka topic | [Apache Kafka](kafka.md) |
| `opentelemetry` | OpenTelemetry spans, one for each evaluation | [OpenTelemetry](opentelemetry.md) |
| `valkey` | Per-flag usage counts in Valkey or Redis (a usage exporter) | [Valkey](valkey.md) |
| `redis` | Per-flag usage counts in Redis (a usage exporter) | [Redis](redis.md) |
| `postgresql` | Per-flag usage counts in PostgreSQL (a usage exporter) | [PostgreSQL](postgresql.md) |
| `mongodb` | Per-flag usage counts in MongoDB (a usage exporter) | [MongoDB](mongodb.md) |
| `dynamodb` | Per-flag usage counts in DynamoDB (a usage exporter) | [DynamoDB](dynamodb.md) |

## Event types

`eventType` says which events an exporter receives. An exporter receives one type.

| `eventType` | Events |
|---|---|
| `feature` (default) | One event for each evaluation of a flag that has `trackEvents` on |
| `tracking` | The events of the OpenFeature Tracking API |
| `usage` | One record for each flag used in a time window: flag set, flag key, count, last use, window start and end |

`opentelemetry` takes `feature` events only (`tracking` makes no spans) and refuses `usage`. A usage exporter (`valkey`, `redis`, `postgresql`, `mongodb`, `dynamodb`) takes only `usage`; [reading usage](../../tracking/reading-usage.md) says how to read the counts back. Any other value of `eventType` is refused.

## Settings every exporter takes

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | One of the kinds above |
| `eventType` | string | `feature` | See above |
| `flushInterval` | duration | `60s` | Time between two sends of the events that waited. A send is cut after the longest of `flushInterval`, `30s` and `retry.maxElapsed`; the events stay queued for the next one. For `usage`, the window is the shortest `flushInterval` of your usage exporters |
| `maxEventInMemory` | integer | `100000` | Events that wait in memory before a send starts |
| `maxBytes` | size | none | Largest batch, in bytes of its events as JSON |
| `overflowPolicy` | string | `dropNewest` | What a full queue does: `dropNewest`, `dropOldest` or `block` |
| `blockTimeout` | duration | `50ms` | With `block`: the longest wait for room, at most `10s` |
| `drainTimeout` | duration | `10s` | The longest the last send takes when the exporter stops, at most `10m` |
| `retry.maxAttempts` | integer | `5` | Tries of one batch, the first included; 1 to 20 |
| `retry.initialBackoff` | duration | `200ms` | Wait before the second try; it doubles |
| `retry.maxBackoff` | duration | `5s` | Longest wait between two tries |
| `retry.maxElapsed` | duration | `30s` | Longest time spent on the tries of one send. A regular flush cancels its send after the longest of `flushInterval`, `30s` and this value, never earlier; a Kafka send ends at the cancel too (the messages it held may still reach the broker and are sent again, so a consumer can see a message twice) and the last flush at stop follows the stop deadline |
| `retry.onExhausted` | string | `keep` | `keep` sends the batch again at the next flush; `drop` drops it and counts it |

A batch that fails is tried again, so a destination can receive an event twice. Events that do not fit in a full queue
are dropped as `overflowPolicy` says.

## Files and tables

The exporters that write files or objects (`file`, `s3`, `googleStorage`, `azureBlobStorage`) take `format`
(`json`, `csv` or `parquet`, default `json`), `filename`, `csvTemplate` and `parquetCompressionCodec` (default
`SNAPPY`). The default `filename` is `flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}`, and
`flag-usage-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}` for `usage`. `{{ .Timestamp}}` differs at every flush, so
each flush writes its own file; a `filename` without it writes to one name every time.

Next: [Notifiers](../notifiers/README.md).
