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
| `flushInterval` | duration | `60s`, at least `100ms` | Time between two sends of the events that waited. A send is cut after the longest of `flushInterval`, `30s` and `retry.maxElapsed`; the events stay queued for the next one. For `usage`, the window is the shortest `flushInterval` of your usage exporters |
| `maxEventInMemory` | integer | `100000` | Events that wait in memory before a send starts |
| `maxBytes` | size | `8MiB` | Size of waiting events that starts a flush. Twice this size is the most the exporter keeps queued: events past it are dropped and counted with the reason `overflow`. The size of an event is an estimate (the length of its strings plus a constant), not its encoded size. The most you can set is `1GiB` |
| `overflowPolicy` | string | `dropNewest` | What a full queue does: `dropNewest`, `dropOldest` or `block` |
| `blockTimeout` | duration | `50ms` | With `block`: an event is never dropped for lack of room before this time has passed since IT was offered (queue and event store together); on shutdown or reload the rest is offered once and counted; at most `10s` |
| `drainTimeout` | duration | `10s` | The longest the last send takes when the exporter stops, at most `10m` |
| `retry.maxAttempts` | integer | `5` | Tries of one batch, the first included; 1 to 20 |
| `retry.initialBackoff` | duration | `200ms` | Wait before the second try; it doubles |
| `retry.maxBackoff` | duration | `5s` | Longest wait between two tries |
| `retry.maxElapsed` | duration | `30s` | Longest time spent on the tries of one send. A regular flush cancels its send after the longest of `flushInterval`, `30s` and this value, never earlier; the last flush at stop follows the stop deadline |
| `retry.onExhausted` | string | `keep` | `keep` sends the batch again at the next flush; `drop` drops it and counts it |

## When usage counts arrive

The relay counts in memory and writes a window when it ends.

- An exporter that writes in batches (file, object stores, databases, Valkey, Redis, webhook) and has the shortest
  `flushInterval` writes at the end of each window: its counts are at most about one `flushInterval` behind, plus the
  time the write takes.
- A batching exporter with a longer `flushInterval` sends at its own interval: at most about one window plus its
  `flushInterval` behind.
- A `kafka`, `kinesis`, `sqs`, `pubsub` or `logs` exporter sends each record on its own at the end of the window,
  whatever its `flushInterval` says.
- A write that fails is tried again as `retry` says. With `retry.onExhausted: keep` (the default) a later flush sends
  it again, so the store is further behind until it answers.
- A process that is killed loses the counts it has not written yet. A clean stop tries to write them
  within `drainTimeout`: a write that fails or takes longer loses them, with a warning.

## Bounds of an event

The relay drops an event that has a field over a bound. It does not cut the field: a cut user key would count the usage
for another user. The evaluation itself is still answered.

| Field | Bound |
|---|---|
| User key | 1,024 bytes |
| A string a client controls (flag key, context kind, a metadata value, a tracking detail) | 1,024 bytes |
| Entries in the metadata, the evaluation context and the tracking details | 64 each |
| Nesting of maps and lists | 2 levels |

The value, the variation name, the version and the source of an evaluation come from your flag file. They have no
bound, and only `maxBytes` counts them.

- The events of the data collector are different: a client chooses every field.
  - A feature event whose variation, version or source is over 1,024 bytes is dropped.
  - A feature event whose value is over 64 KiB, or nested deeper than 64 levels, is dropped.
- When an evaluation fails, its event holds the default value the client sent. That value is held to the same 64 KiB.

A dropped event adds to `semaphore_events_dropped_total{reason="oversized"}`, see
[probes and metrics](../../relay-proxy/probes-and-metrics.md). `/info` does not list it.

Delivery is best effort. The relay retries, so a destination can receive an event twice.

- Each exporter has one worker. It sends the events in the order the relay accepted them, one batch at a time.
- With `retry.maxAttempts` above 1, a retry sends a copy of the batch the relay kept before the first try.
- A destination that refuses part of a batch can break the order.
  - Why: the exporter sends again only the refused entries, so a later event can arrive first (SQS does this).
- An event is dropped, not delivered, when it is over a bound, does not fit in a full queue (`overflowPolicy`) or
  outlasts `retry.maxAttempts` with `retry.onExhausted: drop`.
- An exporter that skips an event it cannot send counts it as `skipped`. An SQS message over its size limit is one.

## Files and tables

The exporters that write files or objects (`file`, `s3`, `googleStorage`, `azureBlobStorage`) take `format`
(`json`, `csv` or `parquet`, default `json`), `filename`, `csvTemplate` and `parquetCompressionCodec` (default
`SNAPPY`). The default `filename` is `flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}`, and
`flag-usage-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}` for `usage`. `{{ .Timestamp}}` differs at every flush, so
each flush writes its own file; a `filename` without it writes to one name every time.

A file the exporter creates has mode `0600` and its directory `0750`. An existing file keeps its mode.

## CSV is safe to open in a spreadsheet

With `format: csv` the relay makes each value that a template prints safe as cell content. The text of the template
stays as you wrote it.

- A text that starts with `=`, `+`, `-`, `@`, a tab or a carriage return gets a leading apostrophe.
- A line break in a value becomes a space.
- A cell that holds `;`, `,` or `"` is quoted (RFC 4180).
- A number or a boolean keeps its plain form: the number `-1` stays `-1`, and the text `"-1"` becomes `'-1`.
- A map, a list, the metadata, the evaluation context and the tracking details are one quoted cell.

GO Feature Flag writes the raw value. A template that has only text and actions at its top level works as before: each
action is made safe on its own. If the template quotes the cell itself (`"{{ .UserKey }}"`), only the quote is doubled.
A template with `if`, `range`, `with`, `template`, `define` or a variable at its top level is made safe after it
renders, line by line. Quote the cells that hold text a client controls, such as `"{{ .UserKey }}"`.

- Put each action in a cell of its own, between separators or line ends.
  - Why: the relay makes each action safe on its own, apart from the text next to it. With `x{{ .UserKey }};{{ .Key }}`
    and the user key `a;b`, the row is `x"a;b";k`, which is not valid CSV.
- A template with a control structure at the top level cannot keep a line break inside a quoted value.
  - Why: the relay splits the rendered text at every line break, so a client value with a line break makes extra rows.
- For text a client controls, use a template with no control structure at the top level.

Next: [Notifiers](../notifiers/README.md).
