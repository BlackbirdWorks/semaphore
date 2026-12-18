# AWS Kinesis

Sends each event as a record to an Amazon Kinesis stream. Use it to feed a stream consumer.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  stream:
    type: kinesis
    region: eu-west-1
    stream: evaluation-events
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: kinesis
    connection: stream
```

## What arrives

One record for each event, with the JSON of the event as data and the partition key `default` (a usage record has its flag key, then its flag set name, then `default`; at most 256 characters):

```json
{"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `kinesis` |
| `connection` | string | required | A `kinesis` connection |
| `streamName` | string | `stream` of the connection | The stream; one of `streamName`, `streamArn` or `stream` on the connection is required |
| `streamArn` | string | none | The stream by ARN |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes). The events are
always JSON: `format` has no effect.

The `kinesis` connection takes `region`, `stream`, `credentials`, `timeouts` and `retry` like the
[S3 connection](../retrievers/aws-s3.md#options).

## Credentials and permissions

The default `chain` uses the environment of the relay. Give its identity `kinesis:PutRecords` on the stream.

## Limits

- A feature event has the partition key `default`, so one shard takes all of them. A usage record has its flag key as the partition key, so the usage records spread over the shards.
- A record (the JSON of the event plus its partition key) over 1 MiB is skipped and logged; the other events are sent. Each skipped record is counted as dropped with the reason `skipped` (`semaphore_exporter_dropped_events_total`, and `dropped.skipped` in the exporter status), once, however often the flush is tried.
- A failed send is tried again; a consumer can see an event twice.

Next: [AWS SQS](aws-sqs.md).
