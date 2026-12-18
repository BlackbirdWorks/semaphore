# AWS SQS

Sends each event as a message to an Amazon SQS queue. Use it to hand events to workers.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  queue:
    type: sqs
    region: eu-west-1
    queueUrl: https://sqs.eu-west-1.amazonaws.com/123456789012/evaluation-events
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: sqs
    connection: queue
```

## What arrives

One message for each event; the body is the JSON of the event:

```json
{"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `sqs` |
| `connection` | string | required | An `sqs` connection |
| `queueUrl` | string | `queueUrl` of the connection | The queue; required on one of the two |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes). The events are
always JSON: `format` has no effect.

The `sqs` connection takes `region`, `queueUrl`, `credentials`, `timeouts` and `retry` like the
[S3 connection](../retrievers/aws-s3.md#options).

## Credentials and permissions

The default `chain` uses the environment of the relay. Give its identity `sqs:SendMessage` on the queue.

## Limits

- A batch that fails half way is sent again whole: the queue can receive a message twice, so make the consumer
  tolerate duplicates.
- An event that cannot be encoded, or a message over 1 MiB, is skipped and logged (its place in the flush and its size, not its content); the other events are sent and the flush succeeds. Each skipped event is counted as dropped with the reason `skipped` (`semaphore_exporter_dropped_events_total`, and `dropped.skipped` in the exporter status), once, however often the flush is tried.
- A standard queue does not keep the order of the events.

Next: [AWS Redshift](aws-redshift.md).
