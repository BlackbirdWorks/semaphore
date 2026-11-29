# Event accelerator

An S3 event notification can tell a replica that the manifest changed, so that it polls now instead of at the end of its
interval. It is off by default, and the polling at `controlPlane.manifest.pollInterval` always stays: a lost or late
notification only means a change that arrives at the next poll.

<!-- full-example -->
```yaml
version: 2
connections:
  control:
    type: s3
    region: us-east-1
    bucket: my-flags
  events:
    type: sqs
    region: us-east-1
    queueUrl: https://sqs.us-east-1.amazonaws.com/123456789012/semaphore-manifest-replica-1
controlPlane:
  connection: control
  manifest:
    key: manifests/stable.yaml
    eventAccelerator:
      connection: events
      minInterval: 10s
```

## Settings

| Key | Type | Default | Allowed |
|---|---|---|---|
| `controlPlane.manifest.eventAccelerator.connection` | string | none (off) | name of an `sqs` connection that sets `queueUrl`; the control plane must be an `s3` connection |
| `controlPlane.manifest.eventAccelerator.minInterval` | duration | `10s` | `1s` to `1h` |

- The queue has the credentials of its connection, like every other connection ([Connections](../concepts/connections.md)).
- The relay needs `sqs:ReceiveMessage` and `sqs:DeleteMessage` on the queue.
- A change of these keys on `SIGHUP` is listed in `pendingRestart` as `controlPlane.manifest` and applies after a restart.

## Set up the notification

- S3 sends `s3:ObjectCreated:*` for the bucket (a prefix filter on the manifest key keeps the queue small) to an SNS
  topic, and every replica has its own SQS queue subscribed to the topic.
- The relay reads plain S3 notifications and the SNS envelope around them (raw message delivery may be on or off).
- Why one queue per replica: SQS gives each message to one reader. Replicas that share a queue would each get a part of
  the notifications, and the others would wait for their poll. SNS fan-out gives every queue every message.

## What it costs

- A notification of the manifest makes at most one extra conditional `GET` of the manifest, through the same reader and
  the same S3 client as the polling. A `304` is billed as a `GET`.
- The notifications of a burst are one request: they wait `minInterval`, then the reader polls once. The bound is one
  extra poll per `minInterval` and replica (6 a minute at the default).
- A notification that names a manifest the reader has read already costs no request.
- Object notifications, other keys, other buckets, test events and messages that are not S3 notifications cost none.
- The queue costs about 3 receives a minute when it is quiet (long polling).

## When something fails

| Case | What happens |
|---|---|
| A notification is lost | The next poll finds the change |
| A notification is duplicated | No request, or one `304` at most |
| The queue is down or denied | `unreachable` in the status, the receive is retried with a growing wait; polling is unchanged |
| The queue is deleted | Same as down |
| A message is not an S3 notification | Counted as `malformed` and deleted |

The accelerator being down never makes the relay not ready.

## Status and metrics

- `/info` has `config.eventAccelerator`: `state` (`starting`, `listening`, `unreachable`), counts of messages and polls.
- `semaphore_manifest_events_messages_total{connection,result}` counts messages (`matched`, `skipped`, `malformed`).
- `semaphore_manifest_events_polls_total{connection,result}` counts the requests of a poll (`requested`, `unneeded`).
- `semaphore_manifest_events_receive_errors_total{connection}` and `semaphore_manifest_events_up{connection}` show the queue.
- With the setting absent none of these series exists and no request to a queue is made.
