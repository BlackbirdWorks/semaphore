# Event accelerator

An S3 event notification can tell a replica that a flag set file or a flag file changed, so that it looks at the
buckets now instead of at the end of its interval. It is off by default, and the polling at `flagSets.pollInterval`
always stays: a lost or late notification only means a change that arrives at the next poll.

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
    queueUrl: https://sqs.us-east-1.amazonaws.com/123456789012/semaphore-flags-replica-1
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
  eventAccelerator:
    connection: events
```

## Settings

| Key | Type | Default | Allowed |
|---|---|---|---|
| `flagSets.eventAccelerator.connection` | string | none (off) | name of an `sqs` connection that sets `queueUrl`; at least one source must be an `s3` connection |
| `flagSets.eventAccelerator.minInterval` | duration | `10s` | `1s` to `1h` |

- The queue has the credentials of its connection, like every other connection ([Connections](../relay-proxy/bootstrap-config.md)).
- The relay needs `sqs:ReceiveMessage` and `sqs:DeleteMessage` on the queue.
- A change of these keys on `SIGHUP` is listed in `pendingRestart` as `flagSets.eventAccelerator` and applies after a restart.

## Set up the notification

- S3 sends `s3:ObjectCreated:*` for the bucket (a prefix filter on the keys of the sources keeps the queue small) to an SNS
  topic, and every replica has its own SQS queue subscribed to the topic.
- The relay reads plain S3 notifications and the SNS envelope around them (raw message delivery may be on or off).
- Use one queue per replica: SQS gives each message to one reader, so replicas that share a queue each get only a part
  of the notifications. SNS fan-out gives every queue every message.

## What it costs

- A notification of an object below a source makes at most one extra look at the sources, through the same S3 client
  as the polling.
- The notifications of a burst are one look: the relay looks once, `minInterval` after the first. The bound is one
  extra look per `minInterval` and replica.
- A notification never shortens the wait after failed looks: it is dropped. The request budget holds while the store
  fails.
- A notification of another object or bucket, or that is not an S3 notification, costs no request.
- The queue costs about 3 receives a minute when it is quiet.

## When something fails

| Case | What happens |
|---|---|
| A notification is lost | The next poll finds the change |
| A notification is duplicated | One look at most, in the window of `minInterval` |
| The queue is down or denied | `unreachable` in the status, the receive is retried with a growing wait; polling is unchanged |
| Messages can not be deleted (no `sqs:DeleteMessage`) | `degraded` in the status, `deleteErrors` counts the failures; the queue sends the messages again after its visibility timeout, which costs no request |
| The queue is deleted | Same as down |
| A failure inside the accelerator (a panic) | Logged once with its type and stack, never its value; `restarting` in the status, then it starts again after a pause of 1 second that doubles with each failure in a row up to 1 minute (spread, never below half); the pause is 1 second again once a batch of messages was handled and deleted. A notification that came while it was down is found by the next poll; polling is unchanged |
| A message is not an S3 notification | Counted as `malformed` and deleted |

The accelerator being down never makes the relay not ready.

## Status and metrics

- `/info` has `config.eventAccelerator`: `state`, counts of messages and polls, and the receive and delete failures.
  - `starting`: no answer of the queue yet.
  - `listening`: the queue answers.
  - `unreachable`: the receive fails.
  - `degraded`: the queue answers but deleting messages fails; `lastDeleteError` is the time of the last failure.
  - `restarting`: a failure inside the accelerator stopped it, and it waits to start again; the metric `restarts_total` counts these; polling goes on.
  - `stopped`: the accelerator ended because the relay is stopping.
- `semaphore_flagsource_events_messages_total{connection,result}` counts messages (`matched`, `skipped`, `malformed`).
- `semaphore_flagsource_events_polls_total{connection,result}` counts the requests of a poll (`requested`, `unneeded`: the source was waiting after a failure).
- `semaphore_flagsource_events_receive_errors_total{connection}`, `semaphore_flagsource_events_delete_errors_total{connection}`, `semaphore_flagsource_events_restarts_total{connection}` (starts again after a failure inside the accelerator, exported at 0) and `semaphore_flagsource_events_up{connection}` show the queue.
- With the setting absent none of these series exists and no request to a queue is made.
