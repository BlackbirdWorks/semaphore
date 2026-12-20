# Events and notifiers

Evaluation events go to **exporters**, flag changes go to **notifiers**. Both are sections of the
[bootstrap file](../relay-proxy/bootstrap-config.md), keyed by name, and belong to the whole relay, not to a flag set:
every exporter receives the events of every flag set.

## Example

```yaml
version: 2
connections:
  events:
    type: s3
    region: eu-west-1
    bucket: acme-events
exporters:
  archive:
    kind: s3
    connection: events
    path: evaluations/
    format: parquet
    flushInterval: 30s
    overflowPolicy: dropOldest
    retry: {maxAttempts: 5, onExhausted: keep}
  audit-log:
    kind: log
notifiers:
  team-chat:
    kind: slack
    webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}
```

Every key, default and allowed value is in the [schema reference](../reference/schema.md) and the
[exporters section](../relay-proxy/bootstrap-config.md#exporters-name) of the bootstrap page.

## Kinds

| Section | Kinds |
| --- | --- |
| exporters | `file`, `webhook`, `log`, `s3`, `kinesis`, `sqs`, `redshift`, `googleStorage`, `kafka`, `pubsub`, `bigquery`, `azureBlobStorage`, `opentelemetry` |
| notifiers | `slack`, `microsoftteams`, `discord`, `webhook` |

- `eventType` is `feature` (default) or `tracking`: an exporter gets the events of its type only. See
  [exporters](exporter.md).
- AWS kinds (`s3`, `kinesis`, `sqs`, `redshift`) take their client from a [connection](connections.md) of the same
  type, by name. An unknown connection or one of the wrong type fails the load with an error that names the entry.
- `format` is accepted for `kinesis`, `kafka` and `sqs`, but those kinds always write JSON: `csv` and `parquet` pass
  validation and have no effect there.
- `kafka` takes the producer settings as keys, see
  [Kafka producer settings](../relay-proxy/bootstrap-config.md#exporters-name-kafka).
- The notifier key is `webhookUrl`; `slackWebhookUrl` is not accepted.

## When an exporter is slow or down

A slow exporter fills its own queue and loses its own events. It never slows evaluations, other exporters or notifiers.

| Queue | Default | When full |
| --- | --- | --- |
| Shared queue of the relay | 65536 events | The new event is dropped (`queue_full`) |
| Queue of one exporter | 16384 events | That exporter drops the event (`overflow`); the others are not touched |
| Event store of the exporter | the larger of 4 x `maxEventInMemory` and 50000 events | The store drops (`overflow`) |

`overflowPolicy` says what a full exporter queue does with the new event:

| Policy | A full queue | Counted as |
| --- | --- | --- |
| `dropNewest` (default) | Drops the new event | `overflow` |
| `dropOldest` | Drops the oldest queued event and queues the new one | `overflow` |
| `block` | Waits up to `blockTimeout` (default `50ms`, at most `10s`) for room, then drops | `block_timeout` |

`block` waits only inside the exporter: an evaluation request never waits.

With `block`, an event is never dropped for lack of room before `blockTimeout` has passed since *it* was offered to the exporter, also when it travels in a batch with older events (each event has its own deadline):
- The one budget covers both places where the event can find no room: the queue of the exporter and its event store.
- An event that finds the store full waits there for the next flush to make room, and is dropped (`block_timeout`) only when the budget ends.
- On shutdown or reload the wait ends at once; the rest is offered once to the store as it is, and dropped (`overflow`) if there is still no room.
- Each exporter waits on its own. A slow exporter delays only its own events, and an exporter with room loses nothing because of it.

`queued` (also `semaphore_exporter_queued_events`) is every event the relay still owes the exporter: handed to it,
neither exported nor dropped. `waiting` (`semaphore_exporter_waiting_events`) is the part of `queued` that is not in
the event store of the exporter yet: it is in the queue of the exporter, in the waiting room of `block`, or in the
batch on its way to the store. `queued` minus `waiting` is what the event store holds, and the limit of the store
bounds that number, so `queued` can read above the limit while `waiting` is above zero.

With the default sizes, the most events the relay holds for one exporter is the limit of its event store, plus the queue of the exporter
(16384 events), plus one batch on its way to the store (256 events), plus, with `block`, up to 64 waiting batches of
256 events (16384 events).

## Batches and retry

- A batch is cut when `maxEventInMemory` events, `flushInterval` or `maxBytes` is reached. An event larger than
  `maxBytes` goes alone.
- A failed export is retried with exponential backoff and jitter: the wait starts at `retry.initialBackoff` (`200ms`),
  doubles up to `retry.maxBackoff` (`5s`), and stops after `retry.maxAttempts` (`5`) attempts or `retry.maxElapsed`
  (`30s`). `retry.maxAttempts: 1` means no retry.
- `retry.onExhausted` says what becomes of a batch that fails every attempt:
  - `keep` (default): the batch is sent again at the next flush. An outage loses nothing until the store of the
    exporter overflows. While an exporter keeps failing, flushes are spaced further apart, from 1 s up to `retry.maxBackoff` (30 s when unset).
  - `drop`: the batch is dropped (`retry_exhausted`) and logged at error level. Use it when stale events are worth less
    than a bounded queue.

## Reload and shutdown

- A reload replaces exporters and notifiers in place. An invalid entry refuses the whole reload and nothing changes; the
  error names the entry by section, index and name, never a secret.
- An exporter whose settings are unchanged keeps its queue and events. A changed or removed exporter gets a final
  flush within `drainTimeout` (default `10s`, at most `10m`). Events it did not send by then are counted as `drain`.
- On shutdown the relay delivers what it holds and flushes every exporter, each within its own
  `drainTimeout`, which starts once the servers stopped (it does not come out of the shutdown timeout). The call to a
  destination that does not answer is cancelled at the end of that window.
- An event is delivered once, to the old exporter or the new one, never twice.

## Notifiers

- Each notifier has its own queue (64 changes) and delivers in order. A slow or failing notifier loses its own changes
  (counted `dropped`) and never delays the others.
- There is no per-call timeout; the Teams notifier gives each call 5 seconds.
- On shutdown the notifiers deliver what they hold in the same window as the exporters. A call still running at the end
  of the window is cancelled; this alone does not change the exit status, a warning names the notifiers.
- Several relay instances each send their own notification.

## Secrets

- Secrets come from `fromEnv` or `fromFile`. They never appear in logs, errors or the status.
- The error of an exporter is scrubbed of the secret values of its entry before it is logged. A secret shorter than 8
  characters is not looked for in messages.

## Metrics

Names and labels are closed: `exporter` and `notifier` are the names in the bootstrap file, `kind` their kind. There is
no label per flag, flag set or event value, and counters do not reset on a reload.
A notifier counts a change after its call returns, so a receiver can hold it a moment before the counter shows it.
Order is kept per notifier name, also across a reload or a remove and add of the name.
The status of a name adds the changes waiting in all its instances (`queued`) and the calls in progress (`inFlight`).
When a drain is cut, what still waits is counted as dropped at once; the context of the call in progress is cancelled; the result is counted when the call returns.

| Metric | Labels |
| --- | --- |
| `semaphore_events_queue_capacity`, `semaphore_events_queue_length`, `semaphore_events_accepted_total` | |
| `semaphore_events_dropped_total` | `reason` (`queue_full`, `shutdown`, `no_exporter`, `drain`, `not_public`, `panic`). `no_exporter`: a worker took the event while the set of exporters was empty, or had none that takes the type of the event (a reload removed the last one) |
| `semaphore_usage_records_total` | `result` (`queued`, `deferred`); the usage window records of the flags, see [probes and metrics](../userguide/relay-proxy/probes-and-metrics.md#metrics) |
| `semaphore_usage_flags_pending` | |
| `semaphore_exporter_queued_events`, `semaphore_exporter_waiting_events`, `semaphore_exporter_enqueued_events_total`, `semaphore_exporter_exported_events_total`, `semaphore_exporter_flush_failures_total`, `semaphore_exporter_flush_duration_seconds` | `exporter`, `kind` |
| `semaphore_exporter_dropped_events_total` | `exporter`, `kind`, `reason` (`overflow`, `drain`, `block_timeout`, `retry_exhausted`, `skipped`) |
| `semaphore_exporter_read_only` | `exporter`, `kind` (`1` while the destination of the exporter is read-only, `0` otherwise and for the kinds that cannot tell; only the valkey and redis usage exporters tell) |
| `semaphore_exporter_usage_lost_total` | `exporter`, `kind` (usage increments lost for good: refused by the store for good, or sent and never confirmed; alert on any increase; only the valkey and redis usage exporters tell, others show `0`; a count that was sent and never confirmed may be in the store, so the number is the most that is missing) |
| `semaphore_exporter_state` | `exporter`, `kind`, `state` (`running`, `draining`, `stopped`, `cut`) |
| `semaphore_notifier_queued_changes` | `notifier`, `kind` |
| `semaphore_notifier_changes_total` | `notifier`, `kind`, `result` (`delivered`, `error`, `panic`, `dropped`) |

The `events` section of `/info` shows the state, the policy and the
counters of each exporter. `lastError` is the class of the last failed flush: `none`, `timeout`, `canceled`, `panic`,
`readOnly` (the destination is a replica) or `other`. `readOnly` is `true` while the destination refuses writes.

A failure that goes on logs one line for its class, one when its class changes, one when the error text changes (the
first 64 bytes are compared; at most one such line a minute, so a text that carries a port or a request id cannot log
one line for each flush), a reminder every 15 minutes with the class, the current error and the number of flushes that
failed since the last line, and one line when the exporter exports again; `flushFailures` and the drop counters carry
the rest.

The `flagSets` selector of an exporter is reserved and not implemented.
