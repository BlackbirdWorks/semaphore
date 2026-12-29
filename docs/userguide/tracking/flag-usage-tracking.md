# Flag usage tracking

The relay can record what happens to your flags and hand it to an exporter, a component that writes events to a file, a
bucket, a queue or a database (see [exporters](../integrations/exporters/README.md)). Nothing is collected until
you add an exporter.

There are three kinds of event, and each exporter takes one kind, set by `eventType`:

| `eventType` | One record is | Sent by |
|---|---|---|
| `feature` (the default) | one flag evaluation: who asked, which variation they got | the relay, on every evaluation; clients that evaluate locally send them to [the collector](tracking-api.md) |
| `usage` | a count of the evaluations of one flag in a time window | the relay |
| `tracking` | an action of your application, such as a purchase | your application, through [the collector](tracking-api.md) |

## Turn it on

Add an exporter to the bootstrap file. This one writes the three kinds to three directories.
`server.inProcessEvaluation` serves [the collector](tracking-api.md), the only way `tracking` events reach the relay:

```yaml
version: 2
server:
  inProcessEvaluation: true
exporters:
  evaluations: {kind: file, outputDir: ./out/feature, format: json, flushInterval: 10s}
  counts:      {kind: file, outputDir: ./out/usage, format: json, eventType: usage, flushInterval: 10s}
  actions:     {kind: file, outputDir: ./out/tracking, format: json, eventType: tracking}
```

`flushInterval` (default `60s`) is how often an exporter writes what it has. For a `usage` exporter it is also the
length of the counting window. Each kind of exporter has its own page with its settings. The usage exporters that keep counts in a store (`valkey`, `redis`,
`postgresql`, `mongodb`, `dynamodb`) can be read back, see [reading usage](reading-usage.md). The exporters work for the
whole relay, not for one flag set.

## Choose which flags are recorded

Every flag records its evaluations by default. To stop that for one flag, set `trackEvents: false` in the flag file:

```yaml
new-checkout:
  trackEvents: false
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

`trackEvents: false` leaves the flag out of `feature` events. Usage counts still include it.

## What a record looks like

An evaluation of `new-checkout` by `user-123` gives this `feature` record (a real file from a relay with the exporters
above, one JSON object per line):

```json
{"kind":"feature","contextKind":"user","userKey":"user-123","creationDate":1796532531,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

| Field | Meaning |
|---|---|
| `contextKind` | `user`, or `anonymousUser` for an anonymous context |
| `userKey` | the `targetingKey` of the context |
| `creationDate` | Unix time in seconds (UTC) of the evaluation |
| `key`, `variation`, `value` | the flag, the variation returned and its value |
| `default` | `true` when the evaluation failed and the default value was returned |
| `source` | `SERVER` when the relay evaluated; `PROVIDER_CACHE` when a client reports a cached answer |

The same relay writes this `usage` record, one per flag and window:

```json
{"kind":"usage","flagSet":"shop","key":"new-checkout","count":1,"lastUsed":"2026-12-06T04:48:51.667Z","windowStart":"2026-12-06T04:48:50.666Z","windowEnd":"2026-12-06T04:48:51.668Z","creationDate":1796532531}
```

`count` is the number of evaluations in the window. Counts from several relays add up. All times are UTC. The file
exporter names its files `flag-variation-<host>-<timestamp>.json`, and `flag-usage-<host>-<timestamp>.json` for usage.

## Watch it

`/metrics` has `semaphore_usage_records_total{result="queued"|"deferred"}` and `semaphore_usage_flags_pending`, and
`/info` shows the same counters under `events.usage`, while an exporter takes `usage` records; a bulk evaluation answered
`304` is counted in `semaphore_all_flag_not_modified_total` and in the usage counts, as the `200` it replaces would be. See
[probes and metrics](../relay-proxy/probes-and-metrics.md#metrics). At shutdown the relay ends the open window and
sends its records to the exporters before they stop; a reload that removes the last usage exporter ends the window to
that exporter first (`internal/relay/events/runtime.go:294-315`).

Next: [tracking API](tracking-api.md).
