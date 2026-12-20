# Probes and metrics

The relay answers health probes on both listeners without a key. `/info` and `/metrics` are on the `ops` listener.

```shell
curl -s http://localhost:1031/readyz
# {"ready": true, "state": "serving"}
```

## Probes

| Path | Answers 200 | Answers 503 |
|---|---|---|
| `/livez` | While the process serves. It never depends on a source | Only while a `startup: wait` connection has not answered: `reason` is `waiting-for-connections` |
| `/readyz` | Ready. `state` is `empty`, `serving` or `degraded` | `reason` is `starting`, `waiting-for-flag-sets`, `flag-source-unread`, `waiting-for-segment-stores`, `waiting-for-connections` or `shutting-down` |
| `/startupz` | The bootstrap file is applied and no `startup: wait` connection is awaited (a source may not have answered yet) | `reason` is `starting` or `waiting-for-connections` |
| `/health` | `{"initialized": true}` | Never |

- `/readyz` is 200 when every flag source has been read once. A source that fails its first read (IAM, a wrong bucket) keeps it at 503 `flag-source-unread`; the log names the source, and after `startTimeout` the relay exits with status 1. Use `/readyz`, not `/startupz`, to wait for the first load.
| State | `/startupz` | `/readyz` | `/livez` |
|---|---|---|---|
| Starting | 503 `starting`, then 200 once the bootstrap file is applied | 503 | 200 |
| Waiting for a `startup: wait` connection | 503 `waiting-for-connections` | 503 `waiting-for-connections`, or `starting`, `waiting-for-flag-sets` or `flag-source-unread` until every flag source has been read | 503 `waiting-for-connections` |
| Ready | 200 | 200 | 200 |
| Draining after `SIGTERM` | 200 | 503 `shutting-down` | 200 |

During the wait the relay already answers evaluation requests (the listener is up); a load balancer keeps traffic away because `/readyz` is 503.

- Once ready it stays ready through a source outage and serves the last good flags.
- `degraded` means a source that was read before, or a file, has a problem now. Read `/info`.
- A relay with no flag sets is ready (`empty`).

## Kubernetes

```yaml
startupProbe:
  httpGet: {path: /startupz, port: 1031}
  periodSeconds: 2
  failureThreshold: 60
livenessProbe:
  httpGet: {path: /livez, port: 1031}
  periodSeconds: 10
readinessProbe:
  httpGet: {path: /readyz, port: 1031}
  periodSeconds: 5
```

On `SIGTERM` the relay answers `/readyz` with 503 `shutting-down` and keeps serving for `server.shutdown.drainDelay`.
Set `terminationGracePeriodSeconds` above the longest shutdown, see [run, reload and stop](run-reload-stop.md).

## `/info`

`GET /info` on the `ops` listener shows the status of the relay. It never holds a key, a secret or the text of an
error. Useful parts of its `config` section:

| Field | Content |
|---|---|
| `flagSources` | Last look, failures, files served, invalid files with a reason |
| `flagSets` | Each flag set: state (`ready`, `degraded`, `pending`), problems, number of flags and keys |
| `staleness` | Time of the last confirmation by the source, and its age in seconds |
| `lastApplied`, `lastRejected` | The last applied and the last rejected change |
| `pendingRestart` | Settings changed in the file that wait for a restart |
| `events` | The queue, each exporter and notifier. An exporter shows `readOnly` (`true` while its destination refuses writes) and `lastError`. `events.usage` is there only while an exporter takes `usage`: `flags` (flags with a counter), `pending`, `windows` (windows that ended), `queued` and `deferred` (the two counts of `semaphore_usage_records_total`) |

## Metrics

Turn them on with `observability.metrics.enabled` (default `true`). Prometheus scrapes `/metrics` on the `ops` listener.
A scrape evaluates no flag. The table lists the main metrics; the relay also exports evaluation and exporter counters
and build information.

| Metric | Meaning |
|---|---|
| `semaphore_config_generation` | Number of the configuration served; it rises on every applied change |
| `semaphore_config_age_seconds` | Seconds since the last pass over the sources ended. A pass that missed one source still resets it, so it is not an outage alert on its own |
| `semaphore_flagsource_rereads_total` | Reads of one object that a `valkey` or `redis` connection repeated because the value changed while it was read (`retry.attempts`). A rising value means writers change a flag set faster than the relay reads it: raise `attempts` or add `backoff` |
| `semaphore_flagsource_rereads_exhausted_total` | Object reads that ended because the value kept changing through every try (once for each object and pass). The flags stay as they were and the log says `the key kept changing while it was read`. Alert on a steady increase |
| `semaphore_flagsource_incomplete_sources` | Places the last pass could not list. Their flag sets stay as they were: alert when it is above 0 |
| `semaphore_segment_reconnects_total` | By `connection` and `result` (`started`, `succeeded`, `failed`), for `valkey` connections: reconnects that the relay runs in the background after a cut connection, under `timeouts.connect`. Lookups meanwhile end unknown at `lookupTimeout`; in a cluster only lookups for the shard that reopens wait. Alert on a rising `failed` |
| `semaphore_segment_unknown_total` | By `connection` and `reason` (for example `timeout`, `store`, `circuit_open`): lookups of dynamic segments that stayed unknown. A rise in `timeout` means the store is slower than `lookupTimeout` |
| `semaphore_config_reload_total` | Rounds by `result`: `applied`, `rejected`, `ignored` |
| `semaphore_flags_rejected` | Flags rejected in the running state, by `reason` |
| `semaphore_object_status` | Source files by state: `ok`, `stale`, `missing`, `pending`, `invalid` |
| `semaphore_http_panics_recovered_total` | Request panics that the relay recovered, by `listener` (`api`, `ops`). Both series start at 0. Alert on any increase |
| `semaphore_http_request_loggers_built_total` | Request loggers that the relay built. A request builds its logger only when its code asks for one (a handler that logs, an enricher), so an evaluation or a probe adds nothing. A rise with no change in the log level means a handler asks for the logger on every call |
| `semaphore_events_dropped_total` | Evaluation events the relay dropped before an exporter queue took them, by `reason` (`queue_full`, `shutdown`, `no_exporter`, `drain`, `not_public`, `panic`, `oversized`). `no_exporter` also counts an event that no exporter of the current set takes, after a reload removed the last one of its type. `oversized` counts an event with a field over its bound, see [exporters](../integrations/exporters/README.md#bounds-of-an-event) |
| `semaphore_exporter_dropped_events_total` | Events one exporter dropped, by `exporter`, `kind` and `reason` (`overflow`, `drain`, `block_timeout`, `retry_exhausted`, `skipped`). Select `overflow`, `block_timeout`, `retry_exhausted` and `skipped` here, not on `semaphore_events_dropped_total` |
| `semaphore_exporter_queued_bytes` | By exporter: the size of the events that wait in its queue, as the byte limit `maxBytes` counts it |
| `semaphore_streams_refused_total` | Change streams refused with `503`, by `transport` and `reason`: `cap`, `draining`, `key_cap` (one API key holds `server.streams.maxConnectionsPerKey` streams) and `anonymous_cap` (callers without a key hold `server.streams.maxAnonymousConnections`). No key or flag set name is a label |
| `semaphore_exporter_read_only` | By `exporter` and `kind`: `1` while the destination of the exporter is read-only (a replica), `0` otherwise and for the kinds that cannot tell. Only the `valkey` and `redis` usage exporters tell |
| `semaphore_exporter_usage_lost_total` | By `exporter` and `kind`: usage increments that the exporter lost for good (the store refused them for good, or the retry limit passed, or they were sent and the answer never came and the delivery marker had expired). Alert on any increase; the log has a warning with the counts. The `valkey` and `redis` usage exporters tell, the others show `0`. A count that was sent and never confirmed may be in the store after all, so this is the most that is missing, never less. `/info` shows the same as `usageLost` |
| `semaphore_usage_records_total` | Usage records by `result`: `queued` (an exporter took the record) and `deferred` (the queue refused it, its count goes into the next window). Present while an exporter takes `usage` |
| `semaphore_usage_flags_pending` | Flags that hold a usage count that the next window will report. Present while an exporter takes `usage` |
| `semaphore_all_flag_not_modified_total` | Bulk evaluation requests answered `304` from the tag the client sent, with no flag evaluated. Each one also adds to `semaphore_all_flag_evaluations_total` and to the usage counts, as the `200` it replaces would |

Series carry connection and exporter names, never a flag set or key. Two series carry a flag name:

- `semaphore_flag_evaluations_total{flag_name}` counts single evaluations. It always has the label. A name that no flag
  set holds is counted under `flag_name="FLAG_NOT_FOUND"`: one series, never one per unknown name.
- `semaphore_all_flags_evaluations_with_flag_total{flag_name}` counts each flag of a bulk answer. It exists only with
  `perFlagLabels: true`.

A flag that no flag set holds any more loses both series at the reload that removes it. A flag that stays in another
flag set keeps them. `perSegmentLabels` adds segment names, capped by `maxSegmentLabels`. Set `metrics.legacyNames: true`
to also write the old `gofeatureflag_` names.

The WebSocket stream has its own series, all named `semaphore_streams_websocket_*`. `semaphore_streams_websocket_flagsets`
is the number of flag sets that have a connected client. `semaphore_streams_websocket_broadcast_visited_total` counts the clients that flag change broadcasts looked at: a broadcast looks at the clients of its own flag set only.

`semaphore_requests_total` has the labels `code`, `method`, `host` and `url`. A request that no route serves has `url="unmatched"`. The first 64 hosts the relay serves keep their own `host` value and every later host is `other`, so a client that sends a new `Host` with each request cannot make new series.

## Limits

- `/readyz` never shows an outage of a source after the start. Alert on `semaphore_config_age_seconds` instead.
- Without an `ops` listener there is no `/info` and no `/metrics`.
- `/readyz` and `/startupz` show fixed words only. Read `/info` for the sources a start still waits for.

Next: [tracing](tracing.md) and [run, reload and stop](run-reload-stop.md).

## Wait for a connection before ready

A Valkey or Redis connection can hold the relay until its start-up check passed:

```yaml
startTimeout: 60s
connections:
  segments:
    type: valkey
    addresses: ["valkey.example.com:6379"]
    startup: wait   # skip (the default) does not wait
```

- Unset or `skip` (the default): the relay does not wait for the check, it only logs the result.
- `wait`: the relay retries the check until it passes or `startTimeout` ends. Meanwhile `/livez` and `/startupz` answer 503
  `waiting-for-connections`. `/readyz` answers 503 too, with the same reason once every flag source has been read. When the check passes the relay goes on as usual. When `startTimeout` ends first, the
  start fails: the relay exits with status 1 and one error line names the connection, its kind, its address and the
  cause. The password never shows in it:

  ```text
  level=ERROR msg="the core stopped" error="start failed: connection \"segments\" (valkey at valkey.example.com:6379) did not connect, error=timeout: the start-up check did not pass: no answer within the bound: check the route to the address, the firewall and the connect timeout"
  ```

- It also holds for the exporters and segment stores that use the connection: a pod is never ready before its segment
  store is reachable.
- Only an error that waiting cannot cure ends the wait at once and fails the start: a refused login (`auth`), a TLS
  certificate that does not verify (`tls`) or a command that the ACL of the user forbids (`permission`, `NOPERM`). Everything else is tried again until `startTimeout`: a refused connection,
  a reset, a server that answers `LOADING` while it reads its data. The error line names the last cause.
- TLS turned on against a server that speaks plain text shows as a timeout: it fails at `startTimeout`, not at once.
- `startup: fail` is gone: a file with it is refused. Write `wait`, which does the same.

A `/livez` that answers 503 for a long wait makes Kubernetes restart the pod. Keep the `startupProbe` on `/startupz`: it
answers 503 during the wait, and the liveness probe starts only after it passed. `periodSeconds` times
`failureThreshold` must cover `startTimeout` plus a margin. For `startTimeout: 60s`:

```yaml
startupProbe:
  httpGet: {path: /startupz, port: 1031}
  periodSeconds: 2
  failureThreshold: 40   # 80 s, above startTimeout 60s plus a margin
```
