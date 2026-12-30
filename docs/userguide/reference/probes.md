# Probes and observability

The relay serves these probes and `/health` on its main listener, always. When it has an `ops` listener (a listener
with the role `ops` in the bootstrap file) the same probes are served there too. They need no API key, are not traced
and never contain a key, a secret or the bytes of an object. `/info` is on the `ops` listener only.

```shell
curl -s http://localhost:1031/readyz
# {"ready": true, "state": "serving"}
```

## Endpoints

| Endpoint | 200 | 503 |
| --- | --- | --- |
| `/livez` | `{"live": true}` while the process serves. Never depends on the bucket | `{"live": false, "reason": "waiting-for-connections"}` only while a `startup: wait` connection has not passed its check |
| `/readyz` | `{"ready": true, "state": "empty"}` (or `serving`, `degraded`) | `{"ready": false, "reason": "starting"}` (or `waiting-for-flag-sets`, `flag-source-unread`, `waiting-for-segment-stores`, `waiting-for-snapshot-segments`, `waiting-for-connections`, `shutting-down`) |
| `/startupz` | `{"ready": true}` once the first bootstrap round has ended and no `startup: wait` connection is awaited | `{"ready": false, "reason": "starting"}` (or `waiting-for-connections` while a `startup: wait` connection is awaited) |
| `/health` | `{"initialized": true}`, always | never |
| `/info` | The status of the relay, with a `config` section | never |

## Readiness rules

- The relay is not ready until the first round of the engine has ended (`starting`) and the first pull of the flag set
  files is complete (reason `waiting-for-flag-sets`, or `flag-source-unread` when a source failed its first read): every
  source has been read once (a source with no file counts). A source that cannot be read at all (access denied, a
  wrong bucket, unreachable) never counts. A copy in the cache directory is served at once; it makes the connection it
  came from count as read, so a restart in an outage is ready (degraded). Without a cache directory a pod whose source cannot be read is never ready, and
  with one it is ready on the saved flag sets: the cache directory is the operator's choice to serve saved flags. The relay retries with backoff.
  - **Serving and readiness are separate.** Each flag set is served as soon as its own source has loaded, also while
    `/readyz` says `503`: a client with its API key gets an answer.
  - A source that fails its first look has not been read: it is a problem in `/info`, and it keeps the relay not ready.
  - The reason is `flag-source-unread` as soon as one source failed its first read, also while other sources only wait;
    otherwise it is `waiting-for-flag-sets`.
  - Anything read of a source counts as read for good: a listing with no object, the definition of a flag set (also when
    every flag file it names is refused), or one object. A listing where no object can be read does not.
  - A source restored from the cache directory is read: at `startTimeout` the relay is ready (degraded) without waiting
    for its live listing.
  - A bad flag set file (a missing or invalid flag file, an invalid name) never keeps it waiting.
- The wait is bounded by `startTimeout` (a duration, `1m` by default, positive). When it passes while a source was
  never read, the start fails: the relay logs the cause at `ERROR` and exits with status 1, so the platform restarts it
  and shows the reason. A first load that takes longer than `startTimeout` exits too: raise `startTimeout` for a very
  large first load. A source that was read once and fails later never does this: it keeps its last good flags.
  - The body of `/readyz` and `/startupz` holds only `ready`, `state` and `reason`, fixed words, so that an
    unauthenticated caller learns no name. To see the sources that have not answered (a connection and a prefix, at
    most ten), read `waitingFor` and `incompleteSources` in `/info` on the `ops` listener.
  - Until the source answers, the clients of its flag sets get `401` from this replica, as for an unknown key, unless the
    cache directory restored the flag set: it is served as it was saved.
  - A source that cannot be listed is logged once (`ERROR` while it was never read, else `WARN`), and `/info` shows `startTimedOut: true` from the moment the start deadline cut or ended the wait, for the rest of the life of the process (it does not clear when the sources come up; `incompleteSources` does).
- A generation that uses dynamic segments waits for the first dial of each segment store (`waiting-for-segment-stores`),
  at most `timeouts.connect` of the connection (5 seconds when unset), and never beyond `startTimeout`. A store that is down counts as an outcome: it
  does not keep the relay out of rotation, and its segments answer by their failure policy. Set
  `segments.waitForStores: false` in the [bootstrap file](../relay-proxy/bootstrap-config.md#segments) to skip the wait.
- With `server.inProcessEvaluation` on, `/readyz` also waits for the snapshot segments that the flags of the served flag sets need inlined: the relay is ready once each has completed its first pull and the flag sets are built with its members, so the first configuration answer after ready already carries them. It also holds with `segments.waitForStores: false`, which only skips the wait for the first dial of the segment stores. The wait ends at `startTimeout`, and does not apply to a segment whose store failed its first dial or whose flags are refused for another reason (a public flag set, a lookup segment). A connection with `startup: wait` fails the start at `startTimeout` as before, and one with `startup: skip` (the default) does not hold the relay. A flag set that is loaded later and uses a snapshot segment that is not loaded yet does not make a ready relay unready: readiness is about the start. The reason is `waiting-for-snapshot-segments`.
- `startup: skip` (the default, accepted on every connection type) does not wait: the start-up check only logs its line.
- A valkey or redis connection with `startup: wait` holds `/livez` and `/startupz` at 503 `waiting-for-connections` until its start-up check passed.
- `/readyz` gives the same reason once every flag source has been read. Before that it can name `starting`, `waiting-for-flag-sets` or `flag-source-unread`.
- The check is tried again after every failure that waiting can cure: a refused connection, DNS, a timeout, a reset, `LOADING`, `CLUSTERDOWN` and any other answer.
- Only a refused login, a failed TLS verification and a command that the ACL forbids (`NOPERM`) end the start at once: waiting does not cure them. The error names the last cause.
- When the check did not pass inside `startTimeout`, the relay exits with status 1.
- `startup: fail` is gone: use `wait`.
- Once ready the relay stays ready through any later bucket outage and serves the last known good content.
  Staleness shows in `/info` and the metrics, never in `/readyz`.
- A relay with zero flag sets is ready (`empty`). A stale or missing object, a rejected flag, a degraded or pending
  flag set, an invalid flag set file, or a source that failed after it was read once makes the state `degraded`, never unready.
- With a cache directory a restart serves the saved flag sets at once. A store that is down fails its first look, but
  its saved flag sets count as read, so the relay is ready (degraded).
- `shutting-down` is answered first on shutdown and stays until the process exits. The relay keeps serving during the
  drain delay, see [Shutdown in Kubernetes](#shutdown-in-kubernetes).

## `/info` config section

| Field | Content |
| --- | --- |
| `generation`, `snapshot` | Applied generation and the local swap counter |
| `flagSources` | The flag set files: last look (`lastPass`), `passes`, `failures`, `lastError`, the `objects` served, the `invalid` files with their reason and uncapped `invalidCount`, the sources still waited for (`waitingFor`), the sources that could not be listed (`incompleteSources`), `startTimedOut`, the counts of flag sets and flags, see [flag sets from your buckets](../relay-proxy/flag-sources.md#see-what-the-relay-holds) |
| `requestLimits`, `eventAccelerator` | Per connection request limit and its refused count; the [event accelerator](event-accelerator.md) state |
| `kubernetesWatches` | Per `kubernetesConfigMap` connection with a watch: its `state` (`off`, `starting`, `watching`, `retrying`, `polling-only`, `stopped`), the `reason` it does not watch, its counts (events, streams, stale reads) and `insecureTls`, see [The watch](../integrations/retrievers/kubernetes-configmap.md#the-watch) |
| `mongodbWatches` | Per `mongodb` connection: its `state` (`off`, `starting`, `watching`, `retrying`, `polling-only`, `not-available`, `stopped`), the `reason` it does not watch (`forbidden`, `standalone`, `unavailable`) and its counts (events, streams, received), see [The watch](../integrations/retrievers/mongodb.md#the-watch) |
| `insecureTls` | In each `mongodbWatches` entry: `true` when the connection sets `tls.insecureSkipVerify: true`, which turns the check of the server certificate off. The relay logs one warning at the start for it, see [The watch](../integrations/retrievers/mongodb.md#the-watch) |
| `incremental` | Per connection of a store that reads only what changed (for example `dynamodb` and `postgresql`), the state of each file: `lastFullReason`, `fullReads`, `deltaReads`, `deltaUnavailable`, `itemsWithoutUpdate`, `futureItems`, `unreadableItems` and more. Counts only. See [DynamoDB](../integrations/retrievers/dynamodb.md#how-a-poll-reads) |
| `lastReload`, `lastApplied`, `lastRejected` | Rounds with outcome, code, generation and time. `lastRejected` stays until a later round is applied |
| `reloads` | Rounds by outcome |
| `staleness` | Last confirmation by the bucket, last successful reload, age in seconds |
| `flagSets` | Per flag set: state `ready`, `degraded` or `pending`, problems, flags, API key count, rejected flags, and `segments` (static and dynamic counts, `conflicts` and `conflictCount` for [a name defined twice](segments-static-formats.md#a-name-defined-twice), `dynamicStates` including `snapshots` and `lookups` SDK metadata `format`, `formatUnsupported`, `mismatches`; lookup segments refused for an unsupported format count in `storeError`) |
| `segmentStores` | Each connection that serves segments: `name`, `kind`, `state` (`idle`, `connecting`, `connected`, `error`, `closed`) |
| `segmentBindings` | `live` bindings, per connection the `snapshot` sets by state with their `members`, and in `lookups` each lookup segment: `connection`, `name`, cached `entries` and the `breaker` in force (`enabled`, `failures`, `cooldown`) |
| `objects` | State, reason, checksums, rejected flags and `kept` (rejected flags still served from an earlier version), and `warnings`, a count of the flags that are accepted with a setting that cannot work, such as a progressive rollout whose end date is not after its initial date, or an experimentation window that ends before it starts (it serves the default value, as in GO Feature Flag). `/info` shows the count only: neither the flag name nor the reason is listed there or logged |
| `unknownFields` | When non-zero: `kind`, `count` and bounded `fields` paths |
| `state` | The cache directory: `enabled`, `lastSaveError`, `saves`, `saveErrors`, `keptFlags` |
| `withdrawn`, `pendingRestart`, `disabledAdminKeys` | Removed flag sets, settings that wait for a restart, disabled admin keys |

The free text of a failure is not served, because it can quote the content of an object: `/info` shows closed codes and
the text is in the logs.

## Metrics

Series are labelled by closed lists and by connection or exporter names of the bootstrap file, never by a flag, flag set,
member, key or id. A scrape evaluates no flag.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `semaphore_config_generation` | `layer` (`applied`, `received`) | Generation served, and the last generation handed to the engine |
| `semaphore_config_snapshot` | | Local swap counter |
| `semaphore_config_reload_total` | `result` (`applied`, `rejected`, `ignored`) | Reconcile rounds |
| `semaphore_config_last_success_timestamp_seconds` | | Unix time of the last applied round, 0 when none |
| `semaphore_config_age_seconds` | | Seconds since a look at the bucket last confirmed what the relay holds |
| `semaphore_config_pending_restart` | | Settings that changed and need a restart |
| `semaphore_resource_count` | `kind` (`flagset`, `object`, `dynamicSegment`, `unresolvedSegment`), `state` | Resources by state |
| `semaphore_resource_status` | `kind`, `name`, `state` | 1 for a resource that is not ready, at most 100 per kind |
| `semaphore_flag_rejected_total` | `reason` (`kept`, `dropped`) | Flags rejected at load, counted once: `kept` serves the last valid definition, `dropped` had none. `rate()` shows new rejections |
| `semaphore_flags_rejected` | `reason` (`kept`, `dropped`) | Rejected flags in the running generation. Alert on it for "still rejected" |
| `semaphore_object_status` | `state` (`ok`, `stale`, `missing`, `pending`, `invalid`) | Source objects by state. An object with a rejected flag is still `ok` |
| `semaphore_object_oldest_unapplied_age_seconds` | | Seconds since the oldest object that is not `ok` left that state, 0 when all are `ok` |
| `semaphore_config_unknown_fields` | `kind` (`flags`, `segments`) | Unknown fields in accepted flag files and segments files |
| `semaphore_config_encoded_bytes` | | Bytes held by the stored encodings of object and array values, see [Performance](performance.md) |
| `semaphore_config_state_snapshots_waiting` | | Snapshots that wait for the engine before the cache directory is written. A number that keeps growing means the engine stalls |
| `semaphore_config_state_objects_indexed_total` | | Objects visited to find the content the runtime holds when the cache directory is written: about one per served object and write |
| `semaphore_config_refresh_waiting` | | Refresh calls that wait for the next look at the bucket. A number that keeps growing means the store answers slowly |
| `semaphore_flag_compiled_queries` | | Query texts whose compiled form is kept for rules that were not validated. The relay validates what it loads: expect zero |
| `semaphore_flag_parsed_queries` | | Parsed nikunjy queries kept for the loaded flags. A reload that drops flags releases their texts |
| `semaphore_flag_validated_queries` | | Query texts whose compiled form is kept for the validated flags. Flags that share a query text share one entry; a reload that drops flags releases their texts |
| `semaphore_flag_scheduled_flags` | | Flags with a scheduled rollout whose flag at a step is kept |
| `semaphore_flag_queries_compiled_total` | | Times a query text was compiled since the relay started: once per text while a loaded flag keeps it, however many flags and evaluations use it |
| `semaphore_flag_queries_parsed_total` | | Times a nikunjy query text was parsed since the relay started |
| `semaphore_connection_requests_refused_total` | `connection` | Requests of a connection that were not made because its `maxRequestsPerSecond` was reached. The same count is `requestLimits[].refused` in `/info` |
| `semaphore_config_summaries_total` | | Status summaries built, one per swapped runtime. A scrape evaluates no flag, so its cost does not grow with the number of flags |
| `semaphore_segment_lookups_total` | `connection`, `result` (`hit`, `miss`, `coalesced`, `short_circuited`, `unknown`, `oversized`, `absent`) | Lookups of the `lookup` mode |
| `semaphore_segment_lookup_duration_seconds` | `connection` | Histogram of one resolver call |
| `semaphore_segment_unknown_total` | `connection`, `reason` (`none`, `store`, `circuit_open`, `waiting`, `not_loaded`, `unanswered`, `overdue`, `timeout`, `unsupported_format`, `concurrency_limit`) | Lookups that stayed unknown, by why. `concurrency_limit` is a lookup refused by [`concurrency.limit`](../configure-flags/segments-dynamic.md#limit-on-lookup-calls): it was not sent and the store did not fail (it also counts as `short_circuited`). `timeout` is a store that did not answer in time (alert on it apart from `store`, an answer with an error); `waiting` is a request that left; `unsupported_format` is metadata whose format this relay does not support |
| `semaphore_segment_store_calls_total`, `semaphore_segment_store_failed_calls_total` | | Calls of the resolvers to the stores (a lookup that the cache answers makes none), and those that failed or did not answer in time. A store that answers an error or not at all moves the failed counter and `reason="store"` or `reason="timeout"`; alert on those, the breaker state and the connection health |
| `semaphore_segment_breaker_transitions_total` | `to` (`open`, `half_open`, `closed`) | Transitions of the circuit breakers |
| `semaphore_segment_breaker_state` | `connection`, `state` (`open`, `half_open`) | Segments whose breaker is in that state now |
| `semaphore_segment_store_state` | `connection`, `state` | 1 for the state of each store connection |
| `semaphore_segment_dynamic` | `status` (`healthy`, `store_error`) | Served dynamic segments by health |
| `semaphore_segment_snapshot_sets`, `semaphore_segment_snapshot_members`, `semaphore_segment_bindings` | `connection`, `state` (`loaded`, `stale`, `missing`, `never_loaded`) on the first | Sets, members and bindings of the `snapshot` mode |
| `semaphore_segment_unsupported_format` | `connection` | Segments whose metadata format the relay does not support |
| `semaphore_segment_reconnects_total` | `connection`, `result` (`started`, `succeeded`, `failed`) | Only for a `valkey` connection: reconnects that the relay runs off the request path after lookups could not open a lost connection under their `lookupTimeout`. A reconnect ends `succeeded` when the store answers the replayed lookups, `failed` when `timeouts.connect` ends first or the relay stops. A store that is down shows `failed` growing by about one every `timeouts.connect` (the circuit breaker holds the lookups back in between); a store that is back shows `succeeded`, and an open circuit breaker then lets the next lookup through at once instead of at the end of its cool-down |
| `semaphore_segment_dax_requests_total`, `semaphore_segment_dax_failures_total`, `semaphore_segment_dax_bypassed_lookups_total` | `connection`, `class` (`timeout`, `unavailable`, `server`, `protocol`) on the failures | Only for a DynamoDB connection with `daxEndpoint`: requests sent to the DAX cluster, calls to DAX that failed by class (a call that needs more than 100 keys sends several requests), and lookups that read the table instead because the version of their segment changed lately |
| `semaphore_segment_named_lookups_total`, `semaphore_segment_named_unknown_total`, `semaphore_segment_named_overflow_total` | `segment`, `result` or `reason` | Off unless `observability.metrics.perSegmentLabels` is `true`: lookups by segment name, at most `maxSegmentLabels` names (default 100), the others under `segment="other"` |

The look at the flag set files, the S3 requests and the exporters have their own metrics (`semaphore_flagsource_*`,
`semaphore_s3_requests_total`, `semaphore_exporter_*`). The served generation is
`semaphore_config_generation{layer="applied"}`.

A request that reaches dynamic segments writes one span `segmentLookups` when tracing is on
(`observability.tracing.otlpEndpoint`), as a child of the evaluation span. It carries `semaphore.segment.connections`,
`semaphore.segment.lookups`, `semaphore.segment.unanswered` and `semaphore.segment.result` (`answered`, `unanswered`,
`timeout`, `failed`), and no id.

## Reload log line

Every reload writes one `runtime reload` line, and an unchanged poll writes none.

- Applied (info): `outcome=applied`, `generation`, `snapshot`, `flagsets.created|updated|deleted`,
  `flags.created|updated|deleted`, `objects.ok|stale|missing|pending|invalid`, `rejected` and `duration`.
- Rejected (warn): `outcome=rejected`, `generation`, a stable `code` and the `detail`. The running generation stays.
  `detail` is free text and can quote the content of an object.

Lines never carry an API key or an admin key. When the unknown-field count of a document kind changes, the relay writes
`"unknown fields in flag files and segments files"` (warn, with `kind`, `count`, `fields`), and
`"unknown fields cleared in flag files and segments files"` (info) when it returns to zero.

## Admin key equal to a flag-set key

Flag-set keys are given to clients and are not secrets, so such a key must never become an admin credential. A key that
is both an admin key and an API key of a flag set grants **nothing** while the collision exists:

- The key answers `401` as an API key and as an admin key, with no hint in the response. The other keys work.
- The generation is still applied, and the relay stays ready.
- The flag set reports the problem `admin-key-collision` in `/info` (state `degraded`) and in
  `semaphore_resource_status`. `config.disabledAdminKeys` counts the disabled admin keys.
- One `ERROR` line names the flag set and never the key.

If every admin key is disabled, the relay still serves flags and the admin endpoints answer `401` until the bootstrap
file or the flag set file is fixed. A reload of the bootstrap file (`SIGHUP`) that rotates the admin key makes the
flag-set key route again.

## Kubernetes

The simple default is the main port (1031 here):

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

What each probe is for:

- `startupProbe` on `/startupz` is up as soon as the bootstrap file is applied and no `startup: wait` connection is
  awaited.
  - It does not wait for the sources: a source that is never read ends the process itself at `startTimeout` (exit
    status 1).
  - During a `startup: wait` it answers 503 like `/livez`.
  - So `periodSeconds` times `failureThreshold` must cover `startTimeout` plus a margin (`2 s` times `60` is `120 s`,
    enough for `startTimeout: 60s`).
- `readinessProbe` on `/readyz` keeps a pod out of the Service until every flag source has been read once.
  - At `startTimeout` (`1m`) the relay exits instead.
  - The time counts from the moment the relay is built, after the bootstrap file is loaded.
  - The first dial of a segment store is bound by the same deadline. One that starts after it does not hold `/readyz`.
  - The engine's first round can add a little.
- `livenessProbe` on `/livez` never depends on a source. Its only 503 is the wait for a `startup: wait` connection, which the
  startup probe covers.

To keep the probes off the client port, define an `ops` listener and use its port (1032 here) in the same places.

Use `/livez` for liveness: it never fails because a bucket is down, so a storage outage does not restart the
relay.

## Shutdown in Kubernetes

On `SIGTERM` the relay fails `/readyz` (503 `shutting-down`) and keeps serving for `server.shutdown.drainDelay`, so load
balancers stop sending traffic before the listeners close. `/livez` keeps answering 200 all along, so the kubelet does
not restart a pod that is shutting down. Then the requests in flight finish (within `server.shutdown.timeout`, default
`15s`), then the exporters send what they hold (each within its own `drainTimeout`, default `10s`), then everything
else stops. See the [bootstrap file page](../relay-proxy/bootstrap-config.md#shutdown).

- Set `terminationGracePeriodSeconds` to at least
  `drainDelay + timeout + longest exporter drainTimeout + 3 seconds` (the last OpenTelemetry flush, when a collector
  does not answer) plus a margin (for example 10 seconds), or the kubelet sends `SIGKILL` first. With
  `SEMAPHORE_SHUTDOWN_DRAIN_DELAY=10s` and the defaults: 10 + 15 + 10 + 3 = 38, plus 10 seconds of margin:
  `terminationGracePeriodSeconds: 48`.
- A `preStop` hook is not needed: the drain delay does what a `sleep` in `preStop` does.
- The window of the exporters and notifiers does not come out of `timeout`: a request that uses the whole timeout leaves the
  exporters their `drainTimeout`. What a destination that does not answer cannot take by then is counted as `drain`
  drops, see [Shutdown](../relay-proxy/bootstrap-config.md#shutdown).
- A shutdown that ends in the hard stop exits with status 1. A notifier call cut alone exits with 0 and logs a warning.

```yaml
spec:
  terminationGracePeriodSeconds: 48
  containers:
    - name: semaphore
      env:
        - {name: SEMAPHORE_SHUTDOWN_DRAIN_DELAY, value: "10s"}
```
