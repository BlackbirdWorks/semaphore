# Probes and observability

The relay serves these probes on its API listener, or on its `ops` listener when it has one, next to `/health` and
`/info`. They need no API key and never contain a key, a secret or the bytes of an object.

```shell
curl -s http://localhost:1031/readyz
# {"ready": true, "state": "serving"}
```

## Endpoints

| Endpoint | 200 | 503 |
| --- | --- | --- |
| `/livez` | `{"live": true}` while the process serves. Never depends on the control plane | never |
| `/readyz` | `{"ready": true, "state": "empty"}` (or `serving`, `degraded`) | `{"ready": false, "reason": "starting"}` (or `waiting-for-manifest`, `waiting-for-segment-stores`, `shutting-down`) |
| `/startupz` | `{"ready": true}` once the first bootstrap round has ended | `{"ready": false, "reason": "starting"}` |
| `/health` | `{"initialized": true}`, always | never |
| `/info` | The status of the relay, with a `config` section | never |

## Readiness rules

- The relay is not ready until the first round of the engine has ended (`starting`) and the first manifest outcome is
  known (`waiting-for-manifest`): a manifest applied, even one with zero objects, or the verified copy of the state
  directory. Without either, the relay retries with backoff and stays up.
- A generation that uses dynamic segments waits for the first dial of each segment store (`waiting-for-segment-stores`),
  at most `timeouts.connect` of the connection (5 seconds when unset). A store that is down counts as an outcome: it
  does not keep the relay out of rotation, and its segments answer by their failure policy. Set
  `segments.waitForStores: false` in the [bootstrap file](bootstrap-config.md#segments) to skip the wait.
- Once ready the relay stays ready through any later S3 or manifest outage and serves the last known good content.
  Staleness shows in `/info` and the metrics, never in `/readyz`.
- A relay with zero flag sets is ready (`empty`). A stale or missing object, a rejected flag, or a degraded or pending
  flag set makes the state `degraded`, never unready.
- With a cache directory a restart during an outage is ready at once.
- `shutting-down` is answered first on shutdown and stays until the process exits. The relay keeps serving during the
  drain delay, see [Shutdown in Kubernetes](#shutdown-in-kubernetes).

## `/info` config section

| Field | Content |
| --- | --- |
| `generation`, `snapshot` | Applied manifest generation and the local swap counter |
| `reader` | The last manifest outcome (`accepted`, `invalid`, `lower-generation`, `generation-conflict`, `channel-mismatch`), its `reason` and time `at` |
| `lastReload`, `lastApplied`, `lastRejected` | Rounds with outcome, code, generation and time. `lastRejected` stays until a later round is applied |
| `reloads` | Rounds by outcome |
| `staleness` | Last confirmation by the control plane, last successful reload, age in seconds |
| `flagSets` | Per flag set: state `ready`, `degraded` or `pending`, problems, flags, API key count, rejected flags, and `segments` (static and dynamic counts, `dynamicStates`) |
| `segmentStores` | Each connection that serves segments: `name`, `kind`, `state` (`idle`, `connecting`, `connected`, `error`, `closed`) |
| `segmentBindings` | `live` bindings, and per connection the `snapshot` sets by state with their `members` |
| `objects` | State, reason, checksums, rejected flags and `kept` (rejected flags still served from an earlier version) |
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
| `semaphore_config_age_seconds` | | Seconds since the control plane last confirmed the manifest |
| `semaphore_config_pending_restart` | | Settings that changed and need a restart |
| `semaphore_resource_count` | `kind` (`flagset`, `object`, `dynamicSegment`, `unresolvedSegment`), `state` | Resources by state |
| `semaphore_resource_status` | `kind`, `name`, `state` | 1 for a resource that is not ready, at most 100 per kind |
| `semaphore_flag_rejected_total` | `reason` (`kept`, `dropped`) | Flags rejected at load, counted once: `kept` serves the last valid definition, `dropped` had none. `rate()` shows new rejections |
| `semaphore_flags_rejected` | `reason` (`kept`, `dropped`) | Rejected flags in the running generation. Alert on it for "still rejected" |
| `semaphore_object_status` | `state` (`ok`, `stale`, `missing`, `pending`, `invalid`) | Source objects by state. An object with a rejected flag is still `ok` |
| `semaphore_object_oldest_unapplied_age_seconds` | | Seconds since the oldest object that is not `ok` left that state, 0 when all are `ok` |
| `semaphore_config_unknown_fields` | `kind` (`flagSets`, `flags`, `manifest`, `segments`) | Unknown fields in accepted documents |
| `semaphore_config_encoded_bytes` | | Bytes held by the stored encodings of object and array values, see [Performance](../performance.md) |
| `semaphore_config_state_snapshots_waiting` | | Manifest snapshots that wait for the engine before the cache directory is written. A number that keeps growing means the engine stalls |
| `semaphore_config_state_objects_indexed_total` | | Objects visited to find the content the runtime holds when the cache directory is written: about one per object of the manifest and write |
| `semaphore_config_refresh_waiting` | | Refresh calls that wait for the next round of the manifest reader. A number that keeps growing means the store answers slowly |
| `semaphore_flag_compiled_queries` | | Query texts whose compiled form is kept for rules that were not validated. The relay validates what it loads: expect zero |
| `semaphore_flag_parsed_queries` | | Parsed nikunjy queries kept for the loaded flags. A reload that drops flags releases their texts |
| `semaphore_flag_validated_queries` | | Query texts whose compiled form is kept for the validated flags. Flags that share a query text share one entry; a reload that drops flags releases their texts |
| `semaphore_flag_scheduled_flags` | | Flags with a scheduled rollout whose flag at a step is kept |
| `semaphore_flag_queries_compiled_total` | | Times a query text was compiled since the relay started: once per text while a loaded flag keeps it, however many flags and evaluations use it |
| `semaphore_flag_queries_parsed_total` | | Times a nikunjy query text was parsed since the relay started |
| `semaphore_connection_requests_refused_total` | `connection` | Requests of a connection that were not made because its `maxRequestsPerSecond` was reached. The same count is `requestLimits[].refused` in `/info` |
| `semaphore_config_summaries_total` | | Status summaries built, one per swapped runtime. A scrape evaluates no flag, so its cost does not grow with the number of flags |
| `semaphore_config_reader_rejections_total` | `reason` | Manifests rejected by the reader before the engine: `channel-mismatch`, `decode`, `duplicate-name`, `generation-conflict`, `invalid`, `invalid-checksum`, `invalid-name`, `invalid-value`, `lower-generation`, `missing-value`, `signature-invalid`, `signature-malformed`, `signature-mismatch`, `signature-missing`, `signature-unknown-key`, `too-large-total`, `too-many-objects`, `unsupported-version`, `wrong-kind` |
| `semaphore_segment_lookups_total` | `connection`, `result` (`hit`, `miss`, `coalesced`, `short_circuited`, `unknown`) | Lookups of the `lookup` mode |
| `semaphore_segment_lookup_duration_seconds` | `connection` | Histogram of one resolver call |
| `semaphore_segment_unknown_total` | `connection`, `reason` (`none`, `store`, `circuit_open`, `waiting`, `not_loaded`, `oversized`, `invalid`, `unanswered`, `overdue`) | Lookups that stayed unknown, by why |
| `semaphore_segment_store_calls_total`, `semaphore_segment_store_failed_calls_total` | | Calls of the resolvers to the stores, and those that failed. During an outage the failed counter can stay at zero while lookups show `reason="waiting"`: alert on the breaker state and the connection health |
| `semaphore_segment_breaker_transitions_total` | `to` (`open`, `half_open`, `closed`) | Transitions of the circuit breakers |
| `semaphore_segment_breaker_state` | `connection`, `state` (`open`, `half_open`) | Segments whose breaker is in that state now |
| `semaphore_segment_store_state` | `connection`, `state` | 1 for the state of each store connection |
| `semaphore_segment_dynamic` | `status` (`healthy`, `store_error`) | Served dynamic segments by health |
| `semaphore_segment_snapshot_sets`, `semaphore_segment_snapshot_members`, `semaphore_segment_bindings` | `connection`, `state` (`loaded`, `stale`, `missing`, `never_loaded`) on the first | Sets, members and bindings of the `snapshot` mode |
| `semaphore_segment_named_lookups_total`, `semaphore_segment_named_unknown_total`, `semaphore_segment_named_overflow_total` | `segment`, `result` or `reason` | Off unless `observability.metrics.perSegmentLabels` is `true`: lookups by segment name, at most `maxSegmentLabels` names (default 100), the others under `segment="other"` |

The generation the reader fetched, the S3 requests and the exporters have their own metrics (`semaphore_manifest_*`,
`semaphore_s3_requests_total`, `semaphore_exporter_*`). The served generation is
`semaphore_config_generation{layer="applied"}`.

A request that reaches dynamic segments writes one span `segmentLookups` when tracing is on
(`observability.tracing.otlpEndpoint`), as a child of the evaluation span. It carries `semaphore.segment.connections`,
`semaphore.segment.lookups`, `semaphore.segment.unanswered` and `semaphore.segment.result` (`answered`, `unanswered`,
`failed`), and no id.

## Reload log line

Every reload writes one `runtime reload` line, and an unchanged poll writes none.

- Applied (info): `outcome=applied`, `generation`, `snapshot`, `flagsets.created|updated|deleted`,
  `flags.created|updated|deleted`, `objects.ok|stale|missing|pending|invalid`, `rejected` and `duration`.
- Rejected (warn): `outcome=rejected`, `generation`, a stable `code` and the `detail`. The running generation stays.
  `detail` is free text and can quote the content of an object.

Lines never carry an API key or an admin key. When the unknown-field count of a document kind changes, the relay writes
`"unknown fields in control-plane documents"` (warn, with `kind`, `count`, `fields`), and
`"unknown fields cleared in control-plane documents"` (info) when it returns to zero.

## Admin key equal to a flag-set key

Flag-set keys are given to clients and are not secrets, so such a key must never become an admin credential. A key that
is both an admin key and an API key of a flag set grants **nothing** while the collision exists:

- The key answers `401` as an API key and as an admin key, with no hint in the response. The other keys work.
- The generation is still applied, and the relay stays ready.
- The flag set reports the problem `admin-key-collision` in `/info` (state `degraded`) and in
  `semaphore_resource_status`. `config.disabledAdminKeys` counts the disabled admin keys.
- One `ERROR` line names the flag set and never the key.

If every admin key is disabled, the relay still serves flags and the admin endpoints answer `401` until the bootstrap
file or the published document is fixed. A reload of the bootstrap file (`SIGHUP`) that rotates the admin key makes the
flag-set key route again.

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

Use `/livez` for liveness: it never fails because the control plane is down, so a storage outage does not restart the
relay.

## Shutdown in Kubernetes

On `SIGTERM` the relay fails `/readyz` (503 `shutting-down`) and keeps serving for `server.shutdown.drainDelay`, so load
balancers stop sending traffic before the listeners close. Then it stops within `server.shutdown.timeout` (default
`15s`), see the [bootstrap file page](bootstrap-config.md#shutdown).

- Set `terminationGracePeriodSeconds` to at least `drainDelay + timeout` plus a margin (for example 10 seconds), or the
  kubelet sends `SIGKILL` first. With `drainDelay: 10s` and the default timeout: `terminationGracePeriodSeconds: 35`.
- A `preStop` hook is not needed: the drain delay does what a `sleep` in `preStop` does.
- A shutdown that ends in the hard stop exits with status 1.

```yaml
spec:
  terminationGracePeriodSeconds: 35
  containers:
    - name: semaphore
      env:
        - {name: SEMAPHORE_SHUTDOWN_DRAIN_DELAY, value: "10s"}
```
