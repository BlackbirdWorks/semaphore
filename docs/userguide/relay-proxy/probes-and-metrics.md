# Probes and metrics

The relay answers health probes on both listeners without a key. `/info` and `/metrics` are on the `ops` listener.

```shell
curl -s http://localhost:1031/readyz
# {"ready": true, "state": "serving"}
```

## Probes

| Path | Answers 200 | Answers 503 |
|---|---|---|
| `/livez` | While the process serves. It never depends on a source | Never |
| `/readyz` | Ready. `state` is `empty`, `serving` or `degraded` | `reason` is `starting`, `waiting-for-flag-sets`, `waiting-for-segment-stores` or `shutting-down` |
| `/startupz` | The first round has ended | `reason` is `starting` |
| `/health` | `{"initialized": true}` | Never |

- The relay is ready when every source has answered once, or when `startTimeout` has passed.
- Once ready it stays ready through a source outage and serves the last good flags.
- `degraded` means a source or a file has a problem. Read `/info`.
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

## Metrics

Turn them on with `observability.metrics.enabled` (default `true`). Prometheus scrapes `/metrics` on the `ops` listener.
A scrape evaluates no flag.

| Metric | Meaning |
|---|---|
| `semaphore_config_generation` | Generation served (`layer="applied"`) |
| `semaphore_config_age_seconds` | Seconds since a look at the source last confirmed what the relay holds. Alert on it |
| `semaphore_config_reload_total` | Rounds by `result`: `applied`, `rejected`, `ignored` |
| `semaphore_flags_rejected` | Flags rejected in the running state, by `reason` |
| `semaphore_object_status` | Source files by state: `ok`, `stale`, `missing`, `pending`, `invalid` |
| `semaphore_events_dropped_total` | Evaluation events dropped, by `reason` |

Series carry connection and exporter names, never a flag, flag set or key. Set `metrics.legacyNames: true` to also
write the old `gofeatureflag_` names.

## Limits

- `/readyz` never shows an outage of a source after the start. Alert on `semaphore_config_age_seconds` instead.
- Without an `ops` listener there is no `/info` and no `/metrics`.
- `/readyz` and `/startupz` show fixed words only. Read `/info` for the sources a start still waits for.
