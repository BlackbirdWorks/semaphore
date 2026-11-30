# Control-plane polling

The relay learns what to serve from one small document, the [manifest](manifest-and-documents.md), that
[`semaphore-cli publish`](../tooling/publish.md) writes to S3 or a directory. The relay polls it, fetches the objects
that changed, checks each against its checksum, and applies them with [live reload](live-reload.md). It never lists a
bucket and never sends `HeadObject`.

This page describes the published way. In the direct way the relay lists your buckets and computes this manifest itself: see
[flag sets from your buckets](../relay-proxy/flag-sources.md) and [two ways to run](../relay-proxy/direct-or-published.md).

## Example

```yaml
version: 2
connections:
  control:
    type: s3
    region: eu-west-1
    bucket: acme-flags
controlPlane:
  connection: control
  stateDir: /var/lib/semaphore/state
  manifest:
    key: manifests/stable.yaml
    channel: stable
    pollInterval: 60s
```

- `manifest.key` and the `key` of every object are absolute keys in the bucket, as the publisher wrote them. The
  relay never adds a prefix. A key that is empty or starts with `/` is not requested.
- Every key and default is in the [schema reference](../reference/schema.md); the poll settings are below.

| Setting | What it does | Default |
|---|---|---|
| `controlPlane.manifest.pollInterval` | Time between polls (at least `1s`) | `60s` |
| `controlPlane.manifest.jitter` | Random spread of each wait, as a fraction (at least 0, less than 1) | `0.1` |
| `controlPlane.manifest.maxObjects` | Most objects a manifest may list; a bigger manifest is rejected whole | `20000` |
| `controlPlane.manifest.channel` | The channel to read; it must equal the one in the manifest | `stable` |
| `controlPlane.stateDir` | Directory that keeps the last good content over a restart | none |

## Request budget

The relay reads the control plane with a small, fixed number of store requests. The number depends on the poll
interval and the number of replicas. It does not depend on the number of flags, flag sets, API keys, source objects or
buckets.

### Rules

- Each replica sends one conditional `GET` of the manifest per poll interval for each manifest (`C`, normally 1). The
  store answers `304 Not Modified` when nothing changed. Nothing else is sent: no `LIST`, no `HEAD`, no object `GET`.
- With the optional [event accelerator](../relay-proxy/event-accelerator.md), a notification of the manifest adds at most one
  conditional `GET` of the manifest per `minInterval`. The polling above stays as it is.
- A new generation costs the manifest `GET` plus one `GET` for each source object whose checksum changed (`K`).
- A start with no saved state costs the manifest `GET` plus one `GET` for each listed object (`N`), 4 at a
  time by default (16 at most). A start with a current [state directory](../relay-proxy/bootstrap-config.md#controlplane) costs the
  conditional manifest `GET` only.
- A reload of the bootstrap file that changes nothing in the control plane costs no request.
- A `304` is billed by the store as a `GET`. It is small on the wire.

The default poll interval is 60 s (`controlPlane.manifest.pollInterval`, or `poll.interval` of the connection). It
varies by +/-10 % (`jitter`), so the numbers below are means.

### Inputs

<!-- budget: inputs -->
| Input | Value |
|---|---|
| Poll interval in seconds (`I`) | 60 |
| Minutes in a month (30 days) | 43200 |
| Price of 1000 `GET` requests in USD | 0.0004 |

The price is the list price of S3 Standard `GET` requests at the time of writing. Check the current price of your
provider.

### Steady state

A replica sends `60 / I` requests per minute, that is 1 at the default interval. The fleet sends `R` times that.

<!-- budget: fleet -->
| Replicas (`R`) | Requests per minute | Requests per day | Requests per month | Cost per month in USD |
|---|---|---|---|---|
| 1 | 1 | 1440 | 43200 | 0.02 |
| 10 | 10 | 14400 | 432000 | 0.17 |
| 50 | 50 | 72000 | 2160000 | 0.86 |
| 200 | 200 | 288000 | 8640000 | 3.46 |

The same numbers for one replica at other intervals. Halving the interval doubles every number.

<!-- budget: interval -->
| Poll interval in seconds | Requests per minute | Requests per month |
|---|---|---|
| 30 | 2 | 86400 |
| 60 | 1 | 43200 |
| 120 | 0.5 | 21600 |
| 300 | 0.2 | 8640 |

### A generation change

A new generation costs the manifest `GET` (it answers `200` instead of `304`) plus one `GET` for each changed object
(`K`), once per replica. A replica waits a random delay of up to 5 s before it fetches, so replicas do not fetch at the
same instant. For example 10 replicas and 5 changed objects send 50 object requests once.

### Start of a replica

<!-- budget: start -->
| Situation | Requests per replica | With `C` = 1 and `N` = 5 |
|---|---|---|
| No saved state | `C + N` | 6 |
| Current state directory | `C` | 1 |

### Check it with the request metric

In steady state `semaphore_s3_requests_total{operation="get",result="not_modified"}` of the control-plane connection
grows by one per interval and replica. See [connections](connections.md#request-metric) for the labels.

### Pickup latency

The time from a publish to the new content on a replica, for a poll that works, is at most the interval plus the
jitter plus the fetch delay, before the download. A failed request or a retry makes it longer.

<!-- budget: latency -->
| Part | Seconds |
|---|---|
| Poll interval | 60 |
| Jitter (10 %) | 6 |
| Fetch delay (at most) | 5 |
| Total before the download | 71 |

## Limits

| Limit | Value | When exceeded |
|---|---|---|
| Objects in a manifest | 20000 (`maxObjects`) | The manifest is rejected whole |
| Manifest size | 16 MiB | The manifest is not read; the previous one stays |
| Object size | 16 MiB, and the `size` the manifest lists | The object is not requested, or fails with `size-mismatch` |
| Sum of the object sizes | 1 GiB | The manifest is rejected whole |
| Request timeout | 60 s | The request fails |
| Concurrent object downloads | 4 (at most 16) | |

## What happens on a failure

The relay keeps serving the previous content and reports the reason in `/info`. Logs and status carry object names and
reason codes only, never object bytes, keys or store error text.

| Failure | Result |
|---|---|
| Manifest unreachable, 5xx, 403, throttled, timeout | The previous content stays. The wait before the next poll grows up to 5 min, never below the regular wait |
| Manifest deleted (404) | Same, result `not_found` |
| Manifest does not decode or validate, wrong channel, unsupported `apiVersion`, wrong `kind` | Rejected whole, the previous content stays |
| Lower generation, or the same generation with other content (`generation-conflict`) | Rejected and reported |
| Object missing, corrupt, wrong size or timed out | That object is `stale` (or `missing`); the others apply |

A rollback is a new, higher generation that references older objects.

A failed object is tried again on its own schedule, with waits that grow up to 5 minutes. A new generation tries all of
them at once. When an object recovers, the relay applies it at the same generation.

Object states and reasons:

| State | Meaning |
|---|---|
| `ok` | The bytes are the verified content of the listed checksum |
| `stale` | Fetching failed, but an earlier verified content of this name exists and is served |
| `missing` | Fetching failed and no content of this name was ever loaded |

Reasons: `missing` (404), `checksum-mismatch`, `size-mismatch`, `invalid-size`, `too-large`, `denied`, `timeout`,
`error`, `unknown-connection`, `invalid-key`, `not-restored`.

## Client-triggered rounds

A provider that was told of a change re-fetches with `flagConfigEtag` and `flagConfigLastModified`. A replica that has
not loaded that configuration polls its control plane at once. This costs at most one extra manifest `GET` per second
per replica, however many clients ask. A request waits at most 2 seconds, then gets what the replica has.

## State directory

`controlPlane.stateDir` keeps the last accepted manifest and its verified objects on disk. After a restart the relay
serves them at once, and one conditional `GET` of the manifest confirms them. If the store is unreachable, the saved
content is served. Without a state directory a restart is a cold start: it needs the store.

- The directory is created with mode `0700`. Use a directory the relay owns. A volume root with `lost+found` is not
  accepted: use a subdirectory.
- The relay refuses a directory that is a symbolic link, world-writable, held by another process (a lock), or not
  empty and not created by Semaphore. It then runs without a state directory and never fails to start. `/info` shows
  `State.Restore = "disabled"` and the reason (`unsafe`, `locked`, `foreign-version`, `parent-sync`, `error`).
- Do not point two relays at one directory.
- Nothing unverified is served: the relay checks every saved file against its checksum, and ignores one that fails.
- Disk use is bounded by 1 GiB of objects. A write that fails (disk full) is reported in the status and the metrics,
  and polling goes on.
- On Windows there is no lock and no directory flush: two writers can delete each other's objects.

## Metrics

All series carry the `connection` label. There is no per-object or per-flag series: per-object detail is in the status.

| Series | Meaning |
|---|---|
| `semaphore_manifest_generation{channel}` | Generation the reader holds |
| `semaphore_manifest_last_sync_timestamp_seconds` | Unix time of the last poll that confirmed the manifest; 0 when none |
| `semaphore_manifest_polls_total{result}` | Polls, by `not_modified`, `updated`, `not_found`, `too_large`, `error` |
| `semaphore_manifest_objects{state}` | Objects by `ok`, `stale`, `missing` |
| `semaphore_manifest_object_failures` | Objects that are not `ok` |
| `semaphore_manifest_backoff_failures` | Consecutive failed polls |
| `semaphore_manifest_backoff_wait_seconds` | Wait planned before the next poll |
| `semaphore_manifest_backoff_objects_waiting` | Failed objects waiting for a retry |
| `semaphore_manifest_state_saves_total{result}` | State directory writes: `ok`, `partial`, `error` |
| `semaphore_manifest_state_restore_total{result}` | Restore at start: `restored`, `partial`, `empty`, `failed`, `disabled` |

## A replica is behind

1. Compare `semaphore_manifest_last_sync_timestamp_seconds` and `semaphore_manifest_generation` with the other
   replicas and the published manifest.
2. `semaphore_manifest_polls_total{result="error"}` rising and `semaphore_manifest_backoff_failures` above 0: the store
   or the network is the problem. The replica serves what it has. Check `semaphore_s3_requests_total` by `result`.
3. `result="not_found"`: the manifest key is gone or wrong.
4. Polls are healthy but `semaphore_manifest_object_failures` is above 0: an object is `stale` or `missing`. The status
   names it with its reason.
5. After a restart during an outage, `semaphore_manifest_state_restore_total` shows `restored` (or `partial`) and the
   generation is the saved one until the store answers.
6. `semaphore_manifest_state_saves_total{result="error"}` rising: the state directory cannot be written. Polling is not
   affected, but a restart would be a cold start or serve older content.
7. A rejected manifest (`invalid`, `lower-generation`, `generation-conflict`, `channel-mismatch`) is not a failed poll:
   read the manifest outcome in the status.

See also [connections](connections.md) for the request metric.
