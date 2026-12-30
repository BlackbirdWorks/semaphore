# How the relay picks up changes

The relay looks at your buckets on a timer, finds the flag set files that were added, changed or removed, and applies
them with [live reload](live-reload.md). Nothing restarts and nobody tells the relay: you only write files.

## Example

```yaml
version: 2
connections:
  flags:
    type: s3
    region: eu-west-1
    bucket: acme-flags
flagSets:
  pollInterval: 60s
  sources:
    - {connection: flags, prefix: flagsets/}
```

| Setting | What it does | Default |
|---|---|---|
| `flagSets.pollInterval` | Time between two looks (at least `1s`) | `60s` |
| `flagSets.jitter` | Random spread of each wait, as a fraction (at least 0, less than 1) | `0.1` |
| `flagSets.maxObjects` | Most objects one look may find; more fails the look | `20000` |
| `cacheDir` | Optional directory that keeps the last good content over a restart | none |

Every key and default is in the [schema reference](schema.md).

## What a look does

- It lists each source (one request for each 1000 keys).
- It reads the flag set files that changed, and the flag files they name when those changed.
- Nothing is read again when it did not change: the relay compares ETags and sizes.
- Whatever changed becomes the next generation. An unchanged bucket costs the list and the checks only.

The cost in requests depends on the poll interval and the number of replicas, not on the number of flags. A longer
`pollInterval` lowers it. The steps and a size for the request limit are in
[flag sets from your buckets](../relay-proxy/flag-sources.md#what-a-look-costs).

## How fast a change arrives

- A change is live after the next look: at most `pollInterval` plus the jitter.
- With the [event accelerator](event-accelerator.md) the relay looks as soon as S3 tells it that
  something changed; the polling stays as a fallback.
- A client that was told of a change and asks for the new configuration makes a replica that has not seen it look at
  once: at most one extra look per second and replica.

## What happens on a failure

The relay keeps serving the last good content and says why in `/info`.

| Failure | Result |
|---|---|
| The store is down, throttled or slow | The look fails, the previous content stays, the wait before the next look grows up to 5 minutes. A longer wait that the store asks for (`Retry-After`) is kept in full. When a throttling answer (429, 503, an S3 throttle code, a GitHub, GitLab or Bitbucket rate limit answer such as a GitHub 403, also to a GitHub App token renewal) asks for it, every source of that `http`, `github`, `gitlab`, `bitbucket` or `s3` connection waits, as the limit belongs to the account or host; see [troubleshooting](../relay-proxy/troubleshooting.md) |
| A flag set file is invalid | That flag set keeps its last good version, the others go on |
| The engine refuses the result | The previous generation stays, see the [runbook](runbook.md#a-change-is-rejected-by-the-engine) |

## Cache directory

By default the relay keeps everything in memory. With `cacheDir` a restarted relay serves the last good
content at once, even while the bucket is down. See [flag sets from your buckets](../relay-proxy/flag-sources.md#cache-directory).

- The directory holds API keys in clear: [security](../relay-proxy/security.md#cache-directory).
- The relay refuses a directory that is a symbolic link, world-writable, held by another process, or not empty and not
  created by Semaphore. It then runs without a cache directory.
- Do not point two relays at one directory.

## Metrics

| Series | Meaning |
|---|---|
| `semaphore_flagsource_generation` | Generation of the computed flag data |
| `semaphore_flagsource_passes_total` | Looks at the sources |
| `semaphore_flagsource_pass_failures_total` | Looks that failed, as a whole or for one source |
| `semaphore_flagsource_rereads_total`, `semaphore_flagsource_rereads_exhausted_total` | Reads that a Valkey or Redis store repeated because the value changed while it was read, and the reads that gave up after the last try |
| `semaphore_flagsource_invalid_files` | Flag set files that cannot be served as they are |
| `semaphore_flagsource_incomplete_sources` | Sources that the last look could not list: their flag sets stay as they were |
| `semaphore_flagsource_flag_sets`, `semaphore_flagsource_flags` | Flag sets and flags served |
| `semaphore_flagsource_last_pass_timestamp_seconds` | Unix time of the last look that worked, 0 when none |
| `semaphore_flagsource_state_saves_total{result}` | Cache directory writes: `ok`, `partial`, `error` |
| `semaphore_flagsource_state_restore_total{result}` | Restore at start: `restored`, `partial`, `empty`, `failed`, `disabled` |

## A replica is behind

1. Compare `semaphore_flagsource_last_pass_timestamp_seconds` and `semaphore_flagsource_generation` with the other
   replicas. A generation is not comparable between relays: compare `config.flagSources.contentChecksum` in `/info`.
   - `contentChecksum` and `flagSets` object `checksum`, `size`, `checksumHeld` and `checksumListed` exclude API keys.
     During a rolling upgrade across that change, old and new relays show different checksums for keyed flag sets until
     all replicas run the new build.
   - Matching checksums do not confirm API-key convergence: after an API-key-only rotation, a stale replica and an
     updated one show the same `contentChecksum` while accepting different keys. Verify authorization on each replica
     when keys change.
2. `semaphore_flagsource_pass_failures_total` rising: the store or the network is the problem. The replica serves what
   it has. Check `semaphore_s3_requests_total` by `result`.
3. Looks are healthy but `semaphore_flagsource_invalid_files` is above 0: a file is invalid. `/info` names it with its
   reason.
4. After a restart during an outage, `semaphore_flagsource_state_restore_total` shows `restored` (or `partial`) until
   the store answers.
5. `semaphore_flagsource_state_saves_total{result="error"}` rising: the cache directory cannot be written. Looking at
   the bucket is not affected.

See also [connections](../relay-proxy/bootstrap-config.md) for the request metric.
