# Runbook

For each case: what you see, where to look, and what to do. Every metric, field and log message here exists in the
code, and a test checks it. The metrics are on the [probes page](probes.md#metrics), the fields of `/info` on the same
page.

Where a step needs the text of a failure, read the logs: `/info` shows closed codes only.

## The store is not reachable

The relay keeps serving the last good content. `/readyz` stays ready, see the [readiness rules](probes.md#readiness-rules).

| Where | What to look for |
|---|---|
| Metric | `semaphore_config_age_seconds` grows. `semaphore_flagsource_pass_failures_total` grows. `semaphore_s3_requests_total` shows `result` values other than `ok` and `not_modified`. |
| `/info` | `config.staleness.ageSeconds` grows, `config.staleness.lastConfirmed` stops moving. `config.flagSources.lastError` holds the closed reason and `config.flagSources.failures` grows. |
| Log | `"flag source: the pass failed, the previous state stays"`, and `"flag source recovered"` when it works again. |

What to do:

- Fix the store, the credentials or the network. The relay looks again by itself, with a growing delay that is capped
  (5 minutes), and recovers without a restart.
- Alert on `semaphore_config_age_seconds`, not on `/readyz`.
- A replica that restarts during the outage serves the saved state at once when `cacheDir` is set and holds a valid
  saved generation. Without one it has no flag sets from that store, and its clients get `401` until the store is back.
- A store that fails its first look (usually IAM) keeps `/readyz` at `flag-source-unread`, with the cause in the
  `ERROR` log and the store as a problem in `/info`. A store that does not answer keeps `/readyz` at
  `waiting-for-flag-sets`. When `startTimeout` (one minute by default, counted from the moment the relay is built)
  passes with a store never read, the relay exits with status 1.

## A flag set file is invalid

The flag set keeps its last good version, or is not served if it never had one. The other flag sets go on.

| Where | What to look for |
|---|---|
| Metric | `semaphore_flagsource_invalid_files` is above 0 (uncapped total). |
| `/info` | `config.flagSources.invalidCount` gives the uncapped total. `config.flagSources.invalid[]` lists the first 20 with `file`, `reason`, and `keptPrevious`. |
| Log | `"flag data: a flag set file is not usable"` (at `error` immediately for invalid, missing, or conflicting `apiKeys`, or at `warn` for other invalid files), with the reason. `"flag data recovered"` when it is fixed. |

What to do:

- Read the `reason`: a parse error, an unknown connection, a missing flag file, a name or API key that another file
  holds. The full list is in [flag sets from your buckets](../relay-proxy/flag-sources.md#what-happens-on-an-error).
- Fix the file or put the old one back. The relay picks it up at the next look.
- A flag file that the flag set file names must exist before the flag set file: write the flag file first.

## A change is rejected by the engine

The relay keeps the held generation.

| Where | What to look for |
|---|---|
| Metric | `semaphore_config_reload_total{result="rejected"}` grows. |
| `/info` | `config.lastRejected` has `code`, `generation` and `at`. |
| Log | `"runtime reload"` at level warn with `outcome=rejected` and the `code`. `"flag data: the pass cannot be applied, the previous generation stays"` |

Codes of a rejected round: `invalid-content`, `stale-generation`, `build-failed`, `vetoed`.

What to do:

- `invalid-content` or `build-failed`: read the `detail` in the log, fix the file that changed, and save it again.
- Check a flag file before you upload it with `semaphore-cli lint`, and the bootstrap file with `semaphore-cli config validate`.

## Unknown fields in flag files

Flag files and segments files with fields from a newer schema or misspelt field names are not rejected, and their
unknown fields are counted:

| Where | What to look for |
|---|---|
| `/info` | `config.unknownFields` lists each file `kind` (`flags`, `segments`) with `count` and the first `fields` paths when non-zero. |
| Metric | `semaphore_config_unknown_fields` gives the count per `kind`. |
| Log | A warning when the count for a kind changes above zero, and an info line when it returns to zero. |

What to do:

- Run `semaphore-cli lint` against a flag file to locate and fix misspelt keys, or confirm whether the relay needs an
  upgrade for a newer schema field.
- Note: flag files in TOML format are not inspected for unknown fields and report 0.

## `pendingRestart` does not go away

A setting of the bootstrap file changed, and the relay does not apply it in place.

| Where | What to look for |
|---|---|
| Metric | `semaphore_config_pending_restart` is above 0. |
| `/info` | `config.pendingRestart` lists the names of the settings (never their values). |
| Log | `"reload queued"` after `SIGHUP`, then `"runtime reload"`. |

What to do:

- Restart the process. A reload cannot clear the list, because the settings it names apply only at the start.
- If the change was a mistake, put the old value back and send `SIGHUP`: the list is the difference with the file the
  process started with, so it empties.
- The table of settings that apply live is in [the bootstrap file reference](../relay-proxy/bootstrap-config.md#reload-of-each-setting).

## Rotate an API key

A flag set file can hold several keys, so a key rotates without a gap. Each replica looks at the bucket by itself, so
replicas change at different times.

1. Add the new key to `apiKeys` of the flag set file and save it.
2. Wait until every replica serves it: `config.flagSources.lastPass` of `/info` is later than your change on each
   replica. A replica that has not looked yet answers `401` to the new key.
3. Move the clients to the new key. Keep the old key in the file until every client has moved.
4. Remove the old key from the file. The old key answers `401` at the next look.
5. Check `config.flagSets[].apiKeys` (the number of keys) and that `config.flagSets[].problems` is empty. A key that two
   flag sets hold is reported as `duplicate-key`, and the later flag set loses it.

An admin key rotates in the bootstrap file: add the new reference, send `SIGHUP`, remove the old one, send `SIGHUP`.
A key that is both an admin key and a flag-set key is disabled: `config.disabledAdminKeys` counts these.

## Roll back

Put the old file back in the bucket. With S3 versioning on, restore the previous version of the object.

1. Restore the flag file or the flag set file that you want back.
2. Check `config.flagSources.lastPass` on the replicas, and `config.lastApplied`.

## Try a change on a few replicas

Run a change on a few replicas first, then give it to everyone.

1. Give the canary replicas their own source in the bootstrap file, for example `{connection: flags, prefix: canary/}`,
   and keep the other replicas on `flagsets/`.
2. Save the changed flag set files under `canary/`. Only the canary replicas move.
3. Watch the canary group. To drop the change, delete the files under `canary/`.
4. To give the change to everyone, save the same files under `flagsets/`.

## The cache directory does not save

| Where | What to look for |
|---|---|
| Metric | `semaphore_flagsource_state_saves_total{result="error"}` grows. |
| `/info` | `config.state.lastSaveError` is not empty, and `config.state.saveErrors` grows. |
| Log | `"cache directory: save failed, polling goes on"`. |

The relay keeps serving. Fix the disk or the permissions of the directory ([security](../relay-proxy/security.md#cache-directory)).
At the start, `"cache directory: the cached copy of the flag data is corrupt, starting empty"` says the saved copy was not used and the
relay read the store.

## Segment store outages

A dynamic segment reads a Valkey or Redis store. The relay stays ready while the store fails, and evaluations answer by
the [outage policy](../configure-flags/segments-dynamic.md#what-happens-when-the-store-is-down).

| Symptom | Where to look |
|---|---|
| Lookups answer `STORE_ERROR`, a loaded snapshot answers `STALE` | `semaphore_segment_dynamic{status="store_error"}` and `semaphore_segment_store_state`. `/info`: `config.segmentStores[].state`. Log: `"a segment store fails"` once, `"a segment store works again"` once |
| Lookups are short-circuited without a call to the store | `semaphore_segment_breaker_state{state="open"}` is above 0 and `semaphore_segment_lookups_total{result="short_circuited"}` grows. The breaker closes by itself after its cooldown when the store is back |
| Lookups answer `STORE_ERROR` while the store is well | `semaphore_segment_unknown_total{reason="concurrency_limit"}` grows and the log has `"segment lookups are over the concurrency limit of the connection"`: the relay refused them. Raise `segments.resolver.default.concurrency.limit` or add relays |
| The store accepts connections and never answers | Every evaluation still ends at its lookup timeout (`lookupTimeout` of the connection, or `segments.resolver.callTimeout` when that is shorter) plus 50 ms (`DefaultWaitGrace`). `semaphore_segment_unknown_total{reason="timeout"}` grows. Snapshots turn `STALE` after three poll intervals |
| A slow store | Below the timeout the answers are right and `semaphore_segment_lookup_duration_seconds` shifts; above it the lookups are `STORE_ERROR`. Raise `lookupTimeout` only if the store is slow by design |
| The first requests after a start answer `STORE_ERROR` | `config.segmentStores[].state` is `connecting` or `error`: the store cannot be reached from this relay |
| One snapshot is `STALE` or empty, the others are fine | `semaphore_segment_snapshot_sets{state="stale"}` or `{state="missing"}`. A set that was deleted is "nobody"; a key of the wrong type keeps the last good set (`STALE`) |
