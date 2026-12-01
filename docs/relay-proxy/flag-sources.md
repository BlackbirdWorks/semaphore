# Flag sets from your buckets

The relay reads its flag sets from your S3 buckets (or directories). You name the buckets in the
[bootstrap file](bootstrap-config.md). Under each prefix the relay finds **flag set files**, polls them, works out what
changed and serves it.

- You add, change and remove flag sets and flags by writing and deleting files.
- No restart, no extra step.
- This is how GO Feature Flag runs too.

For a first run see [getting started](getting-started.md).

## The plain form: flags

The simplest setup is one bucket of flag files and no flag set file. The `flags` section of the
[bootstrap file](bootstrap-config.md#flags) names the flag files, and the relay serves them as one flag set named
`default`. With no `apiKeys` the flag set is public, the way GO Feature Flag runs without `flagsets`.

```yaml
version: 2
connections:
  team-a: {type: s3, bucket: acme-team-a, region: us-east-1}
flags:
  sources:
    - {connection: team-a, prefix: flags/}          # every .yaml, .yml, .json or .toml below it, in key order
    - {connection: team-a, key: shared/flags.yaml}
  segments:                                        # optional
    - {connection: team-a, key: segments/eu.yaml}
  apiKeys: [key-1]                                 # optional: none makes the flag set public
```

The relay lists and reads these files like the ones of a flag set file: a change, a new file and a removed file apply at
the next look, and a later file wins on a duplicate flag key. The rest of this page is about **flag set files**, for
several flag sets or an API key for each team. Both forms can run together: a flag set file may not be named `default`
and may not claim a key of the `flags` section.

## Example

Two buckets, one prefix each. A bucket can hold many flag sets.

```yaml
version: 2
connections:
  team-a: {type: s3, bucket: acme-team-a, region: us-east-1}
  team-b: {type: s3, bucket: acme-team-b, region: us-east-1}
flagSets:
  pollInterval: 30s
  sources:
    - {connection: team-a, prefix: flagsets/}
    - {connection: team-b}
```

A flag set file `flagsets/checkout.yaml` in `team-a`:

```yaml
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml
  - connection: team-b
    key: shared/flags.yaml
  - prefix: flags/team-a/
```

## Layouts

Several buckets: one source for each, and one flag set file can use flag files of any bucket in the bootstrap file.

Several flag sets in one bucket: one flag set file each, under the source prefix.

```text
acme-team-a/
  flagsets/web.yaml        # flag set "web", its own API keys
  flagsets/mobile.yaml     # flag set "mobile"
  flags/checkout.yaml      # flag files: outside the source prefix
  flags/search.yaml
```

- Keep flag files outside the prefix of the sources (`flags/`, not `flagsets/`), see [How the relay finds files](#how-the-relay-finds-files).
- Several flag sets may list the same flag file.

## Bootstrap keys

| Key | Default | Meaning |
|---|---|---|
| `flagSets.sources[].connection` | required | A connection of type `s3` or `file` |
| `flagSets.sources[].prefix` | whole bucket | A key prefix; a trailing slash is added |
| `flagSets.pollInterval` | `60s` | Time between two looks at the buckets, at least `1s` |
| `flagSets.jitter` | `0.1` | Random spread of the interval, from 0 up to, not including, 1 |
| `flagSets.maxObjects` | `20000` | The budget of **each source** in a look: the most objects (flag set files and flag files) it may read; more leaves that source as it is, see [Limits](#limits) |
| `flagSets.claimGrace` | `10m` | How long a flag set name, API key or public flag key that its file released stays reserved for that file, A positive duration |
| `flagSets.startTimeout` | none (waits for ever) | How long a new relay waits for every source to be listed once, see [A source that never completes](#a-source-that-never-completes) |
| `flagSets.eventAccelerator` | off | Look at once when S3 says something changed, see [event accelerator](event-accelerator.md) |
| `connections.<name>.maxRequestsPerSecond` | none | Optional cap on the requests through one connection, see [Request limit](#request-limit) |
| `controlPlane.cacheDir` | none | Optional, see [Cache directory](#cache-directory) |

- A source is a connection and a `prefix`. The word `path` is not used for S3.
- A flag set file may only use the connections that the bootstrap file names.

## The flag set file

Every object under a prefix with the extension `.yaml`, `.yml` or `.json` is a flag set file.

| Field | Default | Meaning |
|---|---|---|
| `name` | the file name without its extension | The name of the flag set: 1 to 63 characters of `a-z`, `0-9` and `-`, starting with a letter |
| `apiKeys` | none: a [public flag set](#public-flag-sets) | The API keys of the flag set, plain strings. An empty list (`apiKeys: []`) is the same as none: the flag set is public |
| `flags` | none | The flag files of the flag set, in order |
| `segments` | none | The segment files of the flag set, same entry shape as `flags` |

Each entry of `flags` and `segments` is one of:

| Entry | Meaning |
|---|---|
| `key: flags/checkout.yaml` | One file of the same connection as the flag set file |
| `connection: team-b` with `key: shared/flags.yaml` | One file of another connection of the bootstrap file |
| `prefix: flags/team-a/` | Every `.yaml`, `.yml` and `.json` file under the prefix (also `.toml` for flags), in key order |

- Each entry sets exactly one of `key` and `prefix`. Without a `connection` it uses the connection of the flag set file.
- A `prefix` entry is a directory: `flags` means `flags/`, so it does not match `flags-team-b/`. A key or prefix has no `..` or empty element, no leading slash and at most 1024 bytes. A flag set file names at most 1000 flag files and segments files.
- Unknown fields are an error, so a typo is found.
- Several files that define the same flag key: the later one wins.
- A flag set file can only use connections that the bootstrap file names. This is the security boundary: whoever writes
  a flag set file cannot make the relay read another bucket. A flag set that names an unknown connection is not served.
  > **Warning.** Any connection of the bootstrap file can be named by any flag set file. Whoever can write flag set
  > files under one source can serve every flag file that the relay can read in every configured bucket, to the
  > clients that hold the API keys the file names. Teams that must be kept apart need separate relays.
- No flag set file, no flag set: a bucket that holds flag files alone serves nothing.
- A flag file is the [flag format](../configure-flags/create-flags.md).

## How the relay finds files

- The relay lists every source recursively on each look.
- A file with another extension is ignored, and so is a file whose name starts with a dot. The relay logs the ignored
  keys once, not on every look.
- **Keep flag files out of the flag set prefix.** A flag file under a source prefix is read as a flag set file and
  fails. Use two prefixes: `flagsets/` for the sources and `flags/` for the flag files.
- A file removed from the bucket removes its flag set, and its keys, at the next look.
- **The relay keeps no state on disk.** After a restart it reads everything again from the buckets and is ready after
  the first look that succeeds. With the bucket unreachable at the start it is not ready until it is reachable.
- A `prefix` entry lists one directory of at most 1000 keys, and a flag set file may have at most 16 `prefix` entries.
  A file that goes over either, or names a prefix the store refuses to list, is invalid on its own: the others go on.

## What a look costs

Per look and per source:

- One `ListObjectsV2` request for each 1000 objects under the prefix.
- One `GET` for each flag set file that changed since the last look (the relay compares the ETag and the size from the
  list).
- One conditional `GET` for each flag file named with `key` (`304` when unchanged), and one list for each `prefix`
  entry. The files a `prefix` entry finds are read only when their list marker changed. A flag set with very many flag
  files should use a `prefix` entry.

A bucket that did not change costs the lists and the conditional requests only. A longer `pollInterval` is the way
to lower the request count.

## What happens on an error

The relay keeps serving the last good state, and never serves half of a change.

| Situation | Result |
|---|---|
| The listing of one source fails (the bucket is down or rate limited, access is denied), or a source holds more flag set files than `flagSets.maxObjects` | That source is **left exactly as it is**: its flag sets keep their last good version, no name or key is released, and nothing is removed. The other sources are looked at and updated as usual. The failure is logged once per distinct message, shown in `incompleteSources` of `/info` and counted in `semaphore_flagsource_incomplete_sources`. The relay tries again at the next interval. |
| A flag file is on a connection that is down, or a read is throttled or times out | The flag set file that names it is unreadable for that look and keeps its last good version. The flag sets that do not need that connection are updated. |
| One source passes its budget in a look: more than `flagSets.maxObjects` objects (default 20000), or 1 GiB | That source is left as it is for that look: its flag sets keep their last good version, and `incompleteSources` of `/info` names it with the reason `over-budget` (counted by `semaphore_flagsource_incomplete_sources`). **Every other source goes on and is updated in the same look.** |
| No source could be listed at all | The whole look fails. The previous state stays and the relay tries again at the next interval. The error is logged once per distinct message and shown in `/info`. Objects already read are kept, so the next look does not read them again. |
| One flag set file does not parse, is over 1 MiB, names an unknown connection, has an invalid name, names a key the store refuses (a `..` element, an empty element, a key over 1024 bytes, access denied to that object), lists more than 1000 flag files, or lists a flag file that is missing or invalid | That flag set keeps its last good version, or is not served if it never had one. It still holds its name and API keys when the relay read the file. The other flag sets go on. The file is listed in `config.flagSources.invalid` of `/info` (`file`, `reason`, `keptPrevious`). The reason holds the line and the kind of the problem, never text of the object. |
| Two files claim the same flag set name, the same API key, or the same flag key of the public flag sets | Files of **different sources**: the file of the source listed first wins, always and at once; the other file is invalid. Files of **one source**: the flag set file that held it in the state that is served keeps it; the other file is invalid, and when no file held it (a start, a new replica) **neither file gets it**. Nothing is merged. See [Two files claim the same name or key](#two-files-claim-the-same-name-or-key). The order of the object keys never decides, and neither does a cache directory: it gives back the content of the files, never who held a name or a key. |
| A flag set file cannot be read, and the relay never read it (a start, a new file) | Its claims are unknown, so its source is left as it is for that look and the relay is not ready at a start until it is read. See [A problem in one flag set stays in that flag set](#a-problem-in-one-flag-set-stays-in-that-flag-set). |
| A flag set file is removed, renamed, or stops claiming a name, an API key or a public flag key | The name or key stays reserved for that file for `claimGrace` (default 10 minutes). Another file that claims it meanwhile is invalid, and the reason says when it becomes free. The same file that comes back in that time gets it back at once. Held names and keys are kept in memory only, and at most 5,000 are held at a time: past that, the ones that end first are let go. |
| A flag file is added after the flag set file that lists it | The flag set that lists it fails until the flag file exists. Write the flag file first. |
| A flag set file is removed | The flag set and its keys are gone at the next look. |

- One bad file never blocks the other flag sets or the readiness of the relay. See
  [A problem in one flag set stays in that flag set](#a-problem-in-one-flag-set-stays-in-that-flag-set).
- The last good version of one file is kept in memory. After a restart a broken file serves nothing, until it is fixed
  (with a cache directory, it serves what the cache held).
- A name or key that two files of one source contest at a start is resolved by you: **remove or fix one of the two
  files** (the reason in `/info` names both). Between two sources the order of `flagSets.sources` decides, see below.
- The text of a flag set file that an error repeats (for example a `connection:` value) is quoted, cut to 40
  characters and free of control characters.
- With no flag set file the relay is ready and serves no flag set: every key is `401`.
- At a start the relay is ready after a look in which **every source was listed**, or at once when the cache directory
  restored a state. A source that is down at the start keeps the relay not ready, so that a team whose bucket is down
  never gets `401`; the other replicas go on serving. A flag set file that cannot be read at the start keeps its source
  waiting the same way, until it is read. A flag set file whose flag file is missing or invalid never delays it. The
  `/readyz` reason is `waiting-for-flag-sets`, and its body names the sources still waited for.
- A flag set that never had a good version (its flag file is missing or invalid since the relay started) is not served:
  a request with its API key gets `401`, and the file is listed in `/info` with the reason.
- A source that stays down keeps a new relay from becoming ready, unless you set `flagSets.startTimeout`, see below.

## A source that never completes

A bucket that was deleted, a wrong region or a permission that is never granted keeps every new relay out of rotation
for ever. Old replicas keep serving, so a rolling update stalls, and a replacement pod can not join.

- `/readyz` answers `503` with the reason `waiting-for-flag-sets` and `waiting`, the sources it still waits for (a
  connection and a prefix, at most ten). `/info` shows the same in `waitingFor` and `incompleteSources`.
- `flagSets.startTimeout` (a duration, for example `2m`) ends the wait. It is not set by default. It needs a restart.

```yaml
flagSets:
  startTimeout: 2m
  sources:
    - {connection: team-a, prefix: flagsets/}
    - {connection: team-b, prefix: flagsets/}
```

The trade-off:

- **No timeout (default), the relay waits for ever:** no wrong answer, a team whose bucket is down never gets `401`
  from a new replica.
- **No timeout:** a rollout can stall until the bucket is back, or until you remove the source.
- **With `startTimeout`, the relay becomes ready with the sources that were listed:** the rollout goes on.
- **With `startTimeout`:** the clients of the bucket that is down get `401` from the new replicas until it is back.
  A `WARN` log names the sources once, and `startTimedOut` of `/info` is true meanwhile.

Until a source is listed, its claims are not known: a file of a source listed after it can take a name or key of it.
Put the sources in the order of trust, see [Two files claim the same name or key](#two-files-claim-the-same-name-or-key).

## Two files claim the same name or key

Two flag set files can claim one flag set name, one API key or one flag key of the public flag sets. The relay never
picks one by the order of the keys of the bucket, because whoever writes a file could choose that order.

- **Between sources, the order decides.** Every flag set file belongs to the source it was found under. The sources
  have a precedence: the `flags` section of the bootstrap file first, then `flagSets.sources` in the order you wrote
  them.
  - The file of the earlier source wins the claim, always and at once. It does not matter who held it before, which
    file was read first, whether the earlier file is a flag set whose flag file is missing, or what the clock says.
  - The file of the later source is invalid, as a whole. `/info` lists it with `is claimed by <object> in an earlier
    source` (an API key is shown as a hash, never the key). It is no contest: it is not counted in `contested`.
  - When no file of an earlier source claims it any more, the rules below apply.
  - Every replica gives the same answer, because the bootstrap file decides and the content of a bucket never does.
- **Within one source** (one team's own bucket):
  - A file that already serves the claim keeps it, and the other file is invalid.
  - When no file served it yet (a restart, a new replica), **neither file gets it.** Both are listed as invalid, the
    claim is in `contested` of `/info`, the relay logs an `ERROR` line that names the two files and the claim (an API
    key is shown as a hash), and `semaphore_flagsource_contested_claims` counts it. The log line comes again every
    five minutes while it lasts. `/readyz` stays ready.
  - Replicas can differ until you fix it: a replica that served one file before keeps it, and a replica that starts
    now serves neither.
  - **Fix it:** remove the claim from one of the two files. The next look ends the conflict.
- **If an earlier source cannot be listed**, nothing it held changes, and a later source takes nothing from it.
- **Two sources that overlap** (the same connection, one prefix inside the other): a file found under both belongs to
  the source listed first.

Consequence: **the order of `flagSets.sources` is a precedence.**

- A team's source can never take or block a claim of a source listed before it.
- A source listed earlier can take the claims of the ones listed after it.
- List the sources in order of trust, or give the teams distinct names and keys.

## A problem in one flag set stays in that flag set

A flag set file claims its name and API keys in its own text. So a problem with the files it names changes nothing for
other flag sets.

- A flag set file that the relay read holds its name and API keys, whatever happens to the flag files it names: a flag
  file that is missing, unreadable, invalid or on a connection that is down.
  - It serves its last good version, or nothing if it never had one. Its API keys then answer `401`.
  - No other flag set file can take its name or API key. It is listed in `config.flagSources.invalid` with the reason.
  - A public flag set holds its name. Its flag keys are held only if it served them before in this process: the relay
    does not know them without its flag files.
- A flag set file that the relay cannot read at all has no claims and blocks nothing.
  - Not found, access denied on that object, over the size limit, empty or not a flag set file: it is listed as
    invalid and holds nothing. Why: a file that the relay is not allowed to read cannot hold a claim.
- A retry may fix a failure (timeout, 5xx, connection error, the request rate limit, a file that changes while it is
  read). It affects the one flag set alone, when the relay read that file before: it keeps its last good version and
  its claims, and every other flag set of the bucket updates in the same look.
- The two exceptions:
  - **A file that was never read in this process** (a start, a new file) and that fails like this has unknown claims.
    Its source is left exactly as it is for that look, and a relay with no state is not ready until every source has
    been read once: the same as a bucket that is down. It ends with the failure.
    - Why the whole source waits and the file is not just skipped: the unknown file may claim a name or key that a
      source listed after it holds, and the earlier source wins such a claim. Serving the later file meanwhile would
      give the claim away, and take it back at the next look.
  - **The limits of a source** (`flagSets.maxObjects` objects and 1 GiB for each source, a listing that fails) stop the
    updates of that source alone. The last good version stays for all its flag sets, and no other source is touched.
- A flag set file over its own limits (size, 1000 entries, 50 `prefix` entries) is a problem of that flag set alone.
- Two files that claim one name or key still meet in a [conflict](#two-files-claim-the-same-name-or-key).

## Limits

- **The budget is per source.** `flagSets.maxObjects` (default 20000 objects) and 1 GiB of bytes cap what one source
  reads in a look, flag set files and the flag files they name together. A source over its budget is left as it is (see
  [What happens on an error](#what-happens-on-an-error)); a team that adds files can stop the updates of its own source
  only. The flag set of the `flags` section has a budget of its own.
- The relay holds the sum: the flag data of all the sources together may be up to twice the budgets added up.
- With the `file` connection a change is seen by the size and the modification time of the file: a rewrite with
  the same size inside one tick of the clock of the file system is seen at the next change.
- The log and `/info` show 8 characters of the SHA-256 of an API key to name a claim, never the key.
- `apiKeys: []` and no `apiKeys` both make a flag set public, as in GO Feature Flag.

## Request limit

`connections.<name>.maxRequestsPerSecond` caps the requests the relay makes through one connection. Unset or `0`
means no limit.

- It counts every request on the connection: listings, flag set files and flag files. A listing
  counts as one request, although S3 answers a listing of more than 1,000 keys with one request for each 1,000 keys.
- A request over the cap is not made and is not waited for. The flag set it belonged to keeps its last good version and
  is listed as invalid with `request rate limit reached: connection "<name>" allows <n> requests per second`; the
  next look asks again. A refused source listing fails the look with `request rate limit reached`, and the previous
  state stays.
- It is shared by the whole connection, so one flag set that asks for many files can use it up for the others. The
  caps on `prefix` entries bound that.
- Size it above the requests of one look: a listing for each source, plus a read for each changed file. A cap below
  that can keep a flag file from loading, because the listing uses the budget the read needs.
- It needs a restart to change.
- The refused requests are counted for each connection: the metric `semaphore_connection_requests_refused_total` and
  `requestLimits` in `/info`.
- How to size it: Amazon S3 supports at least 3,500 PUT/COPY/POST/DELETE and 5,500 GET/HEAD requests per second per
  partitioned prefix, and answers `503 Slow Down` above what a prefix can take. A relay needs far less: one list per
  source per look, plus one request for each changed object.

## Public flag sets

A flag set file **without `apiKeys`** is a public flag set: anyone who can reach the relay reads its flags, without a
key.

> **Warning.** A flag set file that you forget to give `apiKeys`, or whose `apiKeys` you empty, becomes public at the
> next look. Two public flag sets that define the same flag key conflict: the one that held the key keeps it.
> Check the flags of such a file before
> you save it. The rules of the public namespace are in [public flags](bootstrap-config.md#public-flags).

## What needs a restart

| Change | Needs a restart |
|---|---|
| Add, change or remove a flag set file or a flag file | No |
| Change `flagSets.sources` and send `SIGHUP` | No, when every connection it names is already in the running relay |
| A source that names a new connection | Yes: connections are read at the start. The reload is refused and logged. |
| Change `connections`, `controlPlane` or the polling keys of `flagSets` | Yes |

## See what the relay holds

- `GET /info` on the ops listener: the `flagSources` part of `config` shows the generation, the content checksum,
  the number of flag sets and flags, the time of the last look (`lastPass`), the number of looks (`passes`), the last
  error and the files that are invalid.
- The same part lists the `objects` the relay serves from: flag set files and flag files, with their keys, sizes and
  checksums. It never holds an API key or the content of a file.
- `contested` lists the claims that several files of one source make and none held, and `incompleteSources` the
  sources that the last look could not list. A file that lost a claim to an earlier source is in `invalid`.
- The date of a flag set (`Last-Modified`, `lastModified` of the change stream) is the newest modification time of its
  flag set file and the flag files and segments files it uses, as the bucket reports it. Every replica gives the same
  date.
  - A file written again with the same bytes moves it, with no new version of the flag set.
  - Removing the newest file moves it back.
- Metrics: `semaphore_flagsource_passes_total`, `semaphore_flagsource_pass_failures_total`,
  `semaphore_flagsource_invalid_files`, `semaphore_flagsource_contested_claims`,
  `semaphore_flagsource_incomplete_sources`, `semaphore_flagsource_flag_sets`, `semaphore_flagsource_flags` and
  `semaphore_flagsource_last_pass_timestamp_seconds`. The requests to the bucket are in the request metric of the
  connection.

## Rename or move a file

- Rename or move a flag set file, and it keeps its flag set name, API keys and public flags at once.
- The relay sees the new file in the same look in which the old one is gone.
- Two new files that claim the same name get neither: fix one.
- A file that already existed waits for `claimGrace` before it may take a name that another file released.

## Roll back

Put the old file back in the bucket. With S3 versioning on, restore the previous version of the object. The relay
picks it up at the next look.

## Cache directory

By default the relay keeps everything in memory and writes nothing to disk. This is the right choice on Kubernetes
without a volume: each replica reads the buckets itself.

- `controlPlane.cacheDir` is optional.
- Set it only if a restarted relay must serve the last good flags while the bucket is down.
- It is a cache: an empty, old or damaged directory never changes what is served while the bucket is reachable.
- The directory holds API keys in clear: see [security](security.md#cache-directory).

## IAM permissions

The relay only reads. For a bucket `acme-team-a` and the prefix `flagsets/`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::acme-team-a",
      "Condition": {"StringLike": {"s3:prefix": ["flagsets/*", "flags/*"]}}
    },
    {
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": ["arn:aws:s3:::acme-team-a/flagsets/*", "arn:aws:s3:::acme-team-a/flags/*"]
    }
  ]
}
```

- `s3:ListBucket` covers the source prefixes and the `prefix` entries of the flag set files.
- `s3:GetObject` covers the flag set files and every flag file they name.

## Troubleshooting

- **Every key answers `401`.** No flag set file was found, or the file has no `apiKeys` and you sent a key. Check
  `/info` for the flag set list, the prefix and the extension of the file.
- **A flag set is missing.** Look in `/info` for the file in the invalid list: it gives the reason (parse error,
  unknown connection, missing flag file, duplicate name or key). The log has a line `flag data: a flag set file is not usable` with the same reason.
- **Access denied in the log.** The role lacks `s3:ListBucket` on the prefix or `s3:GetObject` on a key.
- **A flag file is listed as an invalid flag set.** It is under a source prefix: move it out.
- **A change does not show.** The relay looks every `pollInterval`: wait for it, or check that the object was written
  to the prefix of a source.
- **A flag set is invalid with `is held for ... until`.** Its name or API key was released by another file less than
  `claimGrace` ago. Wait until the time in the reason, or put the other file back.
- **Two files are invalid with `is claimed by A and B`.** Remove or fix one of them, see
  [Two files claim the same name or key](#two-files-claim-the-same-name-or-key).
- **A flag set is invalid with `is claimed by <object> in an earlier source`.** A source listed before this one claims
  the same name or key. Change the name or key, or the order of `flagSets.sources`.
- **A flag set is invalid with `is already used by`, and the other file serves nothing.** The other file holds the name
  or key and one of its flag files is missing or invalid: fix that flag file, see
  [A problem in one flag set stays in that flag set](#a-problem-in-one-flag-set-stays-in-that-flag-set).
- **`incompleteSources` is not empty.** The relay could not list that source: its flag sets stay as they were. Check the
  bucket and the permissions.
- **`request rate limit reached`**, or **`request rate limit reached: connection "<name>" allows <n> requests per second`.**
  The connection hit `maxRequestsPerSecond`. Raise it when one look uses it up; lengthen `pollInterval` only when the
  budget needs more time to refill between looks.
