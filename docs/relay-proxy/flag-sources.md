# Flag sets from your buckets

The relay reads its flag sets from your S3 buckets, Google Cloud Storage buckets, Azure Blob Storage containers, HTTP servers, GitHub repositories, GitLab projects, Bitbucket repositories, Kubernetes ConfigMaps, Redis servers or directories. You name the buckets in the
[bootstrap file](bootstrap-config.md). Under each prefix the relay finds **flag set files**, polls them, works out what
changed and serves it.

- You add, change and remove flag sets and flags by writing and deleting files.
- No restart, no extra step.
  - An HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository and a Kubernetes ConfigMap cannot be listed: there you also name each flag set file in the bootstrap file.
  - Removing one of those flag sets also needs its `key` line removed and a `SIGHUP`, see [HTTP server](flag-sources-http.md), [GitHub](flag-sources-github.md), [GitLab](flag-sources-gitlab.md), [Bitbucket](flag-sources-bitbucket.md) and [Kubernetes ConfigMap](flag-sources-kubernetes-configmap.md).
- This is how GO Feature Flag runs too.

For a first run see [getting started](getting-started.md). Google Cloud Storage, Azure Blob Storage, Kubernetes ConfigMap, Redis, HTTP, GitHub, GitLab and Bitbucket work the same way:
see [Google Cloud Storage](flag-sources-gcs.md), [Azure Blob Storage](flag-sources-azure.md),
[a Kubernetes ConfigMap](flag-sources-kubernetes-configmap.md), [Redis](flag-sources-redis.md), [an HTTP server](flag-sources-http.md), [a GitHub repository](flag-sources-github.md) and
[a GitLab project](flag-sources-gitlab.md) and [a Bitbucket repository](flag-sources-bitbucket.md). The last five name their flag set files with `key` because they cannot
be listed.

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

A MongoDB collection can be one of these flag files: see [flags from MongoDB](flag-sources-mongodb.md). So can a PostgreSQL table: see [flags from PostgreSQL](flag-sources-postgresql.md). And a DynamoDB table: see [flags from DynamoDB](flag-sources-dynamodb.md).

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
apiKeys: [<your-api-key>]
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
| `flagSets.sources[].connection` | required | A connection of type `s3`, `file`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `redis`, `http`, `github`, `gitlab` or `bitbucket` |
| `flagSets.sources[].prefix` | whole bucket | A key prefix; a trailing slash is added. Not for `http`, `github`, `gitlab`, `bitbucket` or `kubernetesConfigMap`; a `redis` connection takes `prefix` or `key` |
| `flagSets.sources[].key` | none | One flag set file, for an `http`, `github`, `gitlab`, `bitbucket` or `kubernetesConfigMap` connection (they cannot be listed), or a `redis` connection instead of a `prefix` |
| `flagSets.pollInterval` | `60s` | Time between two looks at the buckets, at least `1s` |
| `flagSets.jitter` | `0.1` | Random spread of the interval, from 0 up to, not including, 1 |
| `flagSets.maxObjects` | `20000` | The budget of **each source** in a look: the most objects (flag set files and flag files) it may read; more leaves that source as it is, see [Limits](#limits) |
| `flagSets.eventAccelerator` | off | Look at once when S3 says something changed, see [event accelerator](event-accelerator.md) |
| `connections.<name>.maxRequestsPerSecond` | none | Optional cap on the requests through one connection, see [Request limit](#request-limit) |
| `cacheDir` | none | Optional, see [Cache directory](#cache-directory) |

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

## A slow source holds only its own flag sets

Each entry of `flagSets.sources`, and the `flags` section of the bootstrap file, is polled on its own schedule. A source
that hangs or fails does not hold the other sources:

- The flag sets of the other sources are read, applied and told to open change streams at their own interval.
- A source runs one pass at a time, never one for each interval. A pass that hangs is one pass: the source starts no
  second one until it ends (a pass can read several objects at once).
- A flag set that is already served keeps its last flags meanwhile.
- `/info` lists the sources with the pass that runs (`runningSince`) and how many passes started (`attempts`).

The limit: the flag sets of **one** source share that source's poll.

- If one flag set of a source has flag files on another connection that is slow or hangs, the other flag sets of that
  source wait for it. Put flag sets whose flag files live on a different connection in a source of their own.

A flag set file that two sources contain belongs to the first of them: only that source reads it.

- The consumers never get an older state of the file after a newer one, also when you change the sources: a read that
  began before a newer state was sent is dropped, and the source reads again.
- A change of the sources keeps the file. Every source is asked to read again, so the new first source takes it then;
  a source whose pass is still running does it when that pass ends.

At the start, with no restored state:

- Every flag set is served as soon as its own source has loaded. A source that is slow or down holds back only its own
  flag sets.
- The relay is ready (`/readyz`) when every source has been read once. A source whose first read fails keeps it
  not ready (`flag-source-unread`).
- A source that was never read when `startTimeout` (one minute by default) passes ends the start: the relay exits
  with status 1. See [A source that never completes](#a-source-that-never-completes).

## How the relay finds files

- The relay lists every source recursively on each look.
- A file with another extension is ignored, and so is a file whose name starts with a dot. The relay logs the ignored
  keys once, not on every look.
- **Keep flag files out of the flag set prefix.** A flag file under a source prefix is read as a flag set file and
  fails. Use two prefixes: `flagsets/` for the sources and `flags/` for the flag files.
- A file removed from the bucket removes its flag set, and its keys, at the next look. On an HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository or a Kubernetes ConfigMap, a file that stops being served keeps its flags: see [HTTP server](flag-sources-http.md), [GitHub](flag-sources-github.md), [GitLab](flag-sources-gitlab.md), [Bitbucket](flag-sources-bitbucket.md) and [Kubernetes ConfigMap](flag-sources-kubernetes-configmap.md).
- **The relay keeps no state on disk.** After a restart it reads everything again from the buckets, serves each flag set
  as soon as its source has loaded, and is ready when every source has been read once. With a bucket unreachable
  at the start, the relay is not ready, and exits at `startTimeout`.
- A `prefix` entry lists one directory of at most 1000 keys, and a flag set file may have at most 16 `prefix` entries.
  A file that goes over either, or names a prefix the store refuses to list, is invalid on its own: the others go on.

## What a look costs

Per look and per source:

- One `ListObjectsV2` request for each 1000 objects under the prefix.
- One `GET` for each flag set file that changed since the last look (the relay compares the ETag and the size from the
  list).
- One list for each `prefix` entry. The files it finds are read only when their list marker changed.
- Flag files named with `key` outside every source prefix: one list for each folder that holds several of them, and
  one `HEAD` for a folder that holds one. See [Requests per pass](#requests-per-pass).

A bucket that did not change costs the lists and the `HEAD` requests only, and no read. A longer `pollInterval` is the
way to lower the request count.

## Requests per pass

Every request counts against `maxRequestsPerSecond`, and on S3 a list costs about twelve times a `GET` or `HEAD`.
This is the cost of a pass in which nothing changed, for the flag files of one flag set:

| Layout | Requests per pass |
| --- | --- |
| Flag files under a `prefix` entry (`- prefix: flags/`) | 1 list for the entry |
| Flag files named by `key`, all in one folder (`flags/a.yaml`, `flags/b.yaml`, ...) | 1 list for the folder, however many of your files: one page holds 1,000 keys of the folder, so a folder with more keys costs a second page; keys in its sub-folders are not listed |
| Flag files named by `key`, a few in each of many folders | 1 list for each folder with two or more of them, 1 `HEAD` for each folder with one |
| Flag files named by `key` in a folder with more than 2,000 other keys or sub-folders | At most 2 list pages (fewer when they show every wanted file, or end the folder). A wanted file they did not show costs 1 `HEAD`, and the relay then uses `HEAD` for that folder, while a flag set file names a file in it, and lists it again every 10th pass |

- The listing of a source adds its own lists, as before.
- A `HEAD` cannot tell a missing bucket from a missing file. When no request of the connection has worked yet in a pass, a `HEAD` that says "missing" is checked with 1 list, which names a missing bucket: the flag set file is then unreadable with that store error, not "file missing".
- Each sub-folder counts as one entry on a page, like a file. A folder with thousands of sub-folders can use up the 2 pages before your files show, and the relay then asks for each file with a `HEAD`.
- Put the flag files of a flag set in one folder, or name the folder with a `prefix` entry.

## What happens on an error

The relay keeps serving the last good state, and never serves half of a change.

| Situation | Result |
|---|---|
| The listing of one source fails (the bucket is down or rate limited, access is denied), or a source holds more flag set files than `flagSets.maxObjects` | That source is **left exactly as it is**: its flag sets keep their last good version, no name or key is released, and nothing is removed. The other sources are looked at and updated as usual. The failure is logged once per distinct message, shown in `incompleteSources` of `/info` and counted in `semaphore_flagsource_incomplete_sources`. The relay tries again at the next interval. |
| A flag file is on a connection that is down, or a read is throttled or times out | The flag set file that names it is unreadable for that look and keeps its last good version. The flag sets that do not need that connection are updated. |
| One source passes its budget in a look: more than `flagSets.maxObjects` objects (default 20000), or 1 GiB | That source is left as it is for that look: its flag sets keep their last good version, and `incompleteSources` of `/info` names it with the reason `over-budget` (counted by `semaphore_flagsource_incomplete_sources`). **Every other source goes on and is updated in the same look.** |
| No source could be listed at all | The whole look fails. The previous state stays and the relay tries again at the next interval. The error is logged once per distinct message and shown in `/info`. Objects already read are kept, so the next look does not read them again. |
| One flag set file does not parse, is over 1 MiB, names an unknown connection, has an invalid name, names a key the store refuses (a `..` element, an empty element, a key over 1024 bytes, access denied to that object), lists more than 1000 flag files, or lists a flag file that is missing or invalid | That flag set keeps its last good version, or is not served if it never had one. It still holds its name and API keys when the relay read the file. The other flag sets go on. The file is listed in `config.flagSources.invalid` of `/info` (`file`, `reason`, `keptPrevious`). The reason holds the line and the kind of the problem, never text of the object. |
| Two files claim the same flag set name, the same API key, or the same flag key of the public flag sets | Order decides, the same on every replica: the file of the earlier source, then the file with the smaller object key, has it. The other file is invalid and `/info` names the file that has it. See [Two files claim the same name or key](#two-files-claim-the-same-name-or-key). |
| A flag set file cannot be read now, and the relay never served it (a start, a new file) | The file is left out of that look: it serves nothing, and its flag set is unknown to clients until a later look reads it. Its source is **not** incomplete: the other flag sets of the source are served as their own files load. The file is a problem of its own: it is listed in `config.flagSources.invalid` with `keptPrevious: false` and a reason such as `the store could not be read now (...)`. It claims nothing while it is unread: see [A problem in one flag set stays in that flag set](#a-problem-in-one-flag-set-stays-in-that-flag-set). |
| A flag set file is removed, renamed, or stops claiming a name, an API key or a public flag key | Whoever else claims it has it at once, and the same file that comes back has it again if it comes first. Nothing is reserved. |
| A flag file is added after the flag set file that lists it | The flag set that lists it fails until the flag file exists. Write the flag file first. |
| A flag set file is removed | The flag set and its keys are gone at the next look. (An HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository and a Kubernetes ConfigMap are the exception: a file they stop serving keeps its flags, see [HTTP server](flag-sources-http.md), [GitHub](flag-sources-github.md), [GitLab](flag-sources-gitlab.md), [Bitbucket](flag-sources-bitbucket.md) and [Kubernetes ConfigMap](flag-sources-kubernetes-configmap.md).) |

- One bad file never blocks the other flag sets or the readiness of the relay. See
  [A problem in one flag set stays in that flag set](#a-problem-in-one-flag-set-stays-in-that-flag-set).
- The last good version of one file is kept in memory. After a restart a broken file serves nothing, until it is fixed
  (with a cache directory, it serves what the cache held).
- A name or key that two files of one source contest at a start is resolved by you: **remove or fix one of the two
  files** (the reason in `/info` names both). Between two sources the order of `flagSets.sources` decides, see below.
- The text of a flag set file that an error repeats (for example a `connection:` value) is quoted, cut to 40
  characters and free of control characters.
- With no flag set file the relay is ready and serves no flag set: every key is `401`.
- At a start the relay serves each flag set as soon as its own source has loaded, and is ready when **every source has
  been read once**. Until then `/readyz` answers
  `503` with the reason `waiting-for-flag-sets` (or `flag-source-unread` after a failed first read), and the flag sets that are loaded are served: serving and readiness are
  separate. A flag set file whose flag file is missing or invalid never delays either.
- A flag set that never had a good version (its flag file is missing or invalid since the relay started) is not served:
  a request with its API key gets `401`, as for an unknown key.
  - The file is listed in `config.flagSources.invalid` of `/info` with the reason (`keptPrevious` is `false`).
  - The log has one `WARN` line, `flag data: a flag set file is not usable`, with the file and the reason. It is not
    repeated while the problem stays the same.
- A source that stays unread ends the start at `startTimeout`, see below.

## A source that never completes

A bucket that was deleted, a wrong region or a permission that is never granted never answers a look. It holds back only
its own flag sets: the other sources are served as they load.

- `/readyz` answers `503` with the reason `waiting-for-flag-sets` or `flag-source-unread` until every source has been
  read once. At `startTimeout` the relay logs the cause at `ERROR` and exits with status 1.
- `/info` on the `ops` listener names the sources that have not reported (a connection and a prefix, at most ten) in
  `waitingFor`, and every source that is a problem in `incompleteSources`. When the bound passes, the request of a source that has not
  finished is cancelled, and the source reports an error: it is in `incompleteSources`, and
  the log names its connection once (no URL, no secret).
- A source that comes back later is served with no restart: its flag sets appear, and the problem clears.
- `startTimeout` is a top-level key (not under `flagSets`): a duration, one minute by default, positive. It is one deadline for every source to be read once (a source that was never read ends the start: exit status 1; raise it for a first load that takes longer) and for the first dial of every segment store, counted from the moment the relay is built (after the bootstrap file is loaded), see [`startTimeout`](bootstrap-config.md#starttimeout). A flag set is served as soon as its own source has loaded, whatever the deadline says. A first request of a source that has not finished when it passes is cancelled and the source reports an error; it is looked at again at its next poll. A first request that starts after the deadline has only its own timeout. It needs a restart.

```yaml
startTimeout: 30s
flagSets:
  sources:
    - {connection: team-a, prefix: flagsets/}
    - {connection: team-b, prefix: flagsets/}
```

The trade-off:

- **A new replica joins the rotation when the bound passes,** also when a bucket is down: the rollout goes on.
- **Until that bucket is back,** the clients whose API keys belong to its flag sets get `401` from the new replica. The
  replicas that already have those flag sets keep answering.
- **A longer bound** waits longer for slow buckets before the replica takes traffic. A `WARN` log names the sources once
  when the bound passes.

Until a source has reported, its claims are not known. A file of another source that loaded first is served, and when
the earlier source loads, the claim goes by order, see
[Two files claim the same name or key](#two-files-claim-the-same-name-or-key). A flag set file that two sources can both
name, because the prefix of one is inside the prefix of the other, is read by the earlier source only: the later source
never serves it first.

## Two files claim the same name or key

Two flag set files can claim one API key, one public flag key or one flag set name. API keys are unique across all
flag sets, as in GO Feature Flag, and a tie is broken the same way on every replica.

- **Order decides, and nothing else.** The file of the earlier source has the claim: the `flags` section of the
  bootstrap file first, then `flagSets.sources` in the order you wrote them. Within one source the file with the
  smaller object key has it.
- **The file that loses is invalid, as a whole.** `/info` lists it with the claim and the file that has it, for example
  `is claimed by team-a/flagsets/a.yaml in an earlier source`. An API key is shown as a hash, never the key. The
  relay logs one `ERROR` line.
- **A last good version never holds a claim against a file that claims it now.** Ownership comes from what the files
  claim now. A file whose flag files broke serves its last good flags under its current name and keys; a file that lost
  a claim is invalid, whatever its last good version says. Two replicas on the same store give every API key to the
  same file. The one difference: a replica that ran before can still serve the old version of a file that does not
  parse now (a typo) under its old keys, where nobody claims them, and a fresh replica serves nothing for it; and a
  replica that ran before serves the last good flags of a file whose flag files are broken, where a fresh one serves
  nothing for it.
- **No memory.** Who served a key before, who was read first and what the clock says change nothing. A file with a
  smaller key that starts to claim a key of the same bucket takes it at once, and a file that is gone or renamed
  gives its claims to whoever claims them. Every replica that reads the same buckets gives the same answer.
- **A source that cannot be listed** keeps what it held, so a later source takes nothing from it meanwhile.
- **A file that was never read holds nothing.** When two files of one source claim one API key and the earlier file was
  never read (it cannot be read now), the later file serves the key. The key moves to the earlier file at the pass that
  reads it.
- **The order of `flagSets.sources` is a precedence.** A team's source can never take or block a claim of a source
  listed before it, and a source listed earlier can take the claims of the ones after it. List the sources in the
  order of trust, or give the teams distinct names and keys. A file found under two sources that overlap belongs to the
  source listed first.

- Why a name is a claim too: the relay keys a flag set by its name (the table of flag sets, the change streams,
  `/info` and the metrics), and two flag sets of one name are refused. The name `default` is the one of the `flags`
  section.
- **Fix a loss:** change the key or the name in the file that lost, or move the sources in the order you want.

## A problem in one flag set stays in that flag set

A flag set file claims its name and API keys in its own text. So a problem with the files it names changes nothing for
other flag sets.

- A flag set file that the relay read holds its name and API keys, whatever happens to the flag files it names: a flag
  file that is missing, unreadable, invalid or on a connection that is down.
  - It serves the flags of its last good version under the name and API keys that the file claims now, or nothing if it
    never had one (its API keys then answer `401`). A key it dropped is free at once.
  - No other flag set file can take its name or API key. It is listed in `config.flagSources.invalid` with the reason.
  - A public flag set claims its name. Its flag keys are claimed once its flag files are read: the relay does not know
    them without those files.
- A flag set file that the relay cannot read at all has no claims and blocks nothing.
  - Not found, access denied on that object, over the size limit, empty or not a flag set file: it is listed as
    invalid and holds nothing. Why: a file that the relay is not allowed to read cannot hold a claim.
  - A typo in a flag set file does not take the flag set down: a relay that served an earlier version keeps serving it
    with its old name and keys, but only the ones that no other file claims now. When another file claims one of them,
    that file has it, on every replica, and the old version is not served.
- A retry may fix a failure (timeout, 5xx, connection error, the request rate limit, a file that changes while it is
  read). It affects the one flag set alone, when the relay read that file before: it keeps its last good version and
  its claims, and every other flag set of the bucket updates in the same look.
- A flag set file that the relay never read and cannot read now serves nothing and claims nothing until a pass reads
  it: its source is not left as it is, and the other flag sets of the source are served. After the start, a read that
  hangs is left out of the pass at its bound (the poll interval, at least 5 s and at most 30 s) like any other object;
  the read goes on and its answer is applied at the next pass. At the start the first pass waits for the read until
  `startTimeout`, and the file then shows as a problem with the reason `timeout`.
- The exception:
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
> next look. Two public flag sets that define the same flag key conflict: the file that comes first has it, see [Two files claim the same name or key](#two-files-claim-the-same-name-or-key).
> Check the flags of such a file before
> you save it. The rules of the public namespace are in [public flags](bootstrap-config.md#public-flags).

## What needs a restart

| Change | Needs a restart |
|---|---|
| Add, change or remove a flag set file or a flag file | No |
| Change `flagSets.sources` and send `SIGHUP` | No, when every connection it names is already in the running relay |
| A source that names a new connection | Yes: connections are read at the start. The reload is refused and logged. |
| Change `connections`, `cacheDir` or the polling keys of `flagSets` | Yes |

## See what the relay holds

- `GET /info` on the ops listener: the `flagSources` part of `config` shows the generation, the content checksum,
  the number of flag sets and flags, the time of the last look (`lastPass`), the number of looks (`passes`) and how many of them the relay has finished handling (`passesSeen`; when it
  equals `passes`, no look is still being handled), the last error and the files that are invalid.
- The same part lists the `objects` the relay serves from: flag set files and flag files, with their keys, sizes and
  checksums. It never holds an API key or the content of a file.
- `invalid` lists the files that lost a claim to another file, with the file that has it, and `incompleteSources` the
  sources that the last look could not list.
- The date of a flag set (`Last-Modified`, `lastModified` of the change stream) is the newest modification time of its
  flag set file and the flag files and segments files it uses, as the bucket reports it. Every replica gives the same
  date.
  - A file written again with the same bytes moves it, with no new version of the flag set.
  - Removing the newest file moves it back.
- Metrics: `semaphore_flagsource_passes_total`, `semaphore_flagsource_pass_failures_total`,
  `semaphore_flagsource_invalid_files`,
  `semaphore_flagsource_incomplete_sources`, `semaphore_flagsource_flag_sets`, `semaphore_flagsource_flags` and
  `semaphore_flagsource_last_pass_timestamp_seconds`. The requests to the bucket are in the request metric of the
  connection.

## Rename or move a file

- Rename or move a flag set file, and it keeps its flag set name, API keys and public flags at once.
- The relay sees the new file in the same look in which the old one is gone.
- Two new files that claim the same name: the one that comes first (the earlier source, then the smaller object key)
  has it, and the other is invalid.

## Roll back

Put the old file back in the bucket. With S3 versioning on, restore the previous version of the object. The relay
picks it up at the next look.

## Cache directory

By default the relay keeps everything in memory and writes nothing to disk. This is the right choice on Kubernetes
without a volume: each replica reads the buckets itself.

- `cacheDir` is optional.
- Set it only if a restarted relay must serve the last good flags while the bucket is down.
- It is a cache: an empty, old or damaged directory never changes what is served while the bucket is reachable.
- A restart serves the saved flag sets at once, and a connection whose flag sets were saved counts as read, so the
  relay is ready (degraded) with the store down. A saved flag set that its source does not confirm stays served only while that source cannot be listed.
- The relay writes a generation to it only after every source has been read once, so a partial state is never saved.
- The directory holds API keys in clear: see [security](security.md#cache-directory).
- After a roll back to an earlier version of the relay, the old version does not know the cache: it logs one error and
  runs without it, reading from the stores. It does not fail to start.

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

- `s3:ListBucket` covers the source prefixes, the `prefix` entries of the flag set files, and the folder of every flag
  file named with `key` (the relay lists a folder that holds several of them). Add each such folder to `s3:prefix`.
- `s3:GetObject` covers the flag set files and every flag file they name, and the `HEAD` request for one flag file.

## Troubleshooting

- **Every key answers `401`.** No flag set file was found, or the file has no `apiKeys` and you sent a key. Check
  `/info` for the flag set list, the prefix and the extension of the file.
- **A flag set is missing.** Look in `/info` for the file in the invalid list: it gives the reason (parse error,
  unknown connection, missing flag file, duplicate name or key). The log has a line `flag data: a flag set file is not usable` with the same reason.
- **Access denied in the log.** The role lacks `s3:ListBucket` on the prefix or `s3:GetObject` on a key.
- **A flag file is listed as an invalid flag set.** It is under a source prefix: move it out.
- **A change does not show.** The relay looks every `pollInterval`: wait for it, or check that the object was written
  to the prefix of a source.
- **A flag set is invalid with `is claimed by <object>`.** Another file comes first for that name or key: the earlier
  source, or the smaller object key. Remove the claim from the file that lost, see
  [Two files claim the same name or key](#two-files-claim-the-same-name-or-key).

- **A flag set is invalid with `is claimed by`, and the other file serves nothing.** The other file has the name or key
  and one of its flag files is missing or invalid: fix that flag file, see
  [A problem in one flag set stays in that flag set](#a-problem-in-one-flag-set-stays-in-that-flag-set).
- **`incompleteSources` is not empty.** The relay could not list that source: its flag sets stay as they were. Check the
  bucket and the permissions.
- **`request rate limit reached`**, or **`request rate limit reached: connection "<name>" allows <n> requests per second`.**
  The connection hit `maxRequestsPerSecond`. Raise it when one look uses it up; lengthen `pollInterval` only when the
  budget needs more time to refill between looks.
