# The change source and the flag data

For people who work on the flag sources of the relay: the port between a store and the flag data, the claim rules, the dates, and the object store port. For how to add an adapter, see [Architecture](architecture.md).

The relay has one way to learn what to serve: a **change source** finds changes in the stores, and the **flag data**
reacts to them. Nothing is published to the relay.

```text
store (S3, directory) --> change source --events on a channel--> flag data --> engine
  knows the store           polling             plain data         knows the meaning
```

- Package `internal/relay/flagsource` is the contract: the port `Source` and the event types.
- Package `internal/relay/flagsource/polling` is the one source today. It knows the store.
- Package `internal/relay/flagdata` is the consumer. It knows nothing about stores.

## The port

`flagsource.Source` has four methods, and every capability is one of them (no type assertion):

- `Run(ctx, out)`: send events on the channel, in order for each object, until the context ends. It blocks when the
  channel is full and never drops an event.
- `Refresh(ctx)`: look for changes now and return when that pass has ended (the admin refresh call uses it). It waits
  for the sources that exist when it is called: a source that `SetSources` has just added is read by the next pass, and
  a `Refresh` at once may return before it.
- `Nudge()`: ask for a look now, never blocking; false when the source is waiting after failed passes.
- `Stats()`: what the source did, for `/info` and the metrics.

## The events

An event is plain data with four kinds:

- `Set`: a flag set file as it is now, with the bytes of every flag file and segments file it names, a version
  marker for each object and the modification time that the store reports for each (a plain time, zero when the store
  says none).
- `Gone`: the flag set file does not exist any more.
- `Unreadable`: the file, or a file it names, cannot be read or resolved. It has a closed reason (`not-found`,
  `too-large`, `empty`, `unstable`, `refused`, `unavailable`, `unresolved`) and bounded detail text.
- `Pass`: the source has listed the places it looks at. `Present` lists every flag set file of the places that it
  listed, `Incomplete` lists the places (a connection and a key prefix) that it could not list, each with a closed
  reason and bounded detail.

## The contract of a source

What a source (polling or push) must do for the consumer to be right:

- **Per object order.** Events of one flag set file arrive in order. Delivery is at least once and idempotent: a repeat
  of a `Set` with the same marker changes nothing.
- **A marker names its bytes.** A listing and a read are two requests, and a write, or a replica that is behind, can come
  between them. A lane therefore keeps an object under the marker that the read itself carried (`objectstore.Object.Marker`:
  the marker that a listing of the store gives for exactly those bytes), never under the marker of the listing that
  asked for the read. It skips the read only when a later listing says that same marker; any other marker reads again,
  once for each pass (no loop of its own). A store with a `Lister` must set `Marker` (`storetest` checks it); an object
  with no marker is never skipped, it is read with a conditional request each pass.
  - A marker holds nothing that a read can change: the Google and Azure markers are the generation and the ETag, with no
    size, because a read of an object stored with `Content-Encoding: gzip` can be decoded by the client and then has no
    stored size. S3 and the file store keep the size (S3 turns the transparent gzip of the transport off; a file is read
    as stored).
  - A "not modified" answer does not make the held bytes the state of the listing: when the listing marker differs from
    the held one, the lane reads the object whole.
  - A read whose marker is the listing's is always applied (a restore of an older file arrives so).
  - A read with another marker is counted (`Stats.Disagreements`) and is refused when its date is before the date of the
    bytes held or of the listing: a replica that is behind must not take the consumer back. A refused read is a problem of
    this pass (`unavailable`, the consumer keeps what it has). The problem is not cached, so the next pass reads the object
    whole again; the date of the bytes applied before stays the floor of that read until the object changes or goes.
  - A read with another marker and no date is applied, so that a store that never agrees with its listing cannot freeze
    the lane on old bytes: Redis gives no date on a read, the others do. That is the one window left, bounded to such
    stores and to writes inside one tick of the date of the store.
- **Content in the event.** The bytes of every file the flag set file names are in the `Set`. The consumer never reads a
  store. Text that comes from an object (a key, a connection name) is passed through `flagsource.Shown` or
  `flagsource.Label` before it enters a detail, a log line or the status.
- **What `Pass` means.** A pass ends when the source has a complete listing of every place it looks at. A polling source
  runs a lane (a poll loop) for each place, so a place that hangs holds only its own lane; each look of a lane sends the
  `Set`, `Unreadable` and `Gone` events of its place and then a `Pass` that merges what every lane said (`Present` of all
  places that reported, `Incomplete` for a place whose lane failed or has not ended its first look). A push source sends `Set`, `Unreadable` and `Gone` as notifications arrive, and sends
  `Pass` with the complete list after its first full listing and then again at an interval: only `Pass` makes the
  consumer decide claims and build a generation. A source that never sends `Pass` applies nothing.
- **One flag set file in several sources.** The lanes keep no memory of what they sent; the outlet keeps it, for each
  flag set file, under the lock that orders the sends. At the end of a pass a lane offers the state of every file it
  reads (an unchanged file costs no read). The outlet decides at that moment:
  - The lane is not the owner now (the first source that contains the file, in the order now): the offer is ignored.
    When that lane becomes the owner, it reads again at once and is taken.
  - The state is the one last sent (same signature: the content, as a digest of its bytes, the rank and the date; the
    form of a marker does not count): nothing is sent. Any other state is
    sent, also when the file comes back to a lane with the content it sent before.
  - The pass started before another lane sent a state of the file: its read may be older, so the offer is ignored and
    the lane reads again. A pass notes a counter of the sent states when it starts, and a change of the sources moves it.
  - `Refresh` answers with the result of the pass that answers it. A lane keeps the results of its last 64 passes; a call
    that waited longer than that for another lane gets the error of the lane's last pass instead.
  - A store adapter must honour its context: a lane that is stopped (its source was removed, or the relay stops) waits for
    its request to end, and a request that ignores its context holds that wait.
  - A file is `Gone` once, when its owner can say so (it has ended a pass since the sources changed, did not fail, and
    does not list the file): what another lane listed earlier does not keep it. A file that no source contains is
    gone when no lane lists it. A sent file that is not gone stays in `Present`.
- **`Present` is complete per place.** A flag set file in a place that was listed and is not in `Present` is gone, so a
  source that lists a place must list all of it. A `Gone` event removes the file at once from the unit table, and the
  claims are decided at the next `Pass`.
- **`Incomplete` isolates a place.** A place that could not be listed (down, throttled, denied, too many keys) is named
  in `Incomplete` and is not in `Present`. The consumer leaves every flag set file of that place exactly as it is: not
  gone, no claim released, last good version kept. The other places are applied. A source sends nothing for a place it
  did not look at in this pass. A pass in which no place could be listed still sends the end of a pass with the place in
  `Incomplete`: for a lane that had not ended one, that is its first report.
- **No pass number.** The consumer counts the passes that it saw itself; an event has no pass number, because a source
  that restarts would begin again.
- **Start-up and readiness.** Every pass end is applied, the first one included: a flag set is served as soon as its own
  source has loaded, and sources never wait for each other.
  - **First pull.** It is complete when no place is in `Pass.Waiting` (the places whose lane has not ended its first
    look) and every expected place was read once (`Config.Expected`: a listing without a failure, even with no object, a
    definition with bytes, one object, or a restore from the cache directory; a place that was read never goes back to
    unread). A place whose first look failed is not read: the status names it in `unreadSources`, `/readyz` says
    `flag-source-unread`, and at the start bound the consumer calls `Config.OnStartFailed` (the relay exits with status
    1). When every place was read or restored, the bound only ends the wait for the live listing. A restored state is served at once and is no first pull: the disk may be partial. The
    consumer reports it as `Status.Ready`, and `/readyz` is ready when it is true and the engine decided the generation
    that the consumer made (applied or rejected). Ready never goes back.
  - **Start bound.** `startTimeout` (default one minute, a top-level key) is ONE deadline for everything that must
    come up: `relaycore.New` computes it once (a time value) and hands it to the polling source (`Config.StartDeadline`),
    the consumer (`Config.StartDeadline`) and the segment stores (`Options.StartDeadline`). The polling lane puts it on
    the requests of the FIRST pass of each source only (`lane.request`, a context deadline below the pass context, so a
    stop is still a stop); the read of an object that is still running at the deadline ends as a failed file with the
    reason `timeout` (`startTimedOut`, `polling/bound.go`), and a listing that is still running fails, so that source
    ends its pass with an incomplete result, while the sources that answered are applied. After the start every object
    has the read bound of the pass: the poll interval, at least 5 s and at most 30 s (`readBound`). The first dial of a segment store takes it too, a
    redial never. The consumer waits on a context of its own run for the deadline and cancels it when the first pull is
    complete. Nothing holds the deadline after the start: no timer, no wrapper in the path of a later poll.
  - **A place that has not reported** is in `Pass.Waiting` and in `Pass.Incomplete`: the status names it (`waitingFor`,
    `incompleteSources`) and `/readyz` says `waiting-for-flag-sets`. A lane whose first pass fails sends the end of a pass too, so
    a failure counts as a report (not as a read).
  - **Ownership at start.** Which source reads a flag set file is decided by the order of the sources and by which
    prefix contains the file, never by which lane answers first, so a later source never serves a file that an earlier
    one may own. A claim between two different files (one name or API key) is decided by rank at each pass end, as on a
    running relay: when the later source loads first, its file is served, and when the earlier one loads the key moves
    to it once, with one generation per move.
  - **A restored state** is served at once. The ids of the restored flag sets are kept until a source confirms them
    (`Status.Unconfirmed`). A restored flag set stays only while a place of one of its connections cannot be listed; it
    goes when that place lists without it, or when every place is listed. Only restored flag sets stay this way: a file
    that this process served and that a place reports gone is gone at once.
  - **Cache writes.** `persist` hands every changed generation to the cache directory from what is known about the read
    connections (plus restored ghosts for cached down connections), without waiting for unread connections; failed saves
    are retried on the next pass.
  - **Claim moves.** While the first pull is open, a name, API key or public flag key that moves to the file of an
    earlier source is logged once (the flag set and the files, never a key) and counted in `Status.ClaimMoves`.

Rules of the contract:

- An event never holds an API key in a message or the text of a file in its detail.
- The consumer never reads a store: the bytes are in the event.

## What is on each side

| Polling source (adapter) | Flag data (consumer) |
|---|---|
| Listing with a continuation token, resume after a rate limit | Validates flag set files, flag files and segments files |
| Version markers, conditional reads, read twice for a local file | Claim rules (order of source and object key) |
| The caps: file size, entries, prefix entries, objects | Last good version of each flag set file |
| The request limit of a connection, one client for each | Coalesces a pass into the next generation |
| Backoff after a failed pass and for a missing flag file | Readiness after the first full pass, `Seed` from the cache directory |

A pass in which no place could be listed sends no `Set` or `Gone`, only an end of a pass that names the place in
`Incomplete` (once, while it keeps failing); objects that it did read are kept, so the next pass does not read them again. A place that could not be listed is named in the `Pass` event and left as it was. An unchanged object
is not sent again.

The consumer validates a flag file once for its content (the SHA-256 of the bytes): an object whose bytes did not change
is not validated again, and a changed YAML flag file is read once into a tree, with the flags that did not change kept
from the last good read. What is refused, and the text of the refusal, are the same as when each check read the file. See
[Performance](performance.md#the-validation-before-the-build).

## Swap the source

A source that is told about changes (a queue, a notification service) implements the same four methods and sends the
same events. The consumer, the claim rules and the engine do not change. The consumer tests run against a fake source
with no store, and that fake is the proof.

## The claim rules in brief

One consumer goroutine owns the state, so there is no lock on the claims. A claim is a flag set name, an API key or a
public flag key. This follows GO Feature Flag: API keys are unique across flag sets and a tie is broken by a fixed order.
Nothing is stored on disk and no memory of the process decides a claim.

- **Order alone decides.** The files are taken in order: by the `Rank` of their source (0 for the `flags` section, then
  1, 2, ... in the order of `flagSets.sources`; a file found under two sources has the lowest), then by object key. Each
  name, API key and public flag key goes to the first file that claims it, by what the file claims now (phase one). A
  file that claims something that an earlier file has is invalid, whatever its last good version says, with the file
  that has the claim in the reason. The rank comes from the trusted bootstrap file, never from a store.
- **A last good version supplies content, never a claim against a current claimant.** A file that keeps its current
  claims but whose content is bad serves its last good content under its current name and API keys, or is a stub. A
  file whose flag set file is not readable now (no current claims) that has a last good version keeps serving it with
  its old claims in phase two, only when nobody owns any of them after phase one; otherwise it is not served and the
  reason names the owner. Public flag keys follow the same two phases.
- **Content read under keys is never served without one.** Every held or restored file carries whether its flag set had
  API keys when it was read (`builtObj.underKeys`, `heldFile.underKeys`; a restored version takes it from the saved flag
  set document).
  - A keyless definition takes no such content: not the last good version (`unit.servable`), not a last good file
    (`serve`), not the member sets or lookup caches of a segments object (`flagruntime.Object.KeyedOnly`).
  - The polling source keeps the same mark on the bytes it read (`want.keyedOnly`). Bytes read while only keyed flag
    sets listed a file, held or from a slow read, are not handed to a keyless one: the file is read again, also when
    the listing did not change (`reusable`). Why: a listing does not show that the file can still be read.
  - Intended exception (the owner's decision: segments are a singleton): when the generation has both a keyed and a
    public flag set that list the same content of a segments file (`flagruntime.Object.KeyedToo`), they share what the
    running object holds, also what was loaded while keyed flag sets alone listed the file. It does not matter which of
    the two listed it first. What can be carried is loaded members of dynamic definitions only (held snapshots and
    cached lookup answers), and only of that file (same connection and key) and of definitions that did not change.
    Flags, rules, definitions and static members come from the content that the public flag set reads itself. A reload
    gives the same members; only their age can differ (a snapshot while the store is down, a lookup answer until its
    ttl). A public flag set never gets a segments file that it does not list.
  - Once a generation is built with the flag set keyless, that content is deleted (`unit.forgetKeyed`).
  - The whole last good version is served as it was built until the current definition has a readable file, so a typo
    in the definition does not drop the flag set. A file that left the definition is dropped from the per-file
    fallback at once.
  - Why: a removed key list together with a failed read must not publish what only key holders could read.
  - New holders of flag or segment content must carry the same mark.
- **The file that has a claim is one that serves it,** or holds it with nothing to serve (a stub). A file that lost a
  claim never blocks another through it, because the files are taken in order.
- **Names are claims because the engine needs them unique:** it keys the flag sets by name (the runtime table, the change
  streams, `/info`, the metric labels), and `flagspec.ValidateFlagSets` refuses two of one name.
- **Replicas agree.** Two consumers that end with the same store state own the same claims, whatever the order of the
  events, the start time or the history. The exception, exactly: a long-running replica differs from a fresh one only in
  "serves its last good content" against "serves nothing" for the same owner, and, in phase two, in "the old owner
  of a file that does not parse now still serves a key that nobody claims" against "nobody serves it". Every key that
  a fresh replica gives to a file goes to the same file on every replica.
- **Claims are read from the flag set file.** A file whose own bytes were read and decoded far enough to know its name,
  API keys and whether it is public has known claims, whatever happens to the files it names. The source sends
  `Unreadable` with the bytes of the flag set file for such a problem. The consumer then keeps a claim-only version (a
  stub) that serves nothing, is never built into a generation, and takes part in the order above as a claimant. It
  never delays readiness.
- **Public flag keys of a stub.** The flag keys of a public flag set are in its flag files, so a stub claims its name
  only.
- **Transient failure of the flag set file itself.** The source sends `Unreadable` with a transient reason and no bytes,
  whether the file was read before or not. Read before: the consumer keeps its claims and last good version. Never read:
  the consumer has nothing to keep, so the file serves nothing and claims nothing (a later file may take its name or API
  key until a pass reads it) and shows in the status as a problem of its own; nothing is put in `Pass.Incomplete`, no
  other flag set of the source waits, and the other flag sets are not touched. The first look of the source has ended,
  so the first pull does not wait for it.
- **Definitive failure of the flag set file itself** (not found, refused, too large, empty, not a flag set file): no
  claims, listed as invalid, blocks nothing.
- **Classification** is in the polling source, from the typed store errors: `ErrNotFound` not-found, `ErrTooLarge`
  too-large, `ratelimit.ErrRateLimited` (`flagsource/objectstore/ratelimit`) and a retryable `FetchError` unavailable, a read that changes under a second
  read unstable, a non-retryable `FetchError` refused. Unavailable and unstable are transient.
- **Isolation.** One failed read marks a connection down for the rest of a pass only after three failures, so one bad
  object does not stop the reads of other flag sets.

What is guaranteed: a claim goes to the first file in the order, the same on every replica. What is not: a file that
cannot be read for a definitive reason claims nothing; the public flag keys of a public flag set that cannot read its
flag files are unprotected; a replica that has a last good version of a file serves its content where a fresh one has none (see Replicas agree).

## Dates

The date of a flag set (the `Last-Modified` header, the dates in `/info`, `lastModified` of the change stream) is a pure
function of the store state that the relay serves: the newest modification time that the store reported among the flag
set file and every flag file and segments file it currently uses. It never comes from the clock of the process, so every
replica that reads the same store gives the same date, the same event bytes and the same `ETag`.

- **Where the time comes from.** The listing of a pass gives the time of the objects it lists. A flag file that no
  listing of the pass covers (named by `key`, outside every source prefix and `prefix` entry) is asked for by its
  folder: one paged list of the folder for the files wanted in it (marker, size, time), at most two pages, or one
  `Head` (`objectstore.Lister`) for a folder with a single wanted file, so it is noticed when it is written again with
  the same bytes, and an unchanged one costs no read. A wanted key that the pages did not show is asked for with
  `Head` (a one-key list when the store has no `Head`) only when the listing did not end in them; when it ended,
  the key is absent. A file that `Head` reports missing can cost one more request: a confirming list of the key, once
  per connection per pass, and only when no request on that connection has succeeded yet in that pass (it tells a
  missing bucket from a missing key). A folder that needed a request for each key is remembered in memory only while a
  flag set file names a key in it (one waiting in the missing-file backoff counts), and its keys are asked for one by
  one in later passes. After `perKeyRetryPasses` (10) passes the folder is listed again. The answers are memoised for
  the pass. A store that cannot list, such as `httpstore`, gives the time with
  the read (`Last-Modified`), and its `ETag` moves with a rewrite.
- **A rewrite with the same bytes** (`aws s3 sync`, a redeploy) is no new generation and no change event. The source
  puts the times in the signature of its events, the consumer submits the same generation with the new dates, and the
  builder gives the flag sets that it did not rebuild a copy with the new date and the same flags (same pointers). The
  change diff of the engine is then empty, so no event is announced.
- **The date is not monotonic.** Removing the newest file of a flag set (or restoring an older version of an object)
  moves the date back. That is accepted: a date kept as the maximum of the past would depend on what one replica saw
  and another did not, and equal answers on every replica matter more. `configsync.Behind` compares the
  `ETag` first; the date decides only when no `ETag` is sent, and then a replica whose date is older than the date named
  is waited for. The provider scenarios of `openfeature/provider_tests` send the `ETag` and the date as the stream gave
  them, and none relies on a date that only grows.

## The object store port and its stores

The polling flag source (`internal/relay/flagsource/polling`) is the code that calls the read port of the object
stores, so the port lives under `flagsource`, next to the change source it serves, and the stores are its adapters.

| Package (below `internal/relay/flagsource/objectstore`) | Layer | What it is |
|---|---|---|
| `objectstore` | port | `ObjectStore`, `Lister` (`ListRequest`, `ListEntry`, `CanHead`, `Head`), `FetchError`, the sentinel errors, `NoLifecycle`, `NoHead`, `ReleaseStores`. It imports no SDK. |
| `dynamostore` | adapter | A DynamoDB table of one connection, answered as one virtual flag file for each partition `v1#<file>` (one flag for each item): a full `Query` first, then the index `changed` and `BatchGetItem`. |
| `s3store`, `filestore`, `httpstore`, `gcsstore`, `azurestore`, `configmapstore`, `mongostore`, `postgresstore`, `redisstore` | adapters | One store each, on its SDK or the standard library. S3, file, GCS and Azure are flag sources that list (each an `objectstore.Lister`; the paging helpers they share are in `storekit`); `configmapstore` (client-go; one request for the whole ConfigMap) and `httpstore` are flag sources that cannot list, so they have no Lister and their sources name a flag set file with `polling.SourceSpec.Key`. `redisstore` lists with `SCAN` and reads with `GET` through the go-redis client that `segmentstore/redisdial.NewClient` builds from the same connection as the segment store (the app layer hands it over, so the two adapters never import each other), and its marker is a SHA-256 of the value, because Redis keeps no version or time. `httpstore.GitHubConfig` makes the same store read the contents API of GitHub (the address, the raw media type, the `ref` query and the rate limit answers are `httpstore.Config` settings, and an adapter may not import another adapter), so it cannot list either; `httpstore.GitLabConfig` does the same for the repository files API of GitLab (`Config.KeyAsSegment` sends a key as one path segment, `KeySuffix` adds `/raw`, `RateLimitPrefix` names the `RateLimit-*` headers); `httpstore.BitbucketConfig` does the same for the source API of Bitbucket Cloud (the branch is a path segment of `BaseURL`, so no new `Config` field was needed, and the fakes of the three APIs share `testhelpers/apifake`). `s3store` asks the connection factory (`internal/connection`) for the client through its own `S3Provider` port, so the two are separate units; the one helper they share, the 304 test of the SDK, is `pkgs/awsnotmodified`. |
| `storekit` | support | What several stores share and that names no SDK: key rules, the bounded body read, the whole-second time rule, the rules of the HTTP and cloud settings. The bootstrap file checks its settings against them. |
| `ratelimit` | support | A decorator of the port: it limits the requests of a store and forwards every capability. |
| `storetest` | testsupport | The conformance suites every store passes: `Run` for reads, `RunLister` for the stores that list. |

The cache directory has its own packages: `internal/cachestate` (core) holds what it saves and restores and its status,
and `internal/statedir` (adapter) is the implementation. `internal/relay/storebuild` (app) turns a connection of the
bootstrap file into a store or a connection spec; `internal/relay/adaptermetric` (app) holds the series that read the
counters of the adapters. The retriever manager is `internal/retrievermanager` (core): the `retriever` package is the
port only.
