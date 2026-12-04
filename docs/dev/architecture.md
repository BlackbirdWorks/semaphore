# Architecture: core, ports and adapters

Semaphore is built as a hexagon. The **core** holds what the product does and knows no store, cloud or database. It
talks to the outside only through **ports**, interfaces that it owns. An **adapter** is one implementation of a port,
in a package of its own, on top of one client library. The **application** layer (`cmd/...`) is the only place that
picks an adapter and gives it to the core.

```mermaid
flowchart TB
    subgraph app["app: cmd/..., cmdhelpers/... (wires the core to the adapters)"]
        direction LR
        wiring["relay proxy, CLI, builders"]
    end
    subgraph adapters["adapters: one package each, never import each other"]
        direction LR
        retrievers["retriever/*"]
        exporters["exporter/*, notifier/*"]
        stores["object stores, segment providers,\nsegmentadmin/redisadmin, valkeyadmin,\nsegmentstore/redisdial, valkeydial"]
    end
    subgraph core["core (no client library)"]
        direction LR
        engine["engine, cache, flag state, flag data,\nservices, segmentadmin.Store,\nsegmentstore (connections, Kind port)"]
    end
    subgraph ports["ports: interfaces the core owns"]
        direction LR
        portlist["retriever, exporter, notifier,\nflagsource, objectstore"]
    end
    domain["domain: flag model, evaluation, rules, segments"]
    pkgs["pkgs: shared helpers that know nothing of the application"]
    sdk[("client libraries: AWS, Google, Azure,\ngo-redis, valkey-go, Kafka, pgx, MongoDB")]

    app -->|imports| adapters
    adapters -->|imports| core
    core -->|imports| ports
    ports -->|imports| domain
    domain -->|imports| pkgs
    adapters -->|only adapters and app| sdk
```

An arrow means "may import", and a layer may also import every layer further in (an adapter may import a port and the
domain; the `support` layer of shared helpers sits between ports and core). Nothing imports against an arrow.

## Overview

| Layer | In one sentence |
|---|---|
| `pkgs` | Small shared helpers (context waits, jitter, HTTP clients, URL redaction) that know nothing of the application. |
| `domain` | The flag model, the evaluation, the rules engine, the segment model and the flagspec documents. |
| `ports` | The interfaces the core owns: `retriever`, `exporter`, `notifier`, the change source `flagsource`, the object store. |
| `core` | What the engine and the relay do with the domain and the ports: cache, flag state, flag data, services, the segment admin package `segmentadmin` (its `Store` interface, the import and the edits), and `cmd/relayproxy/segmentstore` (the connections of the segment stores and the `Kind` port, with `dialkit`, the SDK-free helpers the kinds share). |
| `adapters` | One implementation of a port on one client library or protocol, one package each. |
| `app` | The binaries and the builders that choose an adapter for a connection. |
| `testsupport` | Doubles, conformance suites (`storetest`, `segmenttest`, `admintest`) and tools that run the whole system. |

Four rules are enforced by tests in `internal/archtest`, and they run with `go test ./...`:

1. **Import direction.** A package imports only the layers inside its own, and adapters never import each other. A
   package that is in no layer fails. The table is `repositoryRules` in `internal/archtest/repo_layers_test.go`; the
   allow-list for a known violation is empty and only shrinks.
2. **No capability discovery by type assertion.** An optional behaviour of a port is a method of the port, never found
   with `x.(interface{ ... })` or by asserting a port to a wider interface. A wrapper forwards every method.
3. **No client library in the core.** `domain`, `ports` and `core` never import a cloud, database or queue SDK
   (`sdkModules` in the same file: go-redis, valkey-go, the AWS, Google and Azure SDKs, Kafka, pgx, MongoDB, the
   Teams client), nor the two packages of `pkgs` that hand an SDK type to their caller (`pkgs/awsnotmodified`,
   `pkgs/googlecreds`). Only an adapter does. The allow-list for this rule is empty.
4. **JSON: `encoding/json/v2` through `pkgs/jsonkit`.** No file of the repository, test or not, imports `encoding/json`
   (v1), and every `Marshal`, `Unmarshal`, `MarshalWrite` or `UnmarshalRead` of `encoding/json/v2` passes an option set:
   `jsonkit.Wire()` (the bytes that v1 wrote: sorted keys, `null` for a nil slice or map, escaped `<>&`), `jsonkit.Lenient()` (what v1 and GO Feature Flag read: any case of a name, repeated names, invalid
   UTF-8) or `jsonkit.Strict()` (`Lenient` that refuses an unknown member). Why: the defaults of v2 differ from v1 in
   ways that a client, an ETag or a stored file can see. A number that must keep its spelling is a `jsonkit.Number`
   (a typed field, or a `jsontext.Value` read where it is compared; there is no reader of an `any` that keeps numbers). On the request path the same options are passed as arguments by `jsonkit.Marshal`, `MarshalWrite`, `MarshalWireLine` and `Unmarshal`, because a set built for each call costs an allocation. There is no allow-list.

### Adding a segment store kind

The connections of the segment stores (`cmd/relayproxy/segmentstore`) are core and know no client library. A kind of
store is an adapter package that implements `segmentstore.Kind`: its bootstrap type, the
`segment.StoreCapabilities` of its provider package, and a `Plan` for each connection (the dialer, the dial bound and
the lookup bound). `redisdial` and `valkeydial` are the two kinds today.

1. Make the package `segmentstore/<kind>dial`, with `New()` returning its `Kind`. It is the only place that imports the
   client library, and it builds the client with the tracing hook. Share SDK-free code through `segmentstore/dialkit`,
   never by importing a sibling kind.
2. Give the bootstrap file the kind: a field of `bootstrap.Connection` for its settings and a case in
   `Connection.Type()` (`cmd/relayproxy/bootstrap`). `Plan` receives the `*bootstrap.Connection`, so this schema
   step is needed, and it is outside the segment store packages.
3. Add the package to the layer table in `internal/archtest/repo_layers_test.go` (adapter, in the unit of its
   provider package when it imports it), and its client construction to the client allow-list in
   `internal/archtest/repo_clients_test.go`.
4. Run `dialtest.Run` in the tests of the package (the shared cases: capabilities, plan, refused and served dials,
   tracing, TLS) and add the cases of the kind.
5. Register it: one more argument to `segmentstore.NewKinds` where the relay builds its stores
   (`cmd/relayproxy/relaycore/new.go`). Two kinds of one type are an error (`ErrDuplicateKind`). Nothing in the core
   changes.

The catalog of the segment definitions (`flagruntime/segcatalog.go`) still gives a dynamic segment the domain type
`segment.TypeRedis` as a placeholder until the connection tells its kind; it is a value of the domain enum, not a
client, and the enum has no "dynamic" value.

The rule that keeps the core free of client libraries is the layer rule "No client library in the core"
(`TestCheckLayers_Repository`): `segmentstore` and `dialkit` are `core`, so an import of go-redis or valkey-go there
fails the test.

### Where a new adapter goes

1. Make one package for it below its port (`exporter/fooexporter`, `retriever/barretriever`), or next to the core
   interface it implements (`modules/core/segment/segmentadmin/fooadmin`; `segmentadmin.Store` is a core interface, the
   layer table below has it in `core`). It imports the interface, the domain and `pkgs/`, never a
   sibling adapter.
2. Share nothing with a sibling by importing it. Move the shared code to the port package when it names no client
   library (the Lua scripts of the segment admin are in `segmentadmin` for this reason), to a `support` package, or to
   `pkgs/` when it has no application type in its signature.
3. Add the path to the layer table in `internal/archtest/repo_layers_test.go` as an adapter, and a conformance suite
   run if the port has one.
4. Wire it in the builder of the binary (`cmd/relayproxy/events`, `cmd/relayproxy/bootstrap`, `cmd/cli/segment`). The
   core never names it.
5. Run `go test ./internal/archtest/`.

## Reference

The rest of this page is the detailed reference: the change source of the relay, the layer table, the object store
port, how an optional behaviour of a port is stated, and the instrumented clients.

### The change source and the flag data

The relay has one way to learn what to serve: a **change source** finds changes in the stores, and the **flag data**
reacts to them. Nothing is published to the relay.

```text
store (S3, directory) --> change source --events on a channel--> flag data --> engine
  knows the store           polling             plain data         knows the meaning
```

- Package `cmd/relayproxy/flagsource` is the contract: the port `Source` and the event types.
- Package `cmd/relayproxy/flagsource/polling` is the one source today. It knows the store.
- Package `cmd/relayproxy/flagdata` is the consumer. It knows nothing about stores.

#### The port

`flagsource.Source` has four methods, and every capability is one of them (no type assertion):

- `Run(ctx, out)`: send events on the channel, in order for each object, until the context ends. It blocks when the
  channel is full and never drops an event.
- `Refresh(ctx)`: look for changes now and return when that pass has ended (the admin refresh call uses it).
- `Nudge()`: ask for a look now, never blocking; false when the source is waiting after failed passes.
- `Stats()`: what the source did, for `/info` and the metrics.

#### The events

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

#### The contract of a source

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
    look, loaded or failed), or when the start bound passes. A restored state is served at once and is no first pull: the disk may be partial. The
    consumer reports it as `Status.Ready`, and `/readyz` is ready when it is true and the engine decided the generation
    that the consumer made (applied or rejected). Ready never goes back.
  - **Start bound.** `flagSets.startTimeout` (default one minute) is the deadline of a `context.WithTimeout` that
    `Consumer.Run` derives from its own context: no timer, no stored deadline. The consumer ends it when the first pull
    is complete, and a cancelled run leaves no goroutine.
  - **A place that has not reported** is in `Pass.Waiting` and in `Pass.Incomplete`: the status names it (`waitingFor`,
    `incompleteSources`) and `/readyz` says `degraded`. A lane whose first pass fails sends the end of a pass too, so
    a failure counts as a report.
  - **Ownership at start.** Which source reads a flag set file is decided by the order of the sources and by which
    prefix contains the file, never by which lane answers first, so a later source never serves a file that an earlier
    one may own. A claim between two different files (one name or API key) is decided by rank at each pass end, as on a
    running relay: when the later source loads first, its file is served, and when the earlier one loads the key moves
    to it once, with one generation per move.
  - **A restored state** is served at once. The ids of the restored flag sets are kept until a source confirms them
    (`Status.Unconfirmed`). A restored flag set stays only while a place of one of its connections cannot be listed; it
    goes when that place lists without it, or when every place is listed. Only restored flag sets stay this way: a file
    that this process served and that a place reports gone is gone at once.
  - **Cache writes.** `publish` hands a generation to the cache directory only when no place is waiting, so a partial
    generation is never saved; it is served all the same.
  - **Claim moves.** While the first pull is open, a name, API key or public flag key that moves to the file of an
    earlier source is logged once (the flag set and the files, never a key) and counted in `Status.ClaimMoves`.

Rules of the contract:

- An event never holds an API key in a message or the text of a file in its detail.
- The consumer never reads a store: the bytes are in the event.

#### What is on each side

| Polling source (adapter) | Flag data (consumer) |
|---|---|
| Listing with a continuation token, resume after a rate limit | Validates flag set files, flag files and segments files |
| Version markers, conditional reads, read twice for a local file | Claim rules (order of source and object key) |
| The caps: file size, entries, prefix entries, objects | Last good version of each flag set file |
| The request limit of a connection, one client for each | Coalesces a pass into the next generation |
| Backoff after a failed pass and for a missing flag file | Readiness after the first full pass, `Seed` from the cache directory |

A pass in which no place could be listed sends no event; objects that it did read are kept, so the next pass does not
read them again. A place that could not be listed is named in the `Pass` event and left as it was. An unchanged object
is not sent again.

The consumer validates a flag file once for its content (the SHA-256 of the bytes): an object whose bytes did not change
is not validated again, and a changed YAML flag file is read once into a tree, with the flags that did not change kept
from the last good read. What is refused, and the text of the refusal, are the same as when each check read the file. See
[Performance](performance.md#the-validation-before-the-build).

#### Swap the source

A source that is told about changes (a queue, a notification service) implements the same four methods and sends the
same events. The consumer, the claim rules and the engine do not change. The consumer tests run against a fake source
with no store, and that fake is the proof.

#### The claim rules in brief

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
- **Transient failure of the flag set file itself.** Never read: unknown claims. The source sends no event for it and
  puts its place in `Pass.Incomplete`; nothing of that source changes, and the source is a problem in the status until a
  pass reads the file; the first look of the source has ended, so the first pull does not wait for it. Read before: `Unreadable` with a transient reason and no bytes,
  the consumer keeps its claims and last good version, and the other flag sets are not touched.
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

#### Dates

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
  the pass. A store that cannot list (http, Azure, Google) gives the time with
  the read (`Last-Modified`, the properties of the blob), and its `ETag` moves with a rewrite.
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

### The broadcast to WebSocket clients

A change of a flag set reaches the WebSocket clients of that flag set (and only them: a client belongs to the flag set
of its key) through `stream.WebsocketServiceImpl.BroadcastFlagChanges`. It never waits for a client.

- **One message for all.** The diff is encoded once with the JSON encoder of the standard library (the bytes that a
  per-client `WriteJSON` made, newline included) and prepared once as a `websocket.PreparedMessage` (the library builds its frame on the first write and shares it with
  every connection of the same setting). Every client of the
  flag set is handed that same message: nothing is encoded or framed per client, and no per-client byte is spliced in.
  The payload is the same for every client of a flag set, so the wire format did not change.
- **A queue per client.** Each client has a ring of `WebsocketQueueDepth` (64) messages, allocated when it registers.
  A broadcast puts the message in the ring of each client and wakes a writer: the cost per client is one lock and no
  allocation.
- **A fixed pool of writers.** `DefaultWebsocketWriters` (64, `stream.WithWebsocketWriters`) goroutines take clients that
  have messages, write one message each and put the client at the back of the run queue when more wait. A write is
  network I/O, not CPU work, and a client that does not read holds its writer until the write timeout, so the pool is
  larger than the number of cores. Writers start when there is work and end when the service closes.
- **Flag sets do not stall each other.** The run queue is one FIFO per flag set, and a rotation lists the flag sets
  that have clients waiting. A writer takes the first flag set of the rotation, serves the oldest client of it, and the
  flag set goes to the back of the rotation if it still has clients waiting. A flag set holds at most a quarter of the
  pool in flight (`maxWriters/4`, 16 of 64): at its cap it leaves the rotation, and re-enters when one of its writers
  ends. So stalled clients of one flag set cannot pin every writer, a flag set under its cap with work always gets the
  next free writer, and the order of one client and of one flag set does not change. The cap holds when only one flag
  set has work. `Stats().CapDeferred` counts the clients that waited for it.
- **Closing a retired client.** A client that is removed for a full queue is out of the registry and counted by the
  broadcaster, but the broadcaster does no network I/O: a client that waits for a writer gets a close job in the run
  queue of its flag set, served by a writer like a write; a client inside a write is closed by one goroutine for it,
  which ends the write. `BroadcastFlagChanges` must be called from one goroutine for the service (the relay's single
  lane does).
- **A client that joins.** The handler registers the connection, then reads the snapshot (the number of the swap) of
  the state it serves, and gives it to the service (`Baseline`). From the registration until the baseline the
  connection is held (`RegisterAnonymous` and `RegisterKeyed` hold it): broadcasts are queued for it, and no writer
  takes one before the baseline is known. Then the messages of swaps that are older than the baseline are dropped
  (the client has their changes), and the others are written in order, once each: a swap is published before it is
  broadcast, so a change that is broadcast after the registration is either in the baseline (and then its own diff is
  still sent: the client may not have it, and a repeat names the same flags with the same values) or newer than it.
  A change that is broadcast before the registration is in the state that the baseline names. A keyed connection is
  held from `RegisterKeyed`, not from the check of its key: a change that comes between the two waits for it, and a
  key that was revoked by then ends the connection before anything is written. The change worker merges the changes
  of one flag set that wait together, so a client can get two swaps as one message; the service itself never merges,
  reorders, drops (but for the older swaps above) or repeats a message. A burst of `WebsocketQueueDepth` swaps while
  a connection is held closes it like any slow client.
- **Order and one writer per connection.** A client is in the run queue once, so its writes are serial and in the order
  of the broadcasts. The ping loop shares the connection mutex of `threadSafeConn`, so a ping and a broadcast never
  interleave.
- **The write deadline.** Each write runs under the write timeout (`stream.WithWriteTimeout`, ten seconds by default,
  set on the connection as a deadline).
- **The slow client rule.** A message is a diff: it can be neither merged with the next one nor dropped. A client whose
  write fails or times out, or that has `WebsocketQueueDepth` messages waiting, is closed and removed. It reconnects and
  fetches the state again, which is the recovery of the protocol. The others are not delayed by it, except that a stalled client holds a
  writer until its write times out: the clients of its own flag set wait if the flag set's share of the writers is
  stalled, the other flag sets do not.
- **Observable.** `WebsocketServiceImpl.Stats` counts the writes, the timeouts, the write errors, the clients closed
  for a full queue, the messages pending and the live writers; the `semaphore_streams_websocket_*` metrics expose them.
  `WaitIdle` waits until nothing is queued.
- **Shutdown.** `Streams.Close(ctx)` stops the change workers, waits (within ctx) for the writers to take what was
  queued, then closes the SSE service and the websocket service, each with `Close(ctx)`: it removes the clients, closes
  the connection of a client that is being written to (which ends its write) and lets the writers close the others,
  each with a close frame when no write is in progress on it; queued messages are dropped; it returns when the
  writers and the closes ended, or with an error at the end of ctx. A connection that registers after the close is
  closed at once.

### Shutdown

The signal context runs the relay; `Shutdown` runs on a new context that the signal does not cancel (the second
signal does, and that is the hard stop). The order is the one of the owner: readiness off and the drain delay (new
traffic drains), the streams and the HTTP servers under the timeout; then the exporters drain, each in a window of its
own (`drainTimeout`, from the end of the servers, not taken from the timeout), and are stopped only when it has passed;
then the rest (loops, notifiers, stores) and last OpenTelemetry with its own bound. Every stop method that can wait
takes `ctx` as its first parameter (`Stop(ctx)`, `Shutdown(ctx)`, `Close(ctx)`) and returns an error that wraps the
cause of ctx and says what it abandoned. A component that starts goroutines
keeps them in a `ctxwait.Group` and joins them with `Wait(ctx)`: the join never waits for ever, and a wait that gives
up starts no goroutine of its own. `exporter.Manager.Stop(ctx)` cancels the `Export` call in progress at the
deadline and returns a `*exporter.StopError` with the number of events it did not send.

### Layers and the import direction

Every package of the module is in one layer, and a layer imports only the layers inside it. `internal/archtest` reads
the imports of the non-test files (the same builds as the assertion check) and fails for an import against the
direction. For the two innermost layers (`pkgs` and `domain`) it reads the test files too: a test there may use the
doubles and fixtures of `testsupport`, and nothing from an outer layer. The table is data in `internal/archtest/repo_layers_test.go`: a path pattern for each layer, and the layers
that each one may import.

| Layer | What is in it | May import |
|---|---|---|
| `pkgs` | shared code that knows nothing of the application (`pkgs/...`) | `pkgs` |
| `domain` | flag definitions, evaluation, contexts, the segment model, the rules engine, the document model (`flagspec`) | `pkgs` |
| `ports` | the interfaces that the core owns: `retriever`, `exporter`, `notifier`, `flagsource`, `flagsource/objectstore` | `pkgs`, `domain` |
| `core` | what the engine and the relay do with them: the engine, the cache, flag state, flag data, the config, the services | `pkgs`, `domain`, `port`, `support` |
| `support` | helpers that several adapters share and that name no adapter | `pkgs`, `domain`, `port` |
| `adapters` | one implementation of a port: a store, an exporter, a notifier, a retriever, a segment provider, a segment admin store, the HTTP side | the layers above, and itself inside one unit |
| `app` | the binaries and the wiring of the core to the adapters (`cmd/...`) | everything but `testsupport` |
| `testsupport` | doubles, conformance suites, load and fleet tools | everything |

- **Adapters never import each other.** A unit is one adapter: each package below `retriever`, `exporter` and
  `notifier`, each segment provider, each segment admin store (`segmentadmin/redisadmin`, `segmentadmin/valkeyadmin`), the stores, and the HTTP side of the relay. What two adapters share goes to a
  `support` package, or to `pkgs/` when it knows nothing of the application.
- **`pkgs/` imports nothing of the application.** It may import the standard library and third-party packages. A helper
  that two layers need and that has no application type in its signature belongs there, one small package for each
  concern (`ctxwait`, `jitter`, `poller`, `boundedio`, `nilguard`, `httpclient`, `urlredact`, `signer`, `stringsx`, `protocol`,
  `googlecreds`). Before you write a small helper, look there and in the standard library (`cmp.Or`, `maps.Keys`,
  `slices`).
  A loop that runs on a schedule (interval, jitter, backoff, stop by context) is `pkgs/poller`: `internal/archtest` fails for a
  `time.NewTicker` or `time.Tick` in non-test code outside it. A wait on a timer (`time.After`, `time.NewTimer`, `Timer.Reset`, `time.Sleep`) inside a `for` loop fails too, outside it and `pkgs/ctxwait` (that directory is exempt from the loop waits only, not from the ticker rule). The exceptions are the loops on the allow-list of `poller_test.go`.
  A stream that the program does not trust is read with `pkgs/boundedio`, which refuses what is above the limit with a typed error: `internal/archtest` fails for an `io.ReadAll` in non-test code outside it, except the reads on the allow-list of `repo_readall_test.go`. A nil logger becomes a discard logger with `nilguard.LoggerOrDiscard`, never a handler built on the spot.
- **`domain`, `ports` and `core` import no client library.** The check lists the SDKs of the clouds, databases and queues (`sdkModules`) and fails for an import of one from a non-test file of these layers, or of `pkgs/awsnotmodified` or `pkgs/googlecreds`,
  the two helpers of `pkgs` that carry an SDK type (no package of these layers imports them today). A test file of
  these layers is not read for this rule. Only adapters and the application import them. The allow-list for this rule is empty; `segmentadmin` was the last package that broke it.
- **A package in no layer fails the check.** Add a rule for it in the table when you add a package.
- **`cmd/...` wires.** A binary is the only place that names an adapter next to the core. `cmd/cli/segment` picks `redisadmin` or `valkeyadmin` for a connection; `segmentadmin` itself imports no client library.

#### Adding an adapter

1. Make a package for it below the port (`exporter/fooexporter`). It imports the port and `pkgs/`, never a sibling.
2. If it needs something that a sibling has, move that to `pkgs/` (no application type) or to a `support` package, and
   add the rule to the table.
3. Wire it in the builder of the binary (`cmd/relayproxy/events`, `cmd/relayproxy/bootstrap`). The core does not name it.
4. Run `go test ./internal/archtest/`.

#### The allow-list

The imports that go against the direction today are listed in `keptImports` of the same file: the importing package,
the imported package, the number of files that import it, and the reason with what removes it. The list only shrinks: a
new violation is not added to it, it is fixed. An entry whose import is gone fails the test (remove it), and so does an
entry with too high a count. The list is empty now: the last two entries were tests of `flagspec` and `flagdef` that
decoded flag files with the converter of the cache, and the converter (`dto.ConvertToFlagStruct`) is in the domain,
with the flag document model. The mechanism stays, with its stale check, for the next import that has to be let through.
`internal/cache` keeps a forwarding `ConvertToFlagStruct` only for `flagspec/flagcheck`, which another pull request
changes.
The segment providers share `modules/core/segment/redisproto`, the object-store exporters share `exporter/filebatch`,
the retrievers that fetch over HTTP share `retriever/shared`, and the object stores share `flagsource/objectstore/storekit`.

#### The object store port and its stores

The polling flag source (`cmd/relayproxy/flagsource/polling`) is the code that calls the read port of the object
stores, so the port lives under `flagsource`, next to the change source it serves, and the stores are its adapters.

| Package (below `cmd/relayproxy/flagsource/objectstore`) | Layer | What it is |
|---|---|---|
| `objectstore` | port | `ObjectStore`, `Lister` (`ListRequest`, `ListEntry`, `CanHead`, `Head`), `FetchError`, the sentinel errors, `NoLifecycle`, `NoHead`, `ReleaseStores`. It imports no SDK. |
| `s3store`, `filestore`, `httpstore`, `gcsstore`, `azurestore`, `configmapstore`, `mongostore`, `postgresstore`, `redisstore` | adapters | One store each, on its SDK or the standard library. S3, file, GCS and Azure are flag sources that list (each an `objectstore.Lister`; the paging helpers they share are in `storekit`); `configmapstore` (client-go; one request for the whole ConfigMap) and `httpstore` are flag sources that cannot list, so they have no Lister and their sources name a flag set file with `polling.SourceSpec.Key`. `redisstore` lists with `SCAN` and reads with `GET` through the go-redis client that `segmentstore/redisdial.NewClient` builds from the same connection as the segment store (the app layer hands it over, so the two adapters never import each other), and its marker is a SHA-256 of the value, because Redis keeps no version or time. `httpstore.GitHubConfig` makes the same store read the contents API of GitHub (the address, the raw media type, the `ref` query and the rate limit answers are `httpstore.Config` settings, and an adapter may not import another adapter), so it cannot list either; `httpstore.GitLabConfig` does the same for the repository files API of GitLab (`Config.KeyAsSegment` sends a key as one path segment, `KeySuffix` adds `/raw`, `RateLimitPrefix` names the `RateLimit-*` headers); `httpstore.BitbucketConfig` does the same for the source API of Bitbucket Cloud (the branch is a path segment of `BaseURL`, so no new `Config` field was needed, and the fakes of the three APIs share `testhelpers/apifake`). `s3store` asks the connection factory (`internal/connection`) for the client through its own `S3Provider` port, so the two are separate units; the one helper they share, the 304 test of the SDK, is `pkgs/awsnotmodified`. |
| `storekit` | support | What several stores share and that names no SDK: key rules, the bounded body read, the whole-second time rule, the rules of the HTTP and cloud settings. The bootstrap file checks its settings against them. |
| `ratelimit` | support | A decorator of the port: it limits the requests of a store and forwards every capability. |
| `storetest` | testsupport | The conformance suites every store passes: `Run` for reads, `RunLister` for the stores that list. |

The cache directory has its own packages: `internal/cachestate` (core) holds what it saves and restores and its status,
and `internal/statedir` (adapter) is the implementation. `cmd/relayproxy/storebuild` (app) turns a connection of the
bootstrap file into a store or a connection spec; `cmd/relayproxy/adaptermetric` (app) holds the series that read the
counters of the adapters. The retriever manager is `internal/retrievermanager` (core): the `retriever` package is the
port only.

### Ports and capabilities

### The rule

A port is an interface that the core or the application layer owns: the object store, the retriever, the exporter,
the event store, the segment provider, the websocket connection. An implementation of a port may have behaviour that
others do not: releasing a client, closing idle connections, counting dropped events.

- The behaviour is part of the port, as an explicit method. The compiler then checks every implementation.
- Non-test code never finds a behaviour of a port with a type assertion (`store.(io.Closer)`,
  `x.(interface{ CloseIdleConnections() })`).
- Why: a wrapper that forgets the behaviour hides it without an error, and an implementation that forgets it passes the build.

### Adding a capability to a port

Pick the form that reads best for the port.

- A method on the port, with an embeddable no-op default, when most implementations have the behaviour or when a
  caller must always be able to call it.
  - Example: `objectstore.ObjectStore` has `Close() error` and `CloseIdleConnections()`. A store that has nothing to
    release embeds `objectstore.NoLifecycle`; one that has something defines the method, which wins over the embedded one.
- A small struct returned by the constructor, or by a method of the port (`Capabilities()`), with the capabilities
  as fields (nil when absent), when the capability is rare, or when the code that uses it must know whether the
  implementation has it (an absent check is not the same as a check that does nothing).
  - Example: `segment.Provider` has `Capabilities() segment.Capabilities`; a provider with none embeds
    `segment.NoCapabilities`. `service.FlagSet`, `service.FlagSetResolver` and `service.Monitoring` do the same.
- A dispatch on the generation of a contract that user code implements (the three `Init` signatures of a retriever,
  the three generations of an exporter) is made in one place (`retriever.Adapt`) and is in the kept list. So are the
  two optional capabilities of the one-method retriever port (`CommonInitializableRetriever`, `FormatHinter`): user
  code implements the port, so it cannot gain a method or a capabilities struct.
- Add `var _ Port = (*Impl)(nil)` next to every implementation.
- No reflection and no `any` to look for the capability.

### Wrappers forward every capability

A wrapper (metrics, logging, caching, retry, counting, redaction) implements the whole port and forwards each method
to the value it wraps. It never embeds the no-op default: when a method is added to the port, the build of a wrapper
that forgot it fails.

```go
func (w *loggingStore) Close() error { return w.inner.Close() }
func (w *loggingStore) CloseIdleConnections() { w.inner.CloseIdleConnections() }
```

One exception: a wrapper that does not own the store it wraps embeds `NoLifecycle` and says so in its comment. A wrapper around the store of a connection that the relay core releases once
(`ReleaseStores`) is the case: forwarding `Close` there would close a store twice.

An owner that stops using several stores calls `objectstore.ReleaseStores`: the idle connections of every store, then
the client of every store, each once, in the given order.

### The check

`internal/archtest` type-checks the non-test, non-generated Go files of the module (several builds, see the limits
below) and runs as a Go test (`go test ./internal/archtest`, part of `go test ./...`). It fails for:

- An inline interface assertion or type switch case: `x.(interface{ Close() error })`.
- An assertion or type switch case to an interface on a value whose static type is an interface of this module (a
  port): `store.(io.Closer)`.
  - Also through a conversion to `any` or `interface{}`, with or without parentheses: `any(store).(io.Closer)`.
  - Also through a type parameter that a port constrains (`func f[P Port](p P) { any(p).(io.Closer) }`), and an
    assertion of a port to a type parameter (`any(store).(T)`).
- An assertion or type switch case of a value of type `any` to an interface of this module: `store.(segment.Provider)`.
  A function that takes `any` to look for capabilities is the same defect one step earlier: pass a typed value that
  states them (`segment.StoreCapabilities`, built by the adapter). Not found: `context.Value` results, library interfaces
  (`http.Flusher`), concrete types, `errors.As` targets.

The allow-list is data in `internal/archtest/repo_test.go`: file, function, asserted type, group, reason. It holds
only the group `kept`: a standard-library or third-party contract (for example `Unwrap() []error` of joined errors, or
the go-redis client types), or a dispatch on the generations of a contract. Say which in the reason. An entry that
matches no assertion fails the test, so remove the entry with the assertion.
- An assertion that is not listed fails with the file, the line and what to do. Do not add an entry to hide a
  capability of a port: add the method to the port.
- An entry allows `Count` assertions of its type in its function (default 1). The count is exact, in both directions:
  - More sites than the count: the extra site fails, so a function cannot gain a second assertion unnoticed.
  - Fewer sites than the count: the entry fails ("too high"), so lower the count or remove the entry.

Assertions to a concrete type (`err.(*FetchError)`), and from `any` or from a standard-library interface to a
standard-library interface (`http.ResponseWriter` to `http.Flusher`), are not flagged.

#### Limits of the check

- A port handed to a helper that takes `any` and asserts there is not found: `func helper(v any) bool { _, ok :=
  v.(io.Closer); ... }` called as `helper(port)`. The helper alone is an assertion from `any` to a standard-library
  interface, which the rule leaves out. Review rejects it.
- The default build (`docker` and `bench` tags, the machine's operating system, no cgo) is type-checked in full, from
  source: every package of the listing is parsed and checked in this process, the packages of the module with their
  function bodies and all others without (nothing is compiled, so the cost does not depend on the build cache).
- A file that the default build does not see is only parsed, never type-checked. These builds are listed, one `go list`
  each: `GOOS=windows` with `docker,bench`, `GOOS=js GOARCH=wasm`, no tags, `race`, `race,docker,bench` and `pgo`.
  - Such a file is flagged for an assertion to an inline interface, and for an assertion to a name that is an
    interface declared in the module (in the same package, or in a module package that the file imports).
  - The value that is asserted is not looked at. An assertion of a port to a standard-library or third-party interface
    (`port.(io.Closer)`) in such a file is not found; neither is one through a type alias or a dot import.
  - Review is the guard for those files. Keep platform and tag files small and free of assertions.
  - A file for another operating system or tag, or a combination of tags that none of these builds, is not checked.
- A site that several scans see is reported once, by its position.
- A wrapper that embeds `NoLifecycle` (or another no-op default) instead of forwarding passes the check: it finds
  assertions, not missing forwards. Review is the guard; the one allowed case is above.
- The allow-list names a type by package name and type name (`capabilities.Cap`). Two interfaces with the same package
  name and type name asserted in one function of one file cannot be told apart. This needs a contrived layout.
- A file with `import "C"` is not listed with `CGO_ENABLED=0` and so is not scanned. The module has none; keep it so.
- Version dispatch is a kept exception: the type switch of `dataExporterImpl.sendEvents` on the union type
  `CommonExporter` chooses between three generations of the exporter contract. It is not an optional capability, and
  has an allow-list entry with that reason.
- Type switches and assertions in test files are not checked: tests may use them.

#### The `flagspec` package after publishing went away

The relay builds a `Document` (kind `Manifest`) of its own for each generation: the identity of the content and the format of the cache
directory. No program writes one for the relay any more, and the user page of the package shows flag files and
segments files only.

- Decision: the exported API of `flagspec` stays as it is (the Go API is internal, nothing imports this module).
  The functions that only publishing used (`ObjectKey`, the upload order, the signatures that were removed) are
  not removed in this change: the cache directory and the tests still use the `Document` types.
- A later change may move the `Document` types to the package that uses them.
- The cache directory (`cacheDir`, optional) holds `snapshot.json` (the encoded `Document` and what it
  names) and `objects/`. Earlier versions wrote `manifest.json` with the key `manifest`; a directory like that is read
  once, without a log line, and `manifest.json` is removed after the first save. A `VERSION` of the earlier name is
  still ours and is left as it is.
- Rollback: a relay rolled back to the previous version finds a cache it does not know. A fresh directory has the new
  `VERSION`: the old code logs one error ("cache directory refused: the relay runs without one", reason
  `foreign-version`) and runs without the cache. A directory upgraded in place keeps the old `VERSION` but has no
  `manifest.json` any more: the old code starts empty without an error. Either way it reads from the stores and does
  not fail to start.

### Instrumented clients

Every outgoing client of the relay is built through its seam, and the seam gives it the OpenTelemetry providers. The providers are plain values, `tracing.Providers` of `pkgs/tracing` (a tracer provider, a meter provider and a propagator), that the startup wiring (`cmd/relayproxy/relayapp`) takes from the OpenTelemetry service and puts in `relaycore.Deps.Tracing`. Nothing is process-wide for them: a client never reads the global provider. With OpenTelemetry off the value is zero, `Enabled()` is false, and a client is built without any instrumentation: nothing wraps it and no call costs anything.

| Family | Seam | Instrumentation (stock, with the options of the library) |
|---|---|---|
| `net/http` | `tracing.Providers.Transport` and `HTTPClient`, over `pkgs/httpclient` | `otelhttp.NewTransport`: client span and `traceparent` and `baggage` headers |
| S3, SQS, STS | `internal/connection` (`Factory`, `WithTracing`) | the tracing of the AWS SDK: `smithyoteltracing.Adapt(tracerProvider)` in the options of the client |
| Redis | `cmd/relayproxy/segmentstore/redisdial` | `redisotel.InstrumentTracing`, the statement is not recorded |
| Valkey | `cmd/relayproxy/segmentstore/valkeydial` | `valkeyotel.NewClient` |
| SQS, Kinesis, Redshift exporters | `cmd/relayproxy/events` (`Builder`), with `connection.Factory.SQSOptions`, `KinesisOptions` and `RedshiftOptions` | the same tracing of the AWS SDK, given as the option of the client; the exporter packages take `[]func(*Options)` and import no instrumentation |
| Google Cloud Storage and Azure Blob Storage flag stores | `gcsstore.Config.Tracing`, `azurestore.Config.Tracing` | `otelhttp` on the transport the store gives the client (`azblob` starts no span, so `azotel` would record nothing) |
| Redis flag store | `redisdial.NewClient` (the `redisotel` hook; the statement is not recorded, so no key or value is in a span) | one client span for each command |
| MongoDB flag store | `mongostore.Config.Tracing` | `otelmongo`, the stock monitor of the driver, with the command attribute off; the message of a failed command is replaced, so no span holds a filter, a document or the URI |
| PostgreSQL flag store | `postgresstore.Config.Tracing` | `otelpgx`, the stock tracer of the driver, wrapped so that a span holds no statement, no parameter, no user and no message of a failure (only its SQLSTATE); it makes spans below a recording span only, so a read is traced as a child of the poll pass |
| Kubernetes ConfigMap flag store | `configmapstore.Config.Tracing` | `otelhttp` as the `WrapTransport` of the client-go setting; the token is added outside it, so no span holds it |
| Azure exporter | `events.Builder` (`azureOptions`) | `otelhttp` on the transport, through `azblob.ClientOptions` |
| Google Cloud exporters (Storage, Pub/Sub, BigQuery) | the Google API transport | the library's own `otelhttp` and `otelgrpc` with the global providers that the relay installs |
| exporter flush | `countingExporter.Export` (`cmd/relayproxy/events`) | one `exporter.flush` span with the plain tracer API: the parent of the calls of the flush |

The relay adds no span processor, sampler, propagator, exporter wrapper or attribute rewriting: what a library records is what the backend gets. Background work (a poll pass, the refresh of a segment set, a batch of queue messages) starts a span with the plain tracer API (`Providers.Start`), so that the requests it makes are children and not loose spans. Work for a request uses the context of the request, so its calls are children of the server span.

`internal/archtest` (`TestClients_Repository`) fails when non-test code builds an HTTP client or transport, an AWS, Redis, Valkey, Google Cloud, Azure, Kafka, Pub/Sub, MongoDB, PostgreSQL or Kubernetes client outside its seam. The clients that have no seam yet are in the allow-list of that test, each with its reason (a client that is built by a library package for an embedding program, a client of the CLI, which runs no OpenTelemetry, or one left untraced by decision); the list only shrinks (an entry for a client that is gone fails too).

#### Adding a client

1. Build the client in the package of its seam, and pass `tracing.Providers` to the function that builds it (a field of its config, or an argument). Use the instrumentation that the library offers or recommends, with its own options. Do not write a middleware, a wrapper around the spans or a propagator.
2. With `providers.Enabled()` false build the client exactly as before.
3. Start a span with `providers.Start` for work that no request starts, and give its context to the calls.
4. Test it with the in-memory exporter (`tracetest.SpanRecorder`): the span, its kind, its parent, the error status of a failing call, the headers where the protocol has them, and that no attribute holds a credential. No test may change the global OpenTelemetry state.
5. Remove the entry of the client from the allow-list of `internal/archtest/repo_clients_test.go`, or add the seam to the rules there.

### OpenTelemetry export

Export is always asynchronous and non-blocking: spans go through the batch span processor (a full queue drops spans) and metrics through a periodic reader. A slow or dead collector costs dropped telemetry, never request latency, and OpenTelemetry stops last, after the core, and waits at most its own stop bound (3 seconds) for a final flush. `internal/archtest` fails for non-test code that references `sdktrace.WithSyncer`, `sdktrace.NewSimpleSpanProcessor` or `sdktrace.WithBlocking`; there is no allow-list.
