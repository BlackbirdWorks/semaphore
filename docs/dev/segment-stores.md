# Segment stores: internals

For developers. The user pages are [Segments - dynamic: Redis](../userguide/configure-flags/segments-dynamic.md) and
[Segments - dynamic: Valkey](../userguide/configure-flags/segments-dynamic.md); the Go options are in
[Segment stores in the Go module](../userguide/configure-flags/segments-dynamic.md).

## Cache, coalescing and breaker (`resolver`)

- All the lookups of a call go out in one pipeline, grouped by segment: one `SMISMEMBER` for a set segment, one `EXISTS`
  per id of a keys segment. On a single node that is one round trip.
- The cache of a segment is a bounded LRU of at most `MaxEntries` answers. A member is cached for `TTL`, a non member for
  the shorter `NegativeTTL`. Unknown answers and errors are never cached. A change of the members shows after at most
  the TTL. `Resolver.Invalidate(segment)` drops the answers of a segment at once. `NoCache` turns the cache off.
- Memory of the cache is about segments x `MaxEntries` x (110 bytes + the bytes of the id). For example 20 segments at
  10000 entries with 64 byte ids is about 35 MB. There is no cap across segments.
- An id longer than `MaxIDBytes` stays unknown and is never sent to the store. With `trimLower`, an id that is not valid
  UTF-8 is not a member and is not sent to the store. A snapshot segment asks the held set with the normalised id and, on a
  miss of an id that normalising changed, once more with the id as sent. The loader of the members must trim and lower in the same way (`strings.ToLower`): use ASCII
  ids when you can.
- When several callers look the same (segment, id) up at once, one of them asks the store and the others wait for its
  answer. A caller whose context ends leaves at once with unknown lookups.
- After `BreakerFailures` consecutive failed calls the breaker of a segment opens: lookups are unknown at once and the
  store is not called. After `BreakerCooldown` one call goes through; if it succeeds the breaker closes. `NoBreaker`
  turns it off. A segment that is not loaded is neither a success nor a failure.

## Failure behaviour of the providers

The provider and the resolver never apply a failure policy: they leave what they cannot answer unknown, and the engine
applies `onError` of the segment definition and of the rule. The evaluation status is then `STORE_ERROR`. With the store
down, a request takes at most the deadline of its context plus a small margin, and with an open breaker it returns
without a network call.

| Cause | Lookups | Error |
|---|---|---|
| Store down, connection broken | all unknown | `redissegment.ErrUnavailable` |
| The timeout of the provider passed while the caller still waited, or a network timeout | all unknown; a failure of the store | `redissegment.ErrTimeout`, which matches `context.DeadlineExceeded` |
| The caller left: its context was cancelled or its deadline passed, or the provider was shut down during the call | the ones answered before keep their answer, the others are unknown; not a timeout, not a failure of the store, the health of the provider does not change, and `Stats.Canceled` counts it, not `Stats.Failures` | `redissegment.ErrCanceled`, which matches `context.Canceled`; `redissegment.ErrCallerDeadline`, which matches `context.DeadlineExceeded`; or `resolver.ErrWaiting` |
| The store replied with an error (no permission, wrong type, loading) for one command | the lookups of that command are unknown | `redissegment.ErrServer` |
| The breaker of the segment is open | unknown, no call | `resolver.ErrCircuitOpen` |
| Segment not in the options, or an id longer than `MaxIDBytes` | unknown, not sent | none |
| Set key missing | not a member (or unknown with `MissingKey: unknown`) | none |
| After `Shutdown` | unknown | `resolver.ErrClosed`, `redissegment.ErrClosed` |

Errors hold a class and counts, never an id, a key or an address.

## Lifecycle

- `Init` checks at the start that `PING` answers and that the commands the lookups use work, on the keys you configured.
  It fails with `ErrInit` naming the command that the store refuses, so an old server or a restricted user is found at
  the start. It probes at most 16 namespaces (`MaxInitProbes`).
- `Shutdown` is safe to call twice. It stops new calls, waits for the calls in flight until its context ends, then ends
  them.
- `Health()` reports whether the provider is ready, closed, and the class of the last failure.

## Sizing

- A segment with more than 1000 ids in a call is several `SMISMEMBER` in the same pipeline. A rule looks up one
  attribute value per term, so calls are small.
- An uncached lookup costs one round trip (tens of microseconds on a local network). With a 30 s TTL a hot id is asked
  about twice a minute, however many requests use it.
- A flood of distinct ids fills the LRU and evicts useful entries: `MaxEntries` bounds it.
- Needs Redis 6.2 or Valkey 7.2 (`SMISMEMBER`), `MULTI`/`EXEC` for the atomic check, `EVALSHA`/`EVAL` for `Script`.

## Cluster notes

- The default set keys have a hash tag for each segment, so the lookups of one segment go to one node, and a temporary
  key with the same tag can be renamed onto the live key. A temporary key without the tag fails with `CROSSSLOT`.
- A call over several segments is a pipeline that the client splits by node: one round trip per node.

## Retries of go-redis

`Dial` does not set the retry options of go-redis, so its defaults apply: `MaxRetries` (3) on a single node, and
`MaxRedirects` (3) on a cluster. A retry runs inside the call timeout, so it cannot make a call longer than `Timeout`,
but it hides short disconnects. To see every transport failure as an unknown lookup at once, set `MaxRetries: -1` (and
`MaxRedirects: -1` on a cluster).

## Valkey provider (`valkeysegment`)

### One round trip per call

All the lookups of a call are one `DoMulti`: one write to the connection and the replies read in order (one batch per
node on a cluster). A set segment is `SMISMEMBER` plus an `EXISTS` of its key; a keys segment is one `EXISTS` per id.
More than 1000 ids of one set are several `SMISMEMBER` in the same `DoMulti`.

Client-side caching is not used: lookups go through `DoMulti`, which valkey-go never caches, and the resolver caches.

### Client settings in detail

| Option | What it trades |
|---|---|
| `pipelining` `always` | The client reads in the background even for a lone call; a disconnect inside a batch keeps the replies already read and a cancel ends the call at once. |
| `pipelining` `auto` (the valkey-go default and the relay default) | A lone call is written and read synchronously and the background reader starts under concurrent load; a transport failure inside a batch loses the whole batch (all unknown) and a cancel is seen only at the deadline: a cancelled lookup returns at its call timeout at the latest, and a reply that arrives after the cancel and before the deadline is returned as the answer (a correct one). A timeout closes the connection, so a store that stops answering cannot make calls queue: every lookup ends at its call timeout. |
| `blockingPipeline` | From this many commands in one call valkey-go moves the call to a dedicated connection, where a cancel waits for the connection to close. `0` keeps every call on the shared connection. |
| `retry` | `true` lets valkey-go send a failed read again behind the call timeout, so a lookup may be sent twice. |
| `ConnWriteTimeout` (relay proxy: `timeouts.io`) | The read and write timeout of each connection. valkey-go applies it to every command of a connection, including the handshake that opens it (it has no separate handshake timeout; `timeouts.connect` can end the handshake sooner), so a value below 1 s is refused: it could fail the start against a healthy store on a link with ordinary latency. It also ends the wait of a call behind a peer that stopped reading until the ring is full. Unset: the value of your client option, else ten call timeouts and at least 1 s (`DefaultConnWriteTimeout`). A value below the call timeout closes connections that are only slow: the relay proxy refuses `timeouts.io` below `lookupTimeout`, the Go option is not checked against `Timeout`. A small value also raises the rate of the background `PING` of valkey-go (it is a fraction of this timeout). |

### Atomic existence check

- A transaction goes to the primary and never to a replica. When `Dial` sees replica reads (`SendToReplicas` or
  `ReplicaOnly`) and `Atomic` is not set, the check is off and one INFO line says so. An explicit `Atomic: true` wins,
  and those lookups go to the primary.
- On a cluster, `EXISTS` and `SMISMEMBER` hash to one slot, so the transaction runs on one node. Do not hide `Mode()`
  of a cluster client behind a wrapper.
- The check costs 4 commands for a set instead of 2, about 10 to 20 percent more time for a call.

### Failures and shutdown

- A transport error keeps the answers that were read; the rest stay unknown with class `unavailable`, `timeout` or
  `canceled`. One rule serves both providers (`segmentcall.Classify`): only the timeout of the provider itself is `timeout`;
  a context of the caller that ended, by a cancel or by its own deadline (or a provider that was shut down), is
  `canceled`, which is no failure of the store. The provider tells them apart by the context of the caller: after the
  call it is ended exactly when the caller cancelled or its deadline passed (a tie is the caller's). The
  resolver does not count such a call for the breaker, and nothing is cached from it (an unknown answer never is). An error reply (`WRONGTYPE`, `NOPERM`) is class `server` and fails only its command. A reply of the wrong
  shape is class `protocol` and no lookup of the call is answered.
- The call ends at its `Timeout` at the latest, except when a slow peer stops reading until the ring of a connection is
  full. With `pipelining: always` (the relay default is `auto`; the default of the Go package `valkeysegment` is still `always`) a cancel by the caller also ends the call at once, but the commands of calls that ended at their timeout or cancel stay queued until the store answers or the connection closes (about 1.5 times `ConnWriteTimeout`), so a store that stops answering under load can fill the ring and hold later calls past their timeout (measured with a store that never answers: 1,500 concurrent lookups, timeout 100 ms, `ConnWriteTimeout` 4 s: the slowest call took 6 s). `auto` has no such wait. A client you pass to
  `New` should be created with `AlwaysPipelining`.
- `Shutdown` stops new calls, waits for the calls in flight until its context ends, then closes an owned client. It is
  safe to call twice.
- Errors, status and metrics hold classes and counts only: never an id, a key, an address or a password.
- On a commodity 4-core machine against one Valkey 8 container, the `valkey` type handled about 52,000 calls per second
  and the `redis` type about 33,000, with 64 to 256 concurrent callers.

## Adding a segment store kind

The connections of the segment stores (`internal/relay/segmentstore`) are core and know no client library. A kind of
store is an adapter package that implements `segmentstore.Kind`: its bootstrap type, the
`segment.StoreCapabilities` of its provider package, and a `Plan` for each connection (the dialer, the dial bound and
the lookup bound). `redisdial` and `valkeydial` are the two kinds today.

1. Make the package `segmentstore/<kind>dial`, with `New()` returning its `Kind`. It builds the client with the tracing hook,
   and with its provider package (one adapter unit) it is the only place that imports the client library. Share SDK-free code through `segmentstore/dialkit`,
   never by importing a sibling kind.
2. Give the bootstrap file the kind: a field of `bootstrap.Connection` for its settings and a case in
   `Connection.Type()` (`internal/relay/bootstrap`). `Plan` receives the `*bootstrap.Connection`, so this schema
   step is needed, and it is outside the segment store packages.
3. Build its client in the seam of its provider (see the telemetry page).
4. Run `dialtest.Run` in the tests of the package (the shared cases: capabilities, plan, refused and served dials,
   tracing, TLS) and add the cases of the kind.
5. Register it: one more argument to `segmentstore.NewKinds` where the relay builds its stores
   (`internal/relay/relaycore/new.go`). Two kinds of one type are an error (`ErrDuplicateKind`). Nothing in the core
   changes.

The catalog of the segment definitions (`flagruntime/segcatalog.go`) marks a dynamic segment with the boolean
`segment.Definition.Dynamic`; the store kind is not part of the definition, the connection of the bootstrap file tells it.

The rule that keeps the core free of client libraries is the layer rule "No client library in the core"
(`TestCheckLayers_Repository`): `segmentstore` and `dialkit` are `core`, so an import of go-redis or valkey-go there
fails the test.
