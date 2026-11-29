# Segments - dynamic: Redis

Three Go packages serve dynamic segments from Redis or Valkey with go-redis (Redis 6.2 or later, Valkey 7.2 or later: the store needs `SMISMEMBER`, and `MULTI` and `EXEC` for the atomic existence check, or `EVALSHA` or `EVAL` with `Script`):

- `modules/core/segment/redissegment`: a `segment.Provider` that reads the members with go-redis. It only reads, so a read-only ACL user is enough (see ACL below).
- `modules/core/segment/resolver`: a `segment.Provider` that wraps any provider with a cache, coalescing and a circuit breaker for each segment.
- `modules/core/segment/segmenttest`: the conformance suite of a `segment.Provider`, for the providers that come later.

Looking for the `valkey` type (valkey-go, automatic pipelining)? See [Segments - dynamic](segments-dynamic.md) for how to choose between the two types.

See [Segments](segments.md) for the rule syntax and the three answers (member, not member, unknown).

## Data model

A segment is either a set (default) or one key per member.

| Layout | Key | Lookup |
|---|---|---|
| `set` | `<prefix>{<name>}` (the default) or the key you set | `SMISMEMBER key id...` |
| `keys` | `<prefix><name>:<id>` (the default) or `<your prefix><id>` | `EXISTS key` for each id |

- The default prefix is `semaphore:segment:`. The `{name}` is a hash tag: a temporary key with the same tag (`semaphore:segment:{beta}:tmp`) is in the same cluster slot, so `RENAME` works.
- A segment that is not in the provider options is never looked up (its lookups stay unknown). A flag cannot choose a key.
- With the `keys` layout an empty id is not looked up (it stays unknown): the key would be the bare prefix.
- Members are compared byte for byte. The provider does not normalise or hash ids; the resolver can trim and lower them (see below). Hashing is not done yet.

## Load members

```shell
# set layout
redis-cli SADD 'semaphore:segment:{beta}' alice carol
# keys layout
redis-cli SET flag:alice 1
```

To replace a large set without readers seeing a half-built set, build it under a temporary key with the same hash tag, then swap:

```shell
redis-cli DEL 'semaphore:segment:{beta}:tmp'
redis-cli SADD 'semaphore:segment:{beta}:tmp' alice carol dave   # in batches
redis-cli RENAME 'semaphore:segment:{beta}:tmp' 'semaphore:segment:{beta}'
```

`RENAME` is atomic: a reader sees the old set or the new one, never a missing key. `semaphore-cli segment import` does this for you, see [Segment](../tooling/segment.md). Deleting the live key and then rebuilding it is not atomic: for a moment the segment is not loaded (see Missing key).

## Use it

```go
store, err := redissegment.New(redisClient, &redissegment.Options{ // a go-redis client with ContextTimeoutEnabled
    Segments: map[string]redissegment.SegmentOptions{
        "beta":    {},                                               // set at semaphore:segment:{beta}
        "flagged": {Layout: redissegment.LayoutKeys, Key: "flag:"}, // keys flag:<id>
    },
    Timeout: 50 * time.Millisecond, // per call, under the context of the caller
})
// ...
provider, err := resolver.New(store, &resolver.Options{
    Segments: map[string]resolver.SegmentOptions{
        "beta": {TTL: time.Minute, NegativeTTL: 10 * time.Second, MaxEntries: 50000},
    },
})
client, err := ffclient.New(&ffclient.Config{ /* ... */ Segments: catalog, SegmentProvider: provider })
```

- `redissegment.New` takes any go-redis client (a single node, a failover set or a cluster). `Dial` builds the client from
  `redis.UniversalOptions`.
- The client must have `ContextTimeoutEnabled` set and must not disable its read or write timeout, and none of its read,
  write or dial timeouts may be positive and below 1 s: `New` and `Dial` refuse it with `ErrInvalidOptions`. The relay
  proxy enforces the same bound on `timeouts.connect`, `timeouts.read` and `timeouts.write` of a `redis` connection:
  raise such a value to `1s` or remove it.
- The resolver is optional: without it every call goes to the store. With it, a call is: normalise, cache, breaker, one
  coalesced call to the store.

## Defaults

| Setting | Default |
|---|---|
| `redissegment` `Timeout` (one call) | 100 ms |
| `redissegment` `KeyPrefix` | `semaphore:segment:` |
| `redissegment` `MissingKey` | `notMember` |
| `redissegment` `Atomic` (the atomic existence check, only with `MissingKey: unknown`) | on (`MULTI`/`EXEC`) |
| `redissegment` `Script` (the check as a Lua script) | off |
| `resolver` `TTL` (members) | 30 s |
| `resolver` `NegativeTTL` (non members) | 5 s |
| `resolver` `MaxEntries` (each segment) | 10000 |
| `resolver` `BreakerFailures` (consecutive failed calls) | 5 |
| `resolver` `BreakerCooldown` | 10 s |
| `resolver` `CallTimeout` (the shared call) | 2 s |
| `resolver` `Normalize` | `none` (the other value is `trimLower`) |
| `resolver` and `redissegment` `MaxIDBytes` (longest id that is looked up) | 512 |
| `redissegment` `MaxIDsPerCommand` (ids in one `SMISMEMBER`; not applied to `Script`) | 1000 |

`Options.Default` sets the values of the segments that `Options.Segments` does not name.

## Cache, coalescing and breaker

- All the lookups of a call go out in one pipeline, grouped by segment: one `SMISMEMBER` for a set segment, one `EXISTS`
  per id of a keys segment. On a single node that is one round trip.
- The cache of a segment is a bounded LRU of at most `MaxEntries` answers. A member is cached for `TTL`, a non member for
  the shorter `NegativeTTL`. Unknown answers and errors are never cached. A change of the members shows after at most
  the TTL. `Resolver.Invalidate(segment)` drops the answers of a segment at once. `NoCache` turns the cache off.
- Memory of the cache is about segments x `MaxEntries` x (110 bytes + the bytes of the id). For example 20 segments at
  10000 entries with 64 byte ids is about 35 MB. There is no cap across segments.
- An id longer than `MaxIDBytes` stays unknown and is never sent to the store. With `trimLower`, an id that is not valid
  UTF-8 stays unknown too. The loader of the members must trim and lower in the same way (`strings.ToLower`): use ASCII
  ids when you can.
- When several callers look the same (segment, id) up at once, one of them asks the store and the others wait for its
  answer. A caller whose context ends leaves at once with unknown lookups.
- After `BreakerFailures` consecutive failed calls the breaker of a segment opens: lookups are unknown at once and the
  store is not called. After `BreakerCooldown` one call goes through; if it succeeds the breaker closes. `NoBreaker`
  turns it off. A segment that is not loaded is neither a success nor a failure.

## Missing key

Redis and Valkey delete a set that becomes empty, so an emptied segment and a missing one are the same. By default
nobody is in a segment that does not exist: replace a segment atomically with a rename, not by deleting it and adding
the members again.

| `MissingKey` | A non-member of a set whose key does not exist is |
|---|---|
| `notMember` (default) | not a member, and no `EXISTS` is sent |
| `unknown` | unknown: the segment is not loaded, and the engine applies the failure policy (opt-in) |

A member is always a member. The `keys` layout cannot tell a missing member from a segment that is not loaded.

### Atomic existence check

With `MissingKey: unknown` the existence check is atomic by default (`MULTI`/`EXEC`), so the lookup answers from one state
of the set. The user needs `+multi +exec`. On a cluster each set is a transaction of its own. `atomic: false` in the relay
proxy (`Atomic: &false` in Go) sends the two commands in one pipeline instead, with a short gap: a segment loaded for the
first time can read as not a member until the answer leaves the cache (`NegativeTTL`), never as a false member.
`Script: true` uses one Lua script (`+evalsha +eval`) instead.

**Upgrade.** `atomic: true` used to mean the Lua script. Now `atomic` is the `MULTI`/`EXEC` check and is on by default,
and the script is `script: true`. A user of a read-only ACL without `+multi +exec` fails `Init` with `ErrInit` naming
`MULTI/EXEC`: add the two commands, or set `atomic: false`.

## Failure behaviour

The provider and the resolver never apply a failure policy: they leave what they cannot answer unknown, and the engine
applies `onError` of the segment definition and of the rule. The evaluation status is then `STORE_ERROR`. With the store
down, a request takes at most the deadline of its context plus a small margin, and with an open breaker it returns
without a network call.

| Cause | Lookups | Error |
|---|---|---|
| Store down, connection broken | all unknown | `redissegment.ErrUnavailable` |
| The per-call timeout or a network timeout | all unknown | `redissegment.ErrTimeout` |
| The caller's context ended | the ones answered before keep their answer, the others are unknown | `redissegment.ErrCanceled`, or `resolver.ErrWaiting` |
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

## Limits and sizing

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
