# Segment stores in the Go module

This page is for embedding the engine in your own Go program. A relay user does not write this code: the relay reads the
segment definition from the segments file and the connection from the bootstrap file, see
[Segments - dynamic](../configure-flags/segments-dynamic.md).

Three packages serve [dynamic segments](../configure-flags/segments-dynamic.md) from Redis or Valkey (Redis 6.2 or
later, Valkey 7.2 or later: the store needs `SMISMEMBER`):

- `modules/core/segment/redissegment`: a `segment.Provider` that reads the members with go-redis.
- `modules/core/segment/valkeysegment`: the same with valkey-go.
- `modules/core/segment/resolver`: wraps any provider with a cache, coalescing and a circuit breaker for each segment.

## Redis

```go
store, err := redissegment.New(redisClient, &redissegment.Options{ // a go-redis client with ContextTimeoutEnabled
    Deployment: redissegment.DeploymentStandalone, // required: Sentinel or Cluster for those clients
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
client, err := semaphore.New(&semaphore.Config{ /* ... */ Segments: catalog, SegmentProvider: provider })
```

- `redissegment.New` takes any go-redis client and cannot tell its kind, so `Options.Deployment` is required: `New`
  refuses an unset one with `ErrInvalidOptions`. Use `DeploymentStandalone`, `DeploymentSentinel` or `DeploymentCluster`.
  For a cluster client also set `Options.Primaries` to the client (`New` refuses one without the other). `Dial` builds the client from
  `redis.UniversalOptions` and sets both.
- The client must have `ContextTimeoutEnabled` set and must not disable its read or write timeout, and none of its read,
  write or dial timeouts may be positive and below 1 s: `New` and `Dial` refuse it with `ErrInvalidOptions`.
- The resolver is optional: without it every call goes to the store.

## Valkey

```go
store, err := valkeysegment.Dial(&valkey.ClientOption{InitAddress: []string{"valkey:6379"}}, &valkeysegment.Options{
    Segments: map[string]valkeysegment.SegmentOptions{
        "beta":    {},                                                // set at semaphore:segment:{beta}
        "flagged": {Layout: valkeysegment.LayoutKeys, Key: "flag:"}, // keys flag:<id>
    },
    Timeout: 50 * time.Millisecond, // per call, under the context of the caller
})
// wrap it in the resolver as for the redis type
```

- `Dial` creates the client, owns it, and `Shutdown` closes it. `New(client, opts)` takes a client that you own.
  `NewOwning(client, opts)` takes a client that the provider closes, as `Dial` does.
- A cluster is detected by the client from `InitAddress`.
- `Options` are the ones of the `redis` type: `Segments`, `KeyPrefix`, `MissingKey`, `MaxIDBytes`, `Timeout` (default
  100 ms) and `Observer`. `Atomic` (`*bool`) is on by default and is turned off with `Atomic: &false`.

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

## Limits

- **Unsolicited reply (`valkeysegment`):** a server or proxy that sends a reply nobody asked for makes valkey-go panic in
  its reader, which ends the process. The `redis` type (go-redis) drops such a connection and returns an error: use it
  when the store sits behind a proxy that you do not trust.
- **Full ring (`valkeysegment`):** when a slow peer stops reading until the ring of a connection is full (1024 calls
  waiting), valkey-go waits for a slot without looking at the context. It ends when the connection is closed because of
  `ConnWriteTimeout` (ten call timeouts, at least 1 second, by default). Set a lower value if you need a tighter bound.
- Do not use `ReplicaOnly` with a snapshot segment: snapshot reads go to the primary.
- `Init` checks the commands that your layouts use and fails with `ErrInit` naming a command the store refuses.
