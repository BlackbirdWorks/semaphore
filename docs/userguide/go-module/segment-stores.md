# Segment stores in the Go module

For programs that embed the engine. A relay user does not write this code: the relay reads the segment definition from
the segments file and the connection from the bootstrap file, see [dynamic segments](../configure-flags/segments-dynamic.md).

Three packages serve dynamic segments from Redis (6.2 or later) or Valkey (7.2 or later); the store needs `SMISMEMBER`:

- `modules/core/segment/redissegment`: a `segment.Provider` that reads members with go-redis.
- `modules/core/segment/valkeysegment`: the same with valkey-go.
- `modules/core/segment/resolver`: wraps any provider with a cache, coalescing and a circuit breaker per segment.

## Redis

```go
store, err := redissegment.New(redisClient, &redissegment.Options{ // a go-redis client with ContextTimeoutEnabled
    Deployment: redissegment.DeploymentStandalone, // required
    Segments: map[string]redissegment.SegmentOptions{
        "beta":    {},                                               // set at semaphore:segment:{beta}
        "flagged": {Layout: redissegment.LayoutKeys, Key: "flag:"}, // keys flag:<id>
    },
    Timeout: 50 * time.Millisecond, // per call
})
provider, err := resolver.New(store, &resolver.Options{
    Segments: map[string]resolver.SegmentOptions{
        "beta": {TTL: time.Minute, NegativeTTL: 10 * time.Second, MaxEntries: 50000},
    },
})
client, err := semaphore.New(&semaphore.Config{ /* ... */ Segments: catalog, SegmentProvider: provider })
```

- `Options.Deployment` is required: `DeploymentStandalone`, `DeploymentSentinel` or `DeploymentCluster`. `New` refuses
  an unset one with `ErrInvalidOptions`.
- For a cluster client also set `Options.Primaries`. `Dial` builds the client from `redis.UniversalOptions` and sets both.
- The client needs `ContextTimeoutEnabled`, and no read, write or dial timeout may be positive and below 1 s.
- The resolver is optional: without it every call goes to the store.

## Valkey

```go
store, err := valkeysegment.Dial(&valkey.ClientOption{InitAddress: []string{"valkey:6379"}}, &valkeysegment.Options{
    Segments: map[string]valkeysegment.SegmentOptions{"beta": {}},
    Timeout:  50 * time.Millisecond,
})
```

- `Dial` creates and owns the client. `New(client, opts)` takes a client you own; `NewOwning` takes one the provider closes.
- `Options` match the Redis ones.

## Defaults

| Setting | Default |
|---|---|
| `Timeout` (one call) | 100 ms |
| `KeyPrefix` | `semaphore:segment:` |
| `MaxIDBytes` (longest id looked up) | 512 |
| `MaxIDsPerCommand` (ids in one `SMISMEMBER`) | 1000 |
| resolver `TTL` / `NegativeTTL` | 30 s / 5 s |
| resolver `MaxEntries` (per segment) | 10000 |
| resolver `BreakerFailures` / `BreakerCooldown` | 5 / 10 s |
| resolver `CallTimeout` (the shared call) | 2 s (+ 50 ms `DefaultWaitGrace` for waiters and overdue checks) |

Next: [targeting](targeting.md).
