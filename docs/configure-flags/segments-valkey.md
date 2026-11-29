# Segments - dynamic: Valkey

`modules/core/segment/valkeysegment` is a `segment.Provider` for the `valkey` segment type (a dynamic segment). It reads the members from Valkey (or Redis 6.2 or later) with [valkey-go](https://github.com/valkey-io/valkey-go).

It has the same data model, answers and failure classes as the `redis` provider. See [Segments - dynamic: Redis](segments-redis.md) for the layouts, how to load members, the missing key rule, the ACL and the resolver.

## Which type to choose

See [Segments - dynamic](segments-dynamic.md) for the comparison of the `redis` and `valkey` types. In short: `valkey` batches concurrent calls on a connection; `redis` has the same atomic check (`MULTI`/`EXEC`, `atomic`) and a Lua script form (`script`).

## Use it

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

- `Dial` creates the client, owns it, and `Shutdown` closes it. `New(client, opts)` takes a client that you own. `NewOwning(client, opts)` takes a client that the provider closes, as `Dial` does.
- `Dial` builds the client from your `valkey.ClientOption` and the client settings below; the settings override the same fields of the option.
- A cluster is detected by the client from `InitAddress`.
- `Options` are the ones of the `redis` type: `Segments`, `KeyPrefix`, `MissingKey`, `MaxIDBytes`, `Timeout` (default 100 ms) and `Observer`.
  - `Atomic` (`*bool`) is on by default and is turned off with `Atomic: &false` (see [Atomic existence check](#atomic-existence-check)).
  - `Logger` receives the INFO line of the replica default.
  - The provider sends no script.
  - The observer and the counters are the types of `redissegment`.

## Client settings

These options only apply to a client that `Dial` creates. The names are the ones of the relay proxy `segments` configuration. The defaults are the safe ones.

| Option | Values (default first) | What it trades |
|---|---|---|
| `pipelining` | `always`, `auto` | `always`: the client reads in the background even for a lone call; a disconnect inside a batch keeps the replies already read and a cancel ends the call at once. `auto` (the valkey-go default): a lone call is written and read synchronously and the background reader starts under concurrent load; a transport failure inside a batch loses the whole batch (all unknown) and a cancel is seen only at the deadline: a reply that arrives after the cancel and before the deadline is returned as the answer (a correct one). |
| `blockingPipeline` | `0` (never), or a number of commands | From this many commands in one call valkey-go moves the call to a dedicated connection, where a cancel waits for the connection to close. `0` keeps every call on the shared connection. |
| `retry` | `false`, `true` | `true` lets valkey-go send a failed read again behind the call timeout, so a lookup may be sent twice. |
| `ConnWriteTimeout` (relay proxy: `timeouts.io`) | unset, or 1 s to 1 min | The read and write timeout of each connection (valkey-go `ConnWriteTimeout`). valkey-go applies it to every command of a connection, including the handshake that opens it (it has no separate handshake timeout; `timeouts.connect` can end the handshake sooner), so a value below 1 s is refused: it could fail the start against a healthy store on a link with ordinary latency. A relay proxy file with `timeouts.io` below 1 s that was accepted before is refused now: raise it to 1 s or remove it. It also ends the wait of a call behind a peer that stopped reading until the ring is full (see [Limits](#limits)). Unset: the value of your client option, else ten call timeouts and at least 1 s (`DefaultConnWriteTimeout`). A value below the call timeout closes connections that are only slow: the relay proxy refuses `timeouts.io` below `lookupTimeout`, the Go option is not checked against `Timeout`. A small value also raises the rate of the background `PING` of valkey-go (it is a fraction of this timeout). |

Client-side caching is not used: lookups go through `DoMulti`, which valkey-go never caches, and the resolver caches.


## Atomic existence check

With `missingKey: unknown` a set segment needs two answers: does the key exist, and which ids are members. By default
they are asked in one transaction (`MULTI`, `EXISTS`, `SMISMEMBER`, `EXEC`), so a set that is removed or expires during
the call is "missing" for both. Without it (`atomic: false` in the relay proxy, `Atomic: &false` in Go) a set that
disappears between the two commands answers non-member for a former member, and the resolver may cache it. With
`missingKey: notMember` (the default) no existence check is sent.

- The check costs 4 commands for a set instead of 2, about 10 to 20 percent more time for a call.
- A transaction goes to the primary and never to a replica. When `Dial` sees replica reads (`SendToReplicas` or
  `ReplicaOnly`) and `Atomic` is not set, the check is off and one INFO line says so. An explicit `Atomic: true` wins,
  and those lookups go to the primary.
- On a cluster, `EXISTS` and `SMISMEMBER` hash to one slot, so the transaction runs on one node. Do not hide `Mode()`
  of a cluster client behind a wrapper.
- The `redis` type has the same check (`atomic`) and a Lua script form (`script: true`).

## One round trip per call

All the lookups of a call are one `DoMulti`: one write to the connection and the replies read in order (one batch per
node on a cluster). A set segment is `SMISMEMBER` plus an `EXISTS` of its key; a keys segment is one `EXISTS` per id.
More than 1000 ids of one set are several `SMISMEMBER` in the same `DoMulti`.

## Failures and shutdown

- A transport error keeps the answers that were read; the rest stay unknown with class `unavailable`, `timeout` or
  `canceled`. An error reply (`WRONGTYPE`, `NOPERM`) is class `server` and fails only its command. A reply of the wrong
  shape is class `protocol` and no lookup of the call is answered.
- The call ends at its `Timeout` at the latest, except when a slow peer stops reading until the ring of a connection is
  full (see [Limits](#limits)). With `pipelining: always` (default) a cancel by the caller also ends the call at once. A
  client you pass to `New` should be created with `AlwaysPipelining`.
- `Shutdown` stops new calls, waits for the calls in flight until its context ends, then closes an owned client. It is
  safe to call twice.
- Errors, status and metrics hold classes and counts only: never an id, a key, an address or a password.

## Limits

- **Unsolicited reply:** a server or proxy that sends a reply nobody asked for makes valkey-go panic in its reader, which
  ends the process. The `redis` type (go-redis) drops such a connection and returns an error: use it when the store sits
  behind a proxy that you do not trust.
- **Full ring:** when a slow peer stops reading until the ring of a connection is full (1024 calls waiting), valkey-go
  waits for a slot without looking at the context. It ends when the connection is closed because of `ConnWriteTimeout`
  (about 10 seconds by default). Set a lower value if you need a tighter bound.
- Needs `SMISMEMBER` (Valkey 7.2 or Redis 6.2). `Init` checks the commands that your layouts use.
- On a commodity 4-core machine against one Valkey 8 container, the `valkey` type handled about 52,000 calls per second
  and the `redis` type about 33,000, with 64 to 256 concurrent callers.
