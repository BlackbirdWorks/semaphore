# Segments - dynamic: Valkey

A `valkey` segment keeps its members in Valkey (7.2 or later) or Redis (6.2 or later) and the relay looks them up while
a flag is evaluated. It has the same data model, commands, answers and failure behaviour as the `redis` type: see
[Segments - dynamic: Redis](segments-redis.md) for the layouts, how to load members, the missing key rule and the
atomic existence check. See [Segments - dynamic](segments-dynamic.md) to choose between the two types.

## Example

The definition (a `Segments` document that the flag set lists in `segmentSources`):

<!-- segments-doc -->
```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    key: semaphore:segment:{beta}
    version:
      key: semaphore:segment:beta:version
      interval: 5s
```

The connection, in the bootstrap file:

```yaml
version: 2
connections:
  control: {type: s3, region: us-east-1, bucket: acme-control}
  audiences:
    type: valkey
    addresses: ["valkey.internal:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
controlPlane:
  connection: control
  manifest: {key: manifests/stable.yaml}
```

## Load members and make the relay read again

```shell
valkey-cli SADD 'semaphore:segment:{beta}' alice carol
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment beta --from beta-ids.txt
valkey-cli SET semaphore:segment:beta:version "$(date +%s)"   # the relay pulls the set again within version.interval
```

- For a set, a swap to a new key also works: build the new set under another key and publish the definition with that
  key. See [Make the relay pull a segment again](segments-dynamic.md#make-the-relay-pull-a-segment-again).
- `semaphore-cli segment import` swaps a whole set in one step, see [Segment](../tooling/segment.md).

## Options

Connection settings are keys of the [bootstrap file](../relay-proxy/bootstrap-config.md#connections-name).

| Setting | Values (default first) | What it does |
|---|---|---|
| `pipelining` | `always`, `auto` | `always` reads in the background even for a lone call; `auto` is the valkey-go default |
| `blockingPipeline` | `0` (never), or a number of commands | From this many commands in one call the call goes to a dedicated connection |
| `retry` | `false`, `true` | `true` lets the client send a failed read again, so a lookup may be sent twice |
| `timeouts.io` | ten `lookupTimeout`s, at least `1s`; `1s` to `1m` | Read and write timeout of a connection |
| `atomic` | `true`, `false` | The existence check of `missingKey: unknown`, see [Atomic existence check](#atomic-existence-check) |

## Atomic existence check

- With `missingKey: unknown` a set segment is checked in one transaction (`MULTI`, `EXISTS`, `SMISMEMBER`, `EXEC`), so a
  set that is removed or expires during the call is "missing" for both answers.
- `atomic: false` sends the commands without a transaction: a set that disappears between the two commands answers
  non-member for a former member, and the answer may be cached.
- With `missingKey: notMember` (the default) no existence check is sent.
- The `redis` type has the same check and a Lua script form (`script: true`); the `valkey` type sends no script.

## Limits

- **Unsolicited reply:** a server or proxy that sends a reply nobody asked for makes valkey-go panic in its reader, which
  ends the process. The `redis` type drops such a connection and returns an error: use it when the store sits behind a
  proxy that you do not trust.
- **Full ring:** when a slow peer stops reading until the ring of a connection is full (1024 calls waiting), valkey-go
  waits for a slot without looking at the context. It ends when the connection is closed because of `timeouts.io`
  (ten call timeouts, at least 1 second, by default). Set a lower value if you need a tighter bound.
- `timeouts.io` below `1s` is refused: it could fail the start against a healthy store.
- Needs `SMISMEMBER` (Valkey 7.2 or Redis 6.2). The start checks the commands that your layouts use.
- Do not use `ReplicaOnly` with a snapshot segment: snapshot reads go to the primary.
- The Go options (`valkeysegment.Dial`) are in [Segment stores in the Go module](../go-module/segment-stores.md).
