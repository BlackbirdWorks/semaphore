# Segments - dynamic: Valkey

A `valkey` segment keeps its members in Valkey (7.2 or later) or Redis (6.2 or later) and the relay looks them up while
a flag is evaluated. It has the same data model, commands, answers and failure behaviour as the `redis` type: see
[Segments - dynamic: Redis](segments-redis.md) for the layouts, how to load members, the missing key rule and the
atomic existence check. See [Segments - dynamic](segments-dynamic.md) to choose between the two types.

## Example

The definition (a `Segments` file that the flag set file lists in `segments`):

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
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
```

## Load members and make the relay read again

```shell
valkey-cli SADD 'semaphore:segment:{beta}' alice carol
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment beta --from beta-ids.txt
valkey-cli SET semaphore:segment:beta:version "$(date +%s)"   # the relay pulls the set again within version.interval
```

- For a set, a swap to a new key also works: build the new set under another key and save the definition with that
  key. See [Make the relay pull a segment again](segments-dynamic.md#make-the-relay-pull-a-segment-again).
- `semaphore-cli segment import` swaps a whole set in one step, see [Segment](../tooling/segment.md).

## Options

Connection settings are keys of the [bootstrap file](../relay-proxy/bootstrap-config.md#connections-name).

| Setting | Values (default first) | What it does |
|---|---|---|
| `pipelining` | `auto`, `always` | `auto` lets the client decide when to read in the background (a lone call is sent and read directly); `always` reads in the background even for a lone call |
| `db` | `0` | The database number; not with a cluster |
| `client` | none | Any other option of the valkey-go client, see [client settings](../relay-proxy/flag-sources-redis.md#client-settings-of-a-connection) |
| `blockingPipeline` | `0` (never), or a number of commands | From this many commands in one call the call goes to a dedicated connection |
| `retry` | `false`, `true` | `true` lets the client send a failed read again, so a lookup may be sent twice |
| `timeouts.io` | ten `lookupTimeout`s, at least `1s`; `1s` to `1m` | Read and write timeout of a connection |
| `atomic` | `true`, `false` | The transaction of the lookups and the existence check of `missingKey: unknown`, see [Atomic existence check](#atomic-existence-check) |

## Atomic existence check

- All the lookups of a call go to the store in one `MULTI`/`EXEC`. With `missingKey: unknown` a set segment is checked in
  the same transaction (`MULTI`, `EXISTS`, `SMISMEMBER`, `EXEC`), so a set that is removed or expires during the call is
  "missing" for both answers. With `missingKey: notMember` (the default) no existence check is sent, but the lookups
  still go in the transaction.
- The user needs the `MULTI` and `EXEC` permissions (`+multi +exec`). A connection that does not set `atomic` and whose
  user lacks them sends the same commands without a transaction and logs one warning; the existence and the membership
  of a set are then not read at the same instant. With `atomic: true` the check of the connection fails and names the
  missing permission.
- `atomic: false` sends the commands without a transaction and needs no `MULTI`/`EXEC`: a set that disappears between
  the two commands answers non-member for a former member, and the answer may be cached.
- The `redis` type has the same check and a Lua script form (`script: true`); the `valkey` type sends no script.

## Limits

- **Cache memory:** each segment has its own cache of at most `lru.maxEntries` answers: the value of the segment, else `segments.lru.maxEntries` (the default for every segment), else 10,000. Each entry takes about 110 bytes plus the bytes of the id, and nothing caps the total across segments: 20 segments at 10,000 entries with 64-byte ids take about 35 MB.
- **Untrusted proxy:** with the `valkey` type, a server or proxy that sends a reply nobody asked for ends the relay
  process. Use the `redis` type when the store sits behind a proxy that you do not trust.
- **Slow store:** a peer that stops reading can hold calls until `timeouts.io` closes the connection (ten
  `lookupTimeout`s, at least 1 second, by default). Set a lower value if you need a tighter bound.
- `timeouts.io` below `1s` is refused: it could fail the start against a healthy store.
- Needs `SMISMEMBER` (Valkey 7.2 or Redis 6.2). The start checks the commands that your layouts use.
- The Go options (`valkeysegment.Dial`) are in [Segment stores in the Go module](../go-module/segment-stores.md).
