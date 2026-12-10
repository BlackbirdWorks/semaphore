# Segments, dynamic

A dynamic segment keeps its members in a store and the relay reads them there. The stores are Redis, Valkey and
MongoDB. Use it for large or fast changing audiences. The relay only reads, so a read-only user is enough.

The definition goes in a `Segments` file and names a connection of the bootstrap file:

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
    type: redis
    addresses: ["redis.internal:6379"]
    password: {fromEnv: REDIS_PASSWORD}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
```

`type` can be `redis`, `valkey` or `mongodb`. The braces in `{beta}` are a hash tag: they keep the keys together on
Redis Cluster. List the file in `segments` of a flag set file, as for a
[static segment](segments-static.md).

## MongoDB

A segment is a collection. A member is the string `_id` of a document. The version is the field `version` of one
document, named `<collection>/<_id>`.

```yaml
# segments file
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: mongo
    key: beta
    version: {key: versions/beta, interval: 5s}
```

```yaml
# bootstrap file
connections:
  mongo: {type: mongodb, database: flags, uri: {fromEnv: MONGODB_URI}}
```

```js
db.beta.insertMany([{ _id: "alice" }, { _id: "carol" }])
db.versions.updateOne({ _id: "beta" }, { $set: { version: "2" } }, { upsert: true })
```

## Fields of a definition

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | Name used in rules |
| `connection` | string | required | Connection of the bootstrap file |
| `key` | string | see below | Redis, Valkey: the key of the set, or the prefix of member keys. MongoDB: the collection |
| `layout` | `set` or `keys` | `set` | Redis, Valkey: one set, or one key for each member. `keys` needs `mode: lookup` |
| `mode` | `snapshot` or `lookup` | `snapshot` | `snapshot` keeps the whole set in memory. `lookup` asks the store and caches answers. MongoDB has `snapshot` only |
| `missingKey` | `notMember` or `unknown` | `notMember` | What a segment that is not in the store means |
| `onError` | `notMember`, `member`, `unknown` | `notMember` | What an unanswered lookup becomes |
| `version.key` | string | none | A version key: a key the writer changes after it changes the members. MongoDB: `<collection>/<id>`, field `version` |
| `version.value` | string | none | A version written in the definition. Not with `version.key` |
| `version.interval` | duration | `5s` | How often the version is read. 100ms to 24h. Needs `version.key` |
| `lru` | object | see below | Cache of a `lookup` segment |

Without `key`, the set is `semaphore:segment:{<name>}` for Redis and Valkey, and a collection with the segment name for
MongoDB.

## Load members

```shell
redis-cli SADD 'semaphore:segment:{beta}' alice carol
redis-cli SET semaphore:segment:beta:version "$(date +%s)"
```

- A `snapshot` segment reads the version and pulls the set again only when it changed. With no version it pulls the
  whole set at every refresh.
- On a `valkey` connection, a `snapshot` segment that declares no `version` follows the metadata that the
  [segments SDK](segments-sdk.md) writes. The relay reads it every `5s` by default (the metadata read has no setting of its own: `version.interval` applies to a
  declared `version.key` only; the read runs at the shortest interval of the snapshot segments of the same segments file
  on the connection, so a keyed snapshot with `version.interval: 1s` makes it run every second too), in one round trip for all such segments of a
  segments file on one connection (the flag sets that share a segments file share the read; each other segments file
  that uses the connection costs one more), and pulls the set again only when the SDK changed it. A set written by
  hand has no metadata and is pulled at every refresh, as before. A `version.key` in the definition wins and the
  metadata is not read. A snapshot segment does not use `version.value`: with only that, it is pulled at every refresh.
  - A segment that is written through the SDK is changed through the SDK (or `semaphore-cli segment`). The relay
    pulls it only when the metadata version moved, so a hand edit (`SADD`, `SREM`) of such a segment is not seen until
    the next SDK write. After a hand edit call `Writer.Bump` of the SDK (it counts the metadata up), or import the
    segment again with `semaphore-cli segment import`. To manage a segment by hand, do not write it with the SDK, or delete its metadata key, `<keyPrefix>{<name>}:meta` (`semaphore:segment:{vip}:meta` for
    the segment `vip` with the default prefix).
  - The relay takes the version and the time of the change as the token, so a segment that is deleted and imported
    again, even with the same counter, is pulled. It is tested against a single Valkey node, not against Valkey
    Cluster.
  - If the store fails while the relay reads the metadata, the segment counts as failed in that poll, like a failed
    read of a `version.key`: it answers `STALE` and the relay reports it, until a poll works.
  - The user of the connection needs `+hmget` too. Without it the relay logs one warning and follows no metadata.
  - `/info` shows it for each flag set under `config.flagSets[].segments.dynamicStates.snapshots`: `versionSource`
    (`sdk` or `key`; left out when nothing versions the segment and it is pulled at every refresh), and for `sdk` the
    `version`, `updatedAt` (UTC), `members` and `pending` that the relay read. While the last read of the metadata
    failed, `stale` is `true` and these are the last good read, not the state of the store. A segment that the SDK writes for the
    first time shows `pending` and no version until the first change is announced.
  - A `lookup` segment does not follow it: its cache entries expire, and an SDK change drops nothing.
- To replace a segment, build the new set under another key and rename it over the old one. Do not delete it and add
  members again. Redis and Valkey remove an empty set, so an emptied segment looks missing.
- `semaphore-cli segment import` writes a set for you, see [segment](../tooling/segment.md).

## Cache of lookup segments

`segments.lru` in the bootstrap file sets the cache for every `lookup` segment. A segment definition can override it
with its own `lru` key.

```yaml
version: 2
segments:
  lru: {ttl: 30s, negativeTtl: 5s, maxEntries: 10000, shards: 16}
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `ttl` | duration | `30s` | How long a member is cached |
| `negativeTtl` | duration | `5s` | How long a non-member is cached |
| `maxEntries` | integer | `10000` | Most cached answers. 1 or more |
| `shards` | integer | `16` | Number of locks. 1 or more |
| `enabled` | bool | `true` | Only in a segment `lru`: `false` turns the cache off |
| `hold` | bool | `true` | Only in a segment `lru`: `false` never holds the set whole, see [Sets and member keys together](#sets-and-member-keys-together) |

## Sets and member keys together

A `lookup` segment can be a set (`layout: set`) or one key for each member (`layout: keys`), and one flag can use both:

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    mode: lookup
    layout: set
    key: semaphore:segment:{beta}
    lru: {ttl: 60s, negativeTtl: 10s}
  - name: trial
    connection: audiences
    mode: lookup
    layout: keys
    key: "semaphore:member:trial:"
    lru: {ttl: 60s, negativeTtl: 10s}
```

```shell
redis-cli SADD 'semaphore:segment:{beta}' alice carol
redis-cli SET semaphore:member:trial:alice 1
```

- With `type: valkey`, on a single node, one evaluation sends all its lookups for a connection together, in one round trip, whatever the
  number of segments and of both layouts it names. The relay sends them in one `MULTI`/`EXEC`. Answers that the
  cache holds are left out, and an evaluation whose answers are all cached sends nothing.
- The user of the connection needs the `MULTI` and `EXEC` permissions (`+multi +exec`). When it has not and `atomic` is
  not set, the relay logs one warning and sends the same commands in one batch without a transaction: the existence of
  a set and the membership of an id are then not read at the same instant. The relay checks this in the background
  after it first uses the connection; a lookup that meets the missing permission before is sent again without the
  transaction. With `atomic: true` the check fails and names the missing permission, and the lookups fail; with
  `atomic: false` the relay never sends `MULTI`.
- A cached answer lives for the `lru` time: `ttl` for a member and `negativeTtl` for a non-member, for both layouts and
  with no `version` key. After you change a member in place, the relay sees it at the latest after that time.
- With `type: valkey`, a `set` segment whose members all fit in `maxEntries` is held in memory whole: the relay reads it
  in the background and answers every lookup from memory, with no round trip, for a member and a non-member alike.
  - Until the first read has finished, lookups go to Valkey one id at a time, as before.
  - The relay reads the set again every `negativeTtl` or half of `ttl`, whichever is shorter, and after a `version`
    change. A change is normally seen within one such period plus the time of the read; one that swaps a member for
    another while a read is in progress can take two periods. The relay checks every 100 ms, so with a `ttl` under
    200 ms the set can run out before the next read and lookups go to Valkey one id at a time. A set that grows past `maxEntries` is not held.
  - When Valkey cannot be read, or the relay cannot refresh the set in time, the held set keeps answering, for any id
    (also one that was never asked), until it is `ttl` old. After that it is not used: lookups go to Valkey one id at
    a time, and the relay holds the set again at the first read that works.
  - The user of the connection needs `+scard` and `+sscan` for this; without them the relay logs the failure once and
    keeps looking ids up.
  - The `keys` layout is never held: it has no cheap member count.
  - `hold: false` in the `lru` of a segment turns this off. The relay status shows `held`, `heldMembers` and `heldAt`
    (UTC) for each segment under `/info`.
- On Valkey Cluster a transaction cannot span hash slots, so each set goes in a transaction for its slot, and the sets
  of different slots go out at the same time, at most 16 at a time. The ids of a `keys` segment are not in a
  transaction: they go in one batch that the client splits by node. Put the hash tag in the keys (`{beta}` above) to
  keep a set in one slot. A call is a transaction on the primary also when the client reads from replicas and
  `atomic: true`; only the calls without a transaction read from replicas.

## Other settings

Two keys go on the Redis or Valkey connection in the bootstrap file. One goes under `segments`:

```yaml
version: 2
connections:
  audiences:
    type: redis
    addresses: ["redis.internal:6379"]
    lookupTimeout: 100ms
    keyPrefix: "semaphore:segment:"
segments:
  waitForStores: true
```

| Key | Where | Type | Default | Meaning |
|---|---|---|---|---|
| `lookupTimeout` | connection | duration | `100ms` | Bounds one lookup |
| `keyPrefix` | connection | string | `semaphore:segment:` | Prefix of default keys. No `{` or `}` |
| `waitForStores` | `segments` | bool | `true` | `/readyz` waits for the first connection to each store |

Other connection keys are in [bootstrap config](../relay-proxy/bootstrap-config.md).

## Limits

- A definition whose connection is missing or cannot serve segments is rejected alone. The other segments and the flags
  still load. The segment answers "not a member".
- The user needs read access only: `SMISMEMBER`/`EXISTS`/`SCARD`/`SSCAN`/`GET` and `MULTI`/`EXEC` (Redis, Valkey; with `atomic: false` no `MULTI`/`EXEC`) or `find` (MongoDB).

Next: [segment command](../tooling/segment.md) to load members.
