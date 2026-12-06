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
- The user needs read access only: `SMISMEMBER`/`SSCAN`/`GET` (Redis, Valkey) or `find` (MongoDB).

Next: [segment command](../tooling/segment.md) to load members.
