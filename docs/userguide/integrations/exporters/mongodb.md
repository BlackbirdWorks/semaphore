# MongoDB

Counts the use of each flag in MongoDB: a count for each flag and hour, a count for each flag and day, and the time of
the last use. Use it to find flags that nobody asks for any more.

Reading is not available yet for MongoDB: the usage routes and the Go package do not read a `mongodb` entry. Use the
`postgresql`, `valkey` or `redis` kind when you need to read the counts.

## Example

```yaml
version: 2
connections:
  usage-db:
    type: mongodb
    uri: {fromEnv: USAGE_MONGODB_URI}
    database: semaphore
exporters:
  usage:
    kind: mongodb
    connection: usage-db
    eventType: usage
```

`eventType: usage` is required. The connection takes the options of the
[MongoDB flag source](../retrievers/mongodb.md). The collections are in the `database` of the connection, or of the
exporter, and the first write creates them.

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts of the window to two collections,
`<keyPrefix>_buckets` and `<keyPrefix>_last` (`semaphore_usage_buckets` and `semaphore_usage_last` by default). One
flush is one unordered bulk write of upserts on each collection. All times are UTC. A flag key is a value of a field,
never a field name, so keys with a `.` or a `$` need no care.

A document of `_buckets` is one flag in one hour (`r` is `"h"`) or day (`r` is `"d"`):

```json
{"s": "default", "r": "h", "b": 1781524800, "f": "checkout", "n": 42, "exp": {"$date": "2026-06-22T13:00:00Z"}}
```

`s` is the flag set, `b` the start of the bucket in unix seconds, `n` the count and `exp` the time the document
expires. A document of `_last` is `{s, f, at, exp}`: `at` is the unix seconds of the last use, and `exp` is the time of
the flush plus `lastUsedRetention` (with `0` the field is left out and the document never expires). Several relay
replicas add to the same documents, so the counts are the sum over all replicas. A last use and an expiry never move back.

## Indexes

The relay creates these indexes at its first flush, after a failed flush, and then at most once an hour (a collection
dropped while the relay runs is made again by the next write without its indexes; the check puts them back). To create
them yourself, run this once in `mongosh`; the names matter:

```js
db.semaphore_usage_buckets.createIndex({s: 1, r: 1, b: 1, f: 1}, {name: "s_r_b_f", unique: true})
db.semaphore_usage_buckets.createIndex({exp: 1}, {name: "exp_ttl", expireAfterSeconds: 0})
db.semaphore_usage_last.createIndex({s: 1, f: 1}, {name: "s_f", unique: true})
db.semaphore_usage_last.createIndex({s: 1, at: 1, f: 1}, {name: "s_at_f", collation: {locale: "simple"}})
db.semaphore_usage_last.createIndex({exp: 1}, {name: "exp_ttl", expireAfterSeconds: 0})
```

Two replicas that add to the same new document can meet on a duplicate key of the unique index: the relay repeats the
writes that failed, once. When the user of the relay may not create indexes, the relay logs it once and keeps writing.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `mongodb` |
| `connection` | string | required | A `mongodb` connection |
| `eventType` | string | required | `usage` |
| `database` | string | the `database` of the connection | The database that holds the two collections |
| `keyPrefix` | string | `semaphore_usage` | The start of the two collection names: 1 to 183 letters, digits and `_` |
| `hourlyBuckets` | boolean | `true` | `false` turns the hourly counts off |
| `dailyBuckets` | boolean | `true` | `false` turns the daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after a flush a last use stays; `0` never removes it |

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. `timeouts.request` of the connection bounds one flush (30
seconds by default). See also the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The user of the connection needs `insert` and `update` on the two collections. To let the relay create the collections
and the indexes it also needs `createCollection` and `createIndex` on them; without them, create the collections and the
indexes yourself (above). The built-in role `readWrite` on the database holds all of these.

## Limits

- Counts are at least once: a flush that fails after some of its writes were applied is sent again, and those counts add
  twice. The last uses are written first and do not add, so only a failure of the second write can count twice.
- A flag set or key that is not valid UTF-8 is left out (logged once); the rest is stored. MongoDB 9 takes such a
  string, but BSON says UTF-8, and one document that a server or reader refuses would stop every flush. A NUL byte, a
  `.` and a `$` are stored.
- MongoDB removes expired documents about once a minute: one can stay for a little while.
- The commands have no client span for now: the stock instrumentation of driver v2 is not released.
- A failure of the server is logged as `store replied` and its numeric error code (`13` is unauthorized), nothing more.
- Tested against MongoDB 9 in a container without authentication, and a stand-in for the driver. The permissions above
  are not tested with authentication.

Next: [Notifiers](../notifiers/README.md).
