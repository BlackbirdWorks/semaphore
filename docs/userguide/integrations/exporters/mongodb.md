# MongoDB

Counts the use of each flag in MongoDB: a count for each flag and hour, for each flag and day, and the time of the last
use. The usage routes of the relay and the [Go package](../../tracking/reading-usage.md#from-go) read them back.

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

`eventType: usage` is required. The connection takes the options of the [MongoDB flag source](../retrievers/mongodb.md).
The collections are in the `database` of the connection, or of the exporter; the first write creates them.

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts to two collections,
`<keyPrefix>_buckets` and `<keyPrefix>_last` (`semaphore_usage_buckets` and `semaphore_usage_last` by default), as one
unordered bulk write of upserts on each. All times are UTC. A flag key is a value, so keys with a `.` or `$` need no care.

A document of `_buckets` is one flag in one hour (`r` is `"h"`) or day (`r` is `"d"`). The key of the document is its
`_id`, so MongoDB itself keeps it unique:

```json
{"_id": {"s": "default", "r": "h", "b": 1781524800, "f": "checkout"}, "n": 42, "exp": {"$date": "2026-06-22T13:00:00Z"}}
```

`s` is the flag set, `b` the bucket start in unix seconds, `n` the count and `exp` the expiry. A document of `_last` is
`{_id: {s, f}, at, exp}`: `at` is the unix seconds of the last use, and `exp` is the flush time plus `lastUsedRetention`
(with `0` the field is left out and the document never expires). Replicas add to the same documents, so the counts are
their sum. A last use and an expiry never move back. Keep the field order of the `_id` if you read or write it yourself.

## Indexes

A count needs no index: the `_id` is the key, and MongoDB keeps its unique index on every collection. The relay makes
four helper indexes at its first flush, after a failed flush, and then at most once an hour. A missing helper never
changes a count; without `exp_ttl` (both collections) documents never expire, and without `read` (`_buckets`) or
`scan` (`_last`) reading is slow. To make them yourself, run this once in `mongosh`; the names matter:

```js
db.semaphore_usage_buckets.createIndex({"_id.s": 1, "_id.r": 1, "_id.f": 1, "_id.b": 1}, {name: "read"})
db.semaphore_usage_buckets.createIndex({exp: 1}, {name: "exp_ttl", expireAfterSeconds: 0})
db.semaphore_usage_last.createIndex({"_id.s": 1, at: 1, "_id.f": 1}, {name: "scan", collation: {locale: "simple"}})
db.semaphore_usage_last.createIndex({exp: 1}, {name: "exp_ttl", expireAfterSeconds: 0})
```

If an index of that name exists with other options, or the user may not create indexes, the relay logs that helper
(its role, such as `buckets-expiry`) once and keeps writing; the others are still made. Two replicas that add to the
same new document can meet on a duplicate key: the relay repeats those writes once. Keep the default collation.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind`, `eventType` | string | required | `mongodb`, and `usage` |
| `connection` | string | required | A `mongodb` connection |
| `database` | string | the `database` of the connection | The database that holds the two collections |
| `keyPrefix` | string | `semaphore_usage` | The start of the two collection names: 1 to 183 letters, digits and `_` |
| `hourlyBuckets`, `dailyBuckets` | boolean | `true` | `false` turns the hourly or daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after a flush a last use stays; `0` never removes it |

Both bucket switches cannot be `false`. `timeouts.request` bounds one flush and one read call (30 seconds by default); the relay also cuts a flush after the longest of `flushInterval`, `30s` and `retry.maxElapsed`.
A URI with `w=0` is refused at the first flush (refused writes would go unseen); `w=1`, `majority` and `journal=true`
are fine. See [the settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The user needs `insert` and `update` (and `find`, to read) on the two collections, and `createCollection` and
`createIndex` to let the relay make them (without them, create both yourself). `readWrite` holds all of these.

## Limits

- Counts are at least once, as for the Valkey kind. When the relay does not learn what the server did (a network error
  or timeout, also in the middle of a large write, or a failed second write of the buckets), or a write concern or
  command fails, the flush is sent again and the applied counts add twice. Last uses use `$max`: a repeat is safe.
- A write the server refuses for good is dropped, not repeated: a validator (`121`), a document over the size limit
  (`10334`), a count that holds no number (`14`) or would overflow (`2`). Logged: the numbers dropped (flush, total) and
  the code, never a key. A write with all operations refused fails the flush with the code (retried), as others do.
- A collection dropped while the relay runs fails the flush in flight (`175`); the repeat can count twice.
- A name not valid UTF-8 or over 1024 bytes is left out (logged once). A read skips, with no error, a document the relay
  could not write (a count not whole, a negative one, an `_id` of other order, a use time that is no number, an expiry
  that is no date) and reads whole doubles up to 2^53. Reads leave out expired documents (removed about each minute).
- Reading uses a second client and pool, from the same URI; with no `client:` section, set the pool with `maxPoolSize`
  in the URI (default 100). A server failure is logged as `store replied` and `mongocode` (`13` is unauthorized).
- Tested against MongoDB 9 in a container without authentication (writes, reads, indexes, dropped collection, four
  writers, refused documents, `w=0`) and a stand-in for the driver, not other versions or permissions. No client spans.

Next: [Notifiers](../notifiers/README.md).
