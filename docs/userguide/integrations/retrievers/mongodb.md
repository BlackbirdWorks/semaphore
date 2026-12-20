# MongoDB

Reads flags from a MongoDB collection: one document for each flag.

## Example

```yaml
version: 2
connections:
  mongo:
    type: mongodb
    uri: {fromEnv: MONGODB_URI}
    database: flags
flags:
  sources:
    - {connection: mongo, key: checkout.json}
```

`key: checkout.json` reads the collection `checkout`. A collection is a flag file: it works in `flags.sources` or as a
flag file of a flag set file, not in `flagSets.sources`. A `prefix` is refused.

## What the collection holds

One document for each flag. The field `flag` is the flag name; the other fields are the definition.

```js
use flags
db.checkout.insertOne({
  flag: "new-checkout",
  variations: { enabled: true, disabled: false },
  defaultRule: { variation: "enabled" }
})
```

A document without a string `flag` is left out. `_id` is no part of the flag.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `mongodb` |
| `uri` | secret | required | The connection string with user and password, `fromEnv` or `fromFile` |
| `database` | string | required | The database that holds the collections |
| `watch` | boolean | `true` | Watches a change stream so a change is read at once |
| `tls.caBundleFile` | string | none | A PEM file; replaces the system roots and turns TLS on |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `tls.insecureSkipVerify` | boolean | `false` | Turns the server certificate check off, see [Certificate check](#certificate-check) |
| `timeouts.request` | duration | `30s` | Time for one read, at most `10m` |
| `lookupTimeout` | duration | `100ms` | How long a segment call waits for the first connection to MongoDB. It bounds no read |
| `client` | block | none | MongoDB client settings, see [Client settings](#client-settings) |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Certificate check

`tls.insecureSkipVerify: true` turns the certificate check off for a connection that uses TLS: one warning at start, and
`/info` shows `insecureTls: true` in `mongodbWatches`. Prefer `tls.caBundleFile`.

```yaml
connections:
  mongo:
    type: mongodb
    uri: {fromEnv: MONGODB_URI}
    database: flags
    tls:
      insecureSkipVerify: true
```

The connection must use TLS (`tls=true` or `mongodb+srv` in the URI, or a `tls.caBundleFile`), else the start fails. A
URI with `tlsInsecure=true`, `sslInsecure=true`, `tlsAllowInvalidCertificates=true` or `tlsAllowInvalidHostnames=true` is
refused, and the error names this option.

Other options of the `uri` (`replicaSet`, `authSource`, `readConcernLevel`, ...) are the ones of the MongoDB driver.
`retryReads` and `retryWrites` are always off: the relay tries again at the next poll.

## Client settings

The optional `client` block tunes the MongoDB client. Leave it out, or omit a key, and the relay keeps what the `uri` sets for that key (for example `maxPoolSize=5`), or the driver default. The relay
sets a few options whatever the `uri` says: no retries of reads or writes, the read preference primary, and a server
selection timeout equal to `timeouts.request`. A key that is
not in the table, a value out of its range or a wrong type stops the start, and the error names the key, never a value.
The block is applied after the `uri`: a value here replaces the same parameter of the `uri`. The `uri` must be valid
first: the relay refuses a bad `uri` (for example `minPoolSize=10&maxPoolSize=5`) before it reads `client`.

```yaml
version: 2
connections:
  flags-mongo:
    type: mongodb
    database: flags
    uri: {fromEnv: MONGODB_URI}
    client:
      maxPoolSize: 16
      minPoolSize: 2
      connectTimeout: 5s
      compressors: [zstd]
flags:
  sources:
    - {connection: flags-mongo, key: checkout.json}
```

| Key | Range | Meaning |
|---|---|---|
| `maxPoolSize` | 1 to 256 (driver default 100) | Maximum connections in one pool |
| `minPoolSize` | 0 to 256, at most `maxPoolSize` (unless that is 0 in the `uri`: unlimited) | Minimum connections in one pool |
| `maxConnecting` | 1 to 64 (driver default 2) | Connections opened at once |
| `maxConnIdleTime` | `0s` to `24h` (`0s` keeps an idle connection until the pool closes) | Idle lifetime before a connection is closed |
| `connectTimeout` | 1s to 1m (driver default 30s) | Dial and handshake timeout |
| `heartbeatInterval` | 1s to 1h (driver default 10s) | Pause between server checks |
| `compressors` | `snappy`, `zlib`, `zstd` | Wire compressors to negotiate; each name once (a duplicate stops the start, also one between this list and `compressors` of the `uri`: with such a `uri`, any key in `client` stops the start) |

Every duration is a string such as `0s` or `5s`; a bare number is refused. Counts are integers.

The hosts, the credentials, TLS and the read preference are not keys: they belong to `uri` and `tls`. The relay reads
from the primary only: a `uri` with another `readPreference` (such as `secondary`) stops the start.

## Credentials and permissions

The relay only reads. Give the user the role `read` on the database (`authSource` in the URI). With narrower rights it
needs `find` on each collection, and `changeStream` and `listCollections` on the database for the watch:

```js
db.createUser({ user: "semaphore", pwd: passwordPrompt(), roles: [ { role: "read", db: "flags" } ] })
```

## How changes are picked up
On a replica set or Atlas the relay watches the database and reads a changed collection at once. It also reads every
collection at each `flagSets.pollInterval`, so a lost watch only delays a change.

A poll reads the whole collection, unless you opt in with one index of this name. The examples use the collection
`checkout` of `key: checkout.json`:

```js
db.checkout.createIndex({ updatedAt: 1, flag: 1 }, { name: "semaphore_updated_at" })
```

- A poll then reads only the documents changed. The one `aggregate` counts the flags from the index keys, so it
  examines every key of the collection on each poll but, apart from the changed documents, no document. The cost of
  a poll grows with the number of flags in index keys, and with the number of changes in documents. The index must
  hold both fields, `updatedAt` first and `flag` second: an index of that name on other keys gives right answers, only
  slower, because the counts then read every document.
- No such index: the served flags and ETag do not change. The relay sends one `aggregate` that the server refuses, at
  first use and every 10 minutes (a network error at first use is retried at the next 3 polls first). MongoDB does not
  log it at the default level, but it counts in `serverStatus().asserts.user`. Drop the index to opt out.

Every write must set `updatedAt` from the server clock (`$currentDate` or `$$NOW`):

```js
db.checkout.updateOne({ flag: "new-checkout" },
  { $set: { variations: { on: true, off: false }, defaultRule: { variation: "on" } }, $currentDate: { updatedAt: true } },
  { upsert: true })
```

A Date `updatedAt` is the update time and is not served (elsewhere it stays in the flag). A stamp over 2 minutes older
than the last seen, or a write that keeps its `updatedAt`, is found at the full read every 10 minutes, with a warning.

## Move an existing collection to the index

Nothing changes for a collection until the index exists: no new log line, and the served flags and the ETag stay as
they were. To move one, in this order:

1. Make every writer set `updatedAt` with `$currentDate` or `$$NOW`, as above.
2. Stamp the documents that have none: `db.checkout.updateMany({ updatedAt: { $not: { $type: "date" } } }, { $currentDate: { updatedAt: true } })`.
3. Create the index.

If you create the index first, nothing breaks: while a document has no Date `updatedAt` the relay reads the whole
collection at each poll and logs one warning. Once the index is there and the relay has seen it, a Date `updatedAt` is
no longer part of the flag, so the ETag of the flag set can change once. If the index is later dropped, the relay logs one
warning and reads in full again.

## Limits
- One `aggregate` with the index as hint; a count finds a delete (then a full read). A replica set reads at the read
  concern `snapshot`, so the count and the changed documents come from one point in time. A standalone server answers
  `snapshot` with error code 123 (`NotAReplicaSet`, "node needs to be a replica set member to use readConcern:
  snapshot"). The relay then asks the same statement again with the default read concern, and uses that concern for every
  later statement until it restarts. It logs nothing for this. The count and the changed documents are then two reads, and a pair that a write
  tore costs a full read. An array in `flag`: right counts, slower plan.
- A document without a Date `updatedAt`, or two with one `flag`: full reads, one warning. `/info` `incremental` lists
  a collection with the index; `reason` says why it is read in full (`documentsWithoutUpdateTime`, `duplicateNames`,
  `staleUpdateTimes`, `indexDropped`, `statementRefused`, `statementFailing`); no reason means deltas.

Next: [Flag file format](../../configure-flags/create-flags.md).
