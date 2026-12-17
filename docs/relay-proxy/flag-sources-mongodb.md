# Flags from MongoDB

The relay can read its flags from a MongoDB collection. Use a connection of type `mongodb`. Each collection is one flag
file: one document for each flag, as GO Feature Flag stores them. The relay serves the flags the same way as for S3:
see [flag sets from your buckets](flag-sources.md).

- You change a flag by changing its document (`updateOne`, `insertOne`, `deleteOne`). No restart.
- The relay reads the collection at every poll, with one `find`: a change reaches it at the next poll, see
  `flagSets.pollInterval`. On a replica set it also [watches the database](#the-watch), so a change is read at once.
- A collection that did not change is never loaded twice.
- A collection cannot be listed here: you name each one with a `key`, `<collection>.json`, never a `prefix`.
- A collection is a **flag file**, not a flag set file. Name it in the `flags` section of the bootstrap file, or as a
  flag file of a flag set file (`connection:` and `key:`). `flagSets.sources` does not take a `mongodb` connection.
- The same connection can also serve [dynamic segments](../configure-flags/segments-mongodb.md).
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the collection again.

## Example

Put one document in the collection `checkout`, in the shell `mongosh`:

```js
use flags
db.checkout.insertOne({
  flag: "new-checkout",                            // the name of the flag
  variations: { enabled: true, disabled: false },  // the rest is the definition of the flag
  defaultRule: { variation: "enabled" }
})
```

The relay, with the URI in the environment variable `MONGODB_URI`:

```yaml
version: 2
connections:
  mongo:
    type: mongodb
    uri: {fromEnv: MONGODB_URI}        # mongodb://user:<password>@host:27017/?authSource=flags
    database: flags
    maxRequestsPerSecond: 5            # optional
flags:
  sources:
    - {connection: mongo, key: checkout.json}      # the collection checkout
```

Ask for the flag:

```shell
curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'content-type: application/json' -d '{"context":{"targetingKey":"u"}}'
```

A flag set file can use the collection as one of its flag files, with its own API keys:

```yaml
apiKeys: [<your-api-key>]
flags:
  - connection: mongo
    key: checkout.json
```

## The documents

- One document is one flag. The field `flag` is its name (a string). The other fields are its definition, as in
  [create flags](../configure-flags/create-flags.md).
- The field `_id` is left out: MongoDB adds it to every document, and it is no part of a flag.
- A document without a `flag` field, or with one that is not a string, is left out. The relay logs it (see
  [If it does not work](#if-it-does-not-work)); the other flags are served.
- Two documents with the same `flag`: the one with the greater `_id` is used, and the relay logs it. With the `_id` that
  MongoDB makes, that is the one inserted later.
- The relay builds one JSON document from the collection, with the flags in the order of their names. The same
  documents give the same bytes, whatever their order in the collection.
- A collection that exists and has no document is an empty flag file: its flags are removed. A collection that does
  not exist is not found: see [If it does not work](#if-it-does-not-work).
- A `Date`, an `ObjectId` and a `Decimal128` are written as text (`"2026-12-02T10:30:00Z"`, the hex of the id, the
  decimal), as in GO Feature Flag. Use plain strings for the dates of a scheduled rollout.
- The whole file is limited in size like any flag file, see [limits](flag-sources.md#limits).

## The watch

On a replica set or Atlas the relay opens a change stream on the database. A change of a collection that a flag source
names makes the relay read it at once, instead of at the next poll. It is on by default; turn it off with `watch: false`
on the connection.

```yaml
connections:
  mongo:
    type: mongodb
    database: flags
    uri: {fromEnv: MONGODB_URI}
    watch: true            # the default
flagSets:
  pollInterval: 5m         # the poll stays the safety net
```

- The stream is a hint. It carries no flags: an event only starts a read of the whole collection, so what is served is
  always the newest state, and an event that comes late or twice cannot bring an older one back.
- The server sends only the events of the collections that the relay reads, and only what the relay needs (the kind of
  event and the collection, never a document). A collection that the relay reads for the first time is added: the
  stream is opened again at its position with the new list.
- A collection that is renamed over a collection that the relay reads (load a temporary collection, then
  `db.tmp.renameCollection("checkout", true)`) is a change of it, and so is the rename of it away.
- The poll goes on either way. If the stream is down, a change reaches the relay at the next poll.
- A flag file that was dropped, or that failed to be read, waits for the next try of the relay. An event wakes it at once
  (at most once in a second; the time between two such wake-ups doubles with each failed one in a row, up to the longest
  wait after a failure, and is a second again after a pass that works), and a flag file that was missing is looked for
  again at once.
- A new stream resumes where the last one ended. The position is kept in memory only, nothing is written to disk.
- When the stream cannot resume (MongoDB no longer has the history, the database was dropped or renamed), the relay
  starts a new one at the current state and reads at once, because it cannot know what changed in between.
- A failed stream, or one that the server closes before it lived, is opened again after a pause that grows from one
  second to one minute, with jitter. The next outage is said again in the log.
- `watch` is read at the start: a change of it needs a restart.
- A change asks the change source for a pass of every flag source, not only of this database. A database where other
  collections change often costs extra passes: the relay ignores the events of collections it does not read, but a
  busy collection that it reads makes a read for each event batch. Set `watch: false` there.

What the relay does when the stream cannot work:

| Situation | State in `/info` | What happens |
|---|---|---|
| A standalone server (no replica set) | `not-available`, reason `standalone` | One warning. The polling serves the flags. The relay tries again every few minutes |
| The user may not watch | `polling-only`, reason `forbidden` | One warning. The polling serves the flags. The relay tries again every few minutes |
| The server or the network fails | `retrying`, reason `unavailable` | One warning for the outage. The relay tries again, the polling goes on |
| `watch: false` | `off` | Nothing is run |

`/info` shows each stream in `mongodbWatches`: `connection`, `state`, `reason`, `events` (the reads it asked for),
`streams` (the streams opened), `received` (the events the server sent) and `insecureTls` (true when the connection
sets `tls.insecureSkipVerify: true`, which turns the check of the server certificate off; the relay logs one warning at
the start for it).

```yaml
connections:
  mongo:
    type: mongodb
    uri: {fromEnv: MONGODB_URI}
    database: flags
    tls:
      insecureSkipVerify: true   # needs a TLS connection; a URI with tlsInsecure=true is refused
```

See [Probes](probes.md). A standalone server is never a start failure: the relay
starts and polls, as before.

## Permissions

The relay only reads. Make a user with the role `read` on the database (it holds `find`, `listCollections` and
`changeStream`), or a role that has these actions:

```js
use flags
db.createUser({ user: "semaphore", pwd: passwordPrompt(), roles: [ { role: "read", db: "flags" } ] })
```

```js
use flags
db.createRole({
  role: "flagReader",
  privileges: [
    { resource: { db: "flags", collection: "checkout" }, actions: ["find"] },
    { resource: { db: "flags", collection: "" }, actions: ["changeStream", "listCollections"] }
  ],
  roles: []
})
db.createUser({ user: "semaphore", pwd: passwordPrompt(), roles: [ { role: "flagReader", db: "flags" } ] })
```

- The relay sends `find` on each collection. For a collection that returns no document it also sends `listCollections`
  with `authorizedCollections`, to tell an empty collection from one that is not there. That needs no privilege other
  than the `find` on that collection.
- The watch needs `changeStream` on the database (the resource `{ db: "flags", collection: "" }`), also when the user
  reads one collection. Without it the watch is `polling-only` and the flags are served by the poll.
- It never writes, and never lists the databases.
- Put the account in the database of `authSource` in the URI (`/?authSource=flags` above).
- Verified against MongoDB 7.0: the `read` role, the role of one collection, a wrong password, and a role that is
  revoked while the relay runs (the next poll is refused and the flags stay).

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `uri` | required | The connection string, as a secret: `{fromEnv: NAME}` or `{fromFile: PATH}`. It holds the user and the password, and is never written inline |
| `database` | required | The database that holds the collections |
| `tls.caBundleFile` | none | A PEM file with the certificate authority of the server. It replaces the system roots, and turns TLS on |
| `tls.minVersion` | `1.2` | `1.2` or `1.3`. It applies when the connection uses TLS (`tls=true` or a `mongodb+srv` URI in the URI, or a CA bundle) |
| `tls.insecureSkipVerify` | `false` | `true` turns the check of the server certificate off. The connection must use TLS, else the start fails. A URI with `tlsInsecure`, `sslInsecure`, `tlsAllowInvalidCertificates` or `tlsAllowInvalidHostnames` set to `true` is refused |
| `timeouts.request` | `30s` | The longest one read may take, at most `10m`. A poll waits for one read only as long as the poll interval, at least 5 s and at most 30 s; a read that takes longer goes on, shows as `timeout` meanwhile, and its answer is applied at the next pass |
| `watch` | `true` | A change stream on the database, so that a change is read at once. Needs a replica set, see [The watch](#the-watch) |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- The options of the URI (`replicaSet`, `tls`, `authSource`, `readConcernLevel`, ...) are the ones of the MongoDB driver.
  The relay sets some of them itself, and the URI cannot change them:
  - `retryReads` and `retryWrites` are off: the relay tries again at the next poll.
  - `serverSelectionTimeoutMS` is `timeouts.request`.
  - `appName` is `semaphore`.
  - Every read goes to the primary, so that the newest state is the one that is served: a secondary can lag. A URI with
    another `readPreference` (`secondary`, `nearest`, ...) is refused at the start, with the error
    `the URI asks for a read preference other than primary`. Options that a `mongodb+srv://` URI gets from the TXT
    record of its DNS name are merged into the URI by the driver before this check (read from the driver source; not
    run against a DNS server), so a `readPreference` of another mode in a TXT record is refused with the same error.
    Read preference tags and a maximum staleness are refused by the driver itself, as `the URI cannot be parsed`. The
    relay sets the primary after all of them in any case.
  - `directConnection=true` makes the driver read the one server of the URI, whatever its role, and ignore the read
    preference. A standalone server and a single-node replica set are fine that way. When the server is a secondary,
    the relay refuses to read from it: before each read of a flag file, and before each read of the version or of the
    members of a segment, it asks the server (`hello`), and a secondary gives a failed poll with the retryable error
    `the MongoDB server is a secondary`. The flags and members that were served stay, and the next poll asks again, so a
    step-down is seen at the next read and an election ends it. A connection that is not direct is not asked: the
    driver reads from the primary of the replica set. Verified against the stand-in for the protocol only: a replica set
    of two members was not run.
- `readConcernLevel` is yours. The default (`local`) reads what the primary has; `majority` reads only what a majority of
  the members has, and is the recommendation when a failover must never show a state that is rolled back.
- A read never goes over `timeouts.request`. A server that cannot be reached is a failed poll after that time. The MongoDB driver (v2) ignores `socketTimeoutMS` in the URI: `timeouts.request` is the only bound of a read.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| The documents | The flag file is built. An unchanged one is not loaded again |
| No document, collection exists | An empty flag file: the flags of this collection are removed |
| No document, no collection | A failure of the moment: a flag file that was served keeps its flags and the relay logs it once; one that was never there is not served yet. When the collection is back, the flags follow |
| `Unauthorized`, authentication failed, user not found | Refused. A flag file that was served keeps its flags |
| A timeout, a lost connection, any other error | The flags keep what they served and the relay tries again at the next poll |

- MongoDB keeps no modification time for a collection, and a time taken from one server would differ between relays.
  The relay records none for this flag file. Changes are detected by content, so every edit is served.
- The read is one `find`, sorted by `_id`. If documents change while the batches of a long collection are read, the
  flag file can mix two states for one poll; the next poll reads the new state. A change of several documents is not
  a transaction: write them together if a flag needs it.

## What is not supported

- A flag that changes without a replica set is found at the next poll. The change stream needs a replica set or Atlas.
- A `prefix`: collections are not listed.
- A filter, a projection or an aggregation: the whole collection is the flag file.
- `flagSets.sources`: a collection is a flag file, never a flag set file.
- Logging in with a certificate (`MONGODB-X509`), AWS (`MONGODB-AWS`) or Kerberos: not tested. The relay passes the
  options of the URI to the driver.

## Security

- The URI holds the password. It is never written to a log, an error, `/info`, `/readyz`, `/metrics` or a trace. The
  errors of the driver name the servers, so the relay shows its own text instead.
- The commands have no client span for now: the stock OpenTelemetry instrumentation of the MongoDB driver (v2) is not
  released yet, and the relay does not write its own. What is traced is the read of the flag file (its span names no
  document) and, for the watch, the span of each attempt to open a stream (`flagsource mongodb watch`), which names the
  state and the server address, and holds no URI. Client spans for the commands come back when the instrumentation
  exists.

## Client settings

The connection takes a `client` section for the options of the MongoDB driver that it has no key of its own for: see
[client settings of a connection](connection-client-settings.md).

## If it does not work

Read the log of the relay, in this order:

1. The relay stops at the start with `connections.mongo: uri: secret cannot be resolved: environment variable
   MONGODB_URI is not set`: the secret is missing. With `mongodb store: objectstore: invalid config: the URI cannot be
   parsed` the driver refused the URI (a user or password with `@`, `:` or `/` must be percent encoded).
2. `flags mongo/checkout.json: the store refuses the object (denied)`: MongoDB refused the login or the `find`.
   - `keptPrevious` is `true` when the flags of the collection were served before and are kept.
   - Check the user, the password, `authSource`, and the role (see [Permissions](#permissions)).
3. `flags mongo/checkout.json: the object does not exist`: the collection is not in the database (check `database` and
   the name before `.json`). With `"keptPrevious":true` it was dropped, and the flags stay.
4. `flags mongo/checkout.json: the store could not be read now (error)`, and `flag source: part of the pass failed, what
   could not be read stays as it was`: the relay got no answer. The log does not say why. Check the host and the port of
   the URI, `tls`, and that the server accepts the relay. It shows after `timeouts.request` (30s).
5. `mongodb collection: documents without a string flag field are left out` with `documents` and `collection`: some
   documents have no `flag`, or it is not a string. Find them:

   ```js
   db.checkout.find({ flag: { $not: { $type: "string" } } })
   ```

6. `mongodb collection: a flag name is used by several documents, the one with the greatest _id is used` with
   `replaced`: find the names that are used twice:

   ```js
   db.checkout.aggregate([ { $group: { _id: "$flag", n: { $sum: 1 } } }, { $match: { n: { $gt: 1 } } } ])
   ```

7. Nothing is logged and the flags never appear: check `key` (`<collection>.json`) in the `flags` section, and
   `mongosh` with the same URI: `db.checkout.countDocuments()`.

A refused or failed read keeps the last good flags and the relay tries again at the next poll. See the
[runbook](runbook.md) for a store outage.

## What was verified

- Against a real MongoDB in a container (the tests with the `docker` tag, and the commands of this page, run by hand
  with the relay): the flags served through OFREP, a changed flag, a document without a name, a role that is revoked,
  a wrong password, a collection that is not there, many batches, the role of one collection, and a flag file that is
  the same as what the GO Feature Flag retriever of this repository reads (the `_id` aside).
- Against a real MongoDB 9.0 as a single-node replica set and as a standalone server (the tests with the `docker`
  tag): the change stream (a change read at once, with no poll involved, in a few milliseconds; a stream that the server
  cuts and that opens again; a collection that is dropped and made again) and a standalone server that has no stream.
- Against a fake server that speaks the MongoDB protocol (the tests without a tag): the lost connection, a server that
  fails, the request timeout, TLS with a CA bundle and the lowest TLS version, and the relay with the stream and the
  flag sets.
- Not verified: TLS against a real `mongod`, `mongodb+srv`, a replica set of several members or a step down of its
  primary, a sharded cluster, Atlas, and other versions of MongoDB.

## If you come from GO Feature Flag

The GO Feature Flag `mongodb` retriever reads one collection. Here the database is the connection and each collection
is a `key`:

| `GO Feature Flag` | Semaphore |
|---|---|
| `uri` | `connections.<name>.uri`, a secret |
| `database` | `connections.<name>.database` |
| `collection` | the `key` of a `flags` entry: `<collection>.json` |

The documents stay as they are. See
[the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources) and the
[MongoDB retriever](../integrations/retrievers/mongodb.md) of the Go module and the `evaluate` command.
