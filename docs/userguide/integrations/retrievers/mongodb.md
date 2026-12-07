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

`key: checkout.json` reads the collection `checkout`. A collection is a flag file, so it works in `flags.sources`, or
as a flag file of a flag set file, but not in `flagSets.sources`. It cannot be listed: a `prefix` is refused.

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

A document without a string `flag` is left out. `_id` is not part of the flag.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `mongodb` |
| `uri` | secret | required | The connection string with user and password, `fromEnv` or `fromFile` |
| `database` | string | required | The database that holds the collections |
| `watch` | boolean | `true` | Watches a change stream so a change is read at once |
| `tls.caBundleFile` | string | none | A PEM file; replaces the system roots and turns TLS on |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `timeouts.request` | duration | `30s` | Time for one read, at most `10m` |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Certificate check

A URI with `tlsInsecure=true` (or `sslInsecure=true`) and TLS on turns the check of the server certificate off. The relay
logs one warning at start, and `/info` shows `insecureTls: true` in `mongodbWatches`. Prefer `tls.caBundleFile`.

## Credentials and permissions

The relay only reads. Give the user the role `read` on the database, and put the account's database in `authSource`
of the URI. With narrower rights it needs `find` on each collection, and `changeStream` and `listCollections` on the
database for the watch:

```js
db.createUser({ user: "semaphore", pwd: passwordPrompt(), roles: [ { role: "read", db: "flags" } ] })
```

## How changes are picked up
On a replica set or Atlas the relay watches the database and reads a changed collection at once. It also reads every
collection at each `flagSets.pollInterval`, so a lost watch only delays a change.

A poll reads the whole collection, unless you opt in with one index of this exact name:

```js
db.flags.createIndex({ updatedAt: 1, flag: 1 }, { name: "semaphore_updated_at" })
```

- A poll then reads only the documents changed since the last one. The server counts the flags from the keys of this
  index, without reading a document (measured: 10 documents examined of 5,000, against 5,010 with `{ updatedAt: 1 }`).
  An index of that name on other keys is accepted too: right answers, only slower.
- No such index: the served flags and ETag do not change. The relay sends one `aggregate` that the server refuses, at
  first use and every 10 minutes: that is how it notices a new index. Drop the index to opt out.

Every write must set `updatedAt` from the server clock (`$currentDate` or `$$NOW`):

```js
db.flags.updateOne({ flag: "new-checkout" },
  { $set: { variations: { on: true, off: false }, defaultRule: { variation: "on" } }, $currentDate: { updatedAt: true } },
  { upsert: true })
```

A Date `updatedAt` is the update time and is not served (elsewhere it stays in the flag). A stamp over 2 minutes older
than the last seen (a slow writer clock, a late transaction), or a write that keeps its `updatedAt`, is found at the full
read every 10 minutes, with one warning.

## Limits

- One `aggregate` with the index as hint; a count finds a delete (then a full read). A replica set reads at `snapshot`.
- A document without a Date `updatedAt`, or two with one `flag`: full reads, one warning. `/info` `incremental` lists
  a collection with the index; `reason` says why it is read in full (`documentsWithoutUpdateTime`, `duplicateNames`,
  `staleUpdateTimes`, `indexDropped`); no reason means deltas.

Next: [Flag file format](../../configure-flags/create-flags.md).
