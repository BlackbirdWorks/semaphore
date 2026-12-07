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
db.flags.createIndex({ updatedAt: 1 }, { name: "semaphore_updated_at" })
```

- A poll then reads only the documents changed since the last one.
- No such index: nothing changes. Drop it to opt out; a change is picked up within 10 minutes.

Every write must set `updatedAt` from the server clock (`$currentDate` or `$$NOW`):

```js
db.flags.updateOne(
  { flag: "new-checkout" },
  { $set: { flag: "new-checkout", variations: { on: true, off: false }, defaultRule: { variation: "on" } },
    $currentDate: { updatedAt: true } },
  { upsert: true })
```

- A Date `updatedAt` is the update time and is not served (elsewhere it stays in the flag).
- A stamp over 2 minutes older than the last seen (a slow writer clock), or a write that keeps its `updatedAt`, is found
  at the full read every 10 minutes, with one warning.

## Limits

- The poll is one `aggregate` with the index as hint, and counts the flags to find a delete (then it reads it all). On a
  replica set it reads at `snapshot`; a standalone server cannot, and the two scans agree within a poll.
- A document without a Date `updatedAt`, or two with one `flag`: full reads, one warning.
- `/info` `incremental`: `deltaUnavailable: true` means full reads; no index, not listed.
- A transaction committed over 2 minutes after its stamp waits for the full read.

Next: [Flag file format](../../configure-flags/create-flags.md).
