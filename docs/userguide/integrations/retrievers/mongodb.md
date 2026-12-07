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
logs one warning at start with the name of the connection, and `/info` shows `insecureTls: true` for it in
`mongodbWatches`. Prefer `tls.caBundleFile`.

## Credentials and permissions

The relay only reads. Give the user the role `read` on the database, and put the account's database in `authSource`
of the URI. With narrower rights it needs `find` on each collection, and `changeStream` and `listCollections` on the
database for the watch:

```js
db.createUser({ user: "semaphore", pwd: passwordPrompt(), roles: [ { role: "read", db: "flags" } ] })
```

## How changes are picked up

On a replica set or Atlas the relay watches the database and reads a changed collection at once. It also reads every
collection at each `flagSets.pollInterval`, so a lost watch only delays a change. Without `changeStream` rights, or
on a server without a replica set, only the poll applies.

A poll reads the whole collection, unless the collection opts in to incremental reads:

- Every document has a field `updatedAt` that is a BSON Date, set by the server clock.
- A poll then reads only the documents changed since the last one, and counts the flags to find deletes.
- Nothing else changes: no setting, no index, no new permission. Without `updatedAt` a poll reads it all, as before.

Set the field in every write with `$currentDate` (the server clock, never the clock of your application):

```js
db.flags.updateOne(
  { flag: "new-checkout" },
  { $set: { flag: "new-checkout", variations: { on: true, off: false }, defaultRule: { variation: "on" } },
    $currentDate: { updatedAt: true } },
  { upsert: true }
)
```

The field is the update time, not part of the flag: the relay does not serve it.

## Limits

- A collection that does not exist is not found; an empty one removes its flags.
- A document without a Date `updatedAt` in a collection that has them makes every poll a full read, and one warning.
- A write that keeps its `updatedAt` is found at the next full read (every 10 minutes), with one warning.
- A delete is found by counting the flags: the relay then reads the whole collection.
- The relay reads from the primary only. Changed documents over 16 MiB in one poll are read in full instead.
- The server scans the collection for each poll (an index on `updatedAt` is not used); the saving is in what it sends.

Next: [Flag file format](../../configure-flags/create-flags.md).
