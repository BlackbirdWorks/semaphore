# Segments - dynamic: MongoDB

A `mongodb` segment keeps its members in a MongoDB collection. The relay loads them into memory (the `snapshot` mode)
and reads them again when the version of the segment changes. See [Segments - dynamic](segments-store-setup.md) for what a
dynamic segment is and [Segments](../configure-flags/segments.md) for the rule syntax.

- Only the `snapshot` mode is served. A `mode: lookup` segment on a `mongodb` connection is refused when the file is
  loaded.
- The same connection can also be a [flag source](../integrations/retrievers/mongodb.md).

## Example

The definition (a `Segments` file that the flag set file lists in `segments`):

<!-- segments-doc -->
```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    key: beta
    version:
      key: versions/beta
      interval: 5s
```

The connection, in the bootstrap file:

```yaml
version: 2
connections:
  control: {type: s3, region: us-east-1, bucket: acme-control}
  audiences:
    type: mongodb
    database: flags
    uri: {fromEnv: MONGODB_URI}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
```

## Data model

- A segment is one collection. `key` is its name; without a `key` the collection has the name of the segment.
- A member is the `_id` of a document, and it must be a string. A document with another kind of `_id` (an ObjectId, a
  number) is left out, and the relay logs how many, once each time the number changes.
- A collection where no document has a string `_id` is not an empty set: the read fails, the members that were loaded
  stay served, and the set shows as stale.
- The version is the field `version` of one document. `version.key` is `<collection>/<_id>`: here the document
  `{_id: "beta"}` of the collection `versions`. The relay reads it every `version.interval`.
- Without `version.key` the segment has no version, and the relay reads the whole collection at every poll.

## Load members

In `mongosh`:

```js
use flags
db.beta.insertMany([{ _id: "alice" }, { _id: "carol" }])
db.versions.updateOne({ _id: "beta" }, { $set: { version: "2" } }, { upsert: true })
```

- Change the members, then change `version`. The relay reads the collection again within `version.interval`.
- A change of any value is a new version: a counter or a date both work.
- `semaphore-cli segment import` does not write to MongoDB.

## If the collection is dropped

MongoDB answers a collection that does not exist the same way as an empty one, so the relay checks which it is.

| What happened | What the relay does |
|---|---|
| The collection is empty (the documents were deleted) | The segment has no member: the set is replaced at once |
| The collection does not exist (dropped, or a wrong name) | A failed read: the members that were loaded stay served, and the relay tries again at the next poll |
| The collection was never there | Nothing was loaded: the lookups follow `onError` (a segment that is not a member by default) |

- The failed read is logged once, and the set shows as stale in `/info` until the collection is back.
- `missingKey` has no effect on this type: a collection that is not there is never read as "no member".
- To replace a whole segment, delete its documents and insert the new ones (or update them in place). Do not drop the
  collection and wait for the next poll.

## Permissions

The relay reads. The user needs `find` on the segment collections and the version collection, and `listCollections`
(with `authorizedCollections`, which needs no more privilege than the `find`):

```js
use flags
db.createRole({
  role: "segmentReader",
  privileges: [
    { resource: { db: "flags", collection: "beta" }, actions: ["find"] },
    { resource: { db: "flags", collection: "versions" }, actions: ["find"] }
  ],
  roles: []
})
```

## Options

The settings of the connection are in the [MongoDB flag source](../integrations/retrievers/mongodb.md#connection-settings):
`uri`, `database`, `tls` and `timeouts.request`, which also bounds one read of a segment. `lookupTimeout` (default
`100ms`, the same as before it was a setting) bounds how long a segment call waits for the first connection to MongoDB. A call that is not served
by then fails as not connected and the segment is unknown until the connection is up. It does not bound a read: MongoDB
serves snapshots only, there is no lookup per evaluation, and the snapshot reads keep `timeouts.request`. Every read goes to the
primary; a URI with another `readPreference` is refused, and a direct connection to a secondary fails the read (see the flag source page). The `watch` setting is for
flags only: the segments are found by the version poll.

## What was verified

- Against a real MongoDB 9.0 server in a container (the tests with the `docker` tag): the members, a
  changed version, a dropped and a created collection, and the shared conformance suites of the snapshot mode.
- Against a fake server that speaks the MongoDB protocol (the tests without a tag): the same conformance suites, the
  failures of the server and the refusal of a user.
