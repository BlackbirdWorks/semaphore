# Segments, dynamic

A dynamic segment keeps its members in a store and the relay reads them there. The stores are Redis, Valkey,
DynamoDB and MongoDB. Use it for large or fast changing audiences. The relay only reads, so a read-only user is enough.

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

`type` can be `redis`, `valkey`, `dynamodb` or `mongodb`. The braces in `{beta}` are a hash tag: they keep the keys together on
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

## DynamoDB

The segments live in the table that holds the flags of the connection (`table`, default `semaphore_flags`). One table
serves both: the flag items have `pk = v1#<file>`, the segment items have `pk = s1#<segment>...`, and the
[flag source](../integrations/retrievers/dynamodb.md) never reads a segment item. This is tested against the gopherstack
emulator of DynamoDB (1.10.3), not against AWS.

Create the table. It is the table of the flag source (key `pk`, `sk`, the index `changed`) plus the sparse index
`members_idx`:

```shell
aws dynamodb create-table --region eu-west-1 --table-name semaphore_flags \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S AttributeName=upd,AttributeType=N \
    AttributeName=seg,AttributeType=S AttributeName=mid,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE --billing-mode PAY_PER_REQUEST \
  --global-secondary-indexes \
    'IndexName=changed,KeySchema=[{AttributeName=pk,KeyType=HASH},{AttributeName=upd,KeyType=RANGE}],Projection={ProjectionType=KEYS_ONLY}' \
    'IndexName=members_idx,KeySchema=[{AttributeName=seg,KeyType=HASH},{AttributeName=mid,KeyType=RANGE}],Projection={ProjectionType=KEYS_ONLY}'
```

The index `members_idx` (partition `seg`, sort `mid`, keys only) is sparse: only the member items that a segment writer
creates are in it. The relay never reads it. It is for the writer SDK and CLI for DynamoDB, which arrive in a following
change; if you manage the members by hand, you can leave it out.

The connection and the definitions:

```yaml
# bootstrap file
version: 2
connections:
  audiences: {type: dynamodb, region: eu-west-1}
```

```yaml
# segments file
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    mode: lookup
    layout: keys
  - name: staff
    connection: audiences
    mode: lookup
    layout: set
  - name: early
    connection: audiences
    mode: snapshot
```

The segment name names the items, so `key` is refused for a `dynamodb` connection (the definition is rejected alone).

### Layout `keys` (the default for `lookup`)

One item for each member. The member is in the partition key: `pk = s1#<segment>#<id>`, `sk = m`. The relay asks for the
items of an evaluation with one `BatchGetItem` by full key. Write the id as the rule reads it (the targeting key):

```shell
aws dynamodb put-item --region eu-west-1 --table-name semaphore_flags \
  --item '{"pk": {"S": "s1#beta#alice@example.com"}, "sk": {"S": "m"}}'
aws dynamodb delete-item --region eu-west-1 --table-name semaphore_flags \
  --key '{"pk": {"S": "s1#beta#alice@example.com"}, "sk": {"S": "m"}}'
```

A segment with no item for an id says "not a member". A `keys` segment is never held in memory whole, and `snapshot`
mode is not available for it.

With `normalize: trimLower`, a `lookup` segment asks the store for the normalised id. A `snapshot` segment finds a member
stored in the normalised form (what the writer SDK and the CLI store) and also one stored exactly as the caller sends it.

### Layout `set` (the default for `snapshot`)

One item for the whole segment: `pk = s1#<segment>`, `sk = set`, and the String Set `ids`. `ADD` creates the item and
adds members, `DELETE` removes them:

```shell
aws dynamodb update-item --region eu-west-1 --table-name semaphore_flags \
  --key '{"pk": {"S": "s1#staff"}, "sk": {"S": "set"}}' \
  --update-expression 'ADD ids :ids' \
  --expression-attribute-values '{":ids": {"SS": ["alice@example.com", "bob@example.com"]}}'

aws dynamodb update-item --region eu-west-1 --table-name semaphore_flags \
  --key '{"pk": {"S": "s1#staff"}, "sk": {"S": "set"}}' \
  --update-expression 'DELETE ids :ids' \
  --expression-attribute-values '{":ids": {"SS": ["bob@example.com"]}}'
```

DynamoDB removes the attribute `ids` when its last member is deleted. An item that exists with no `ids` is an empty
set: every id is not a member. An emptied segment that has no item at all reads as a segment that does not exist, see
`missingKey`. An `ids` that is present and is not a String Set (a string, a list, a number set) is an error, not an
empty set: the lookups of that segment are unknown (`onError` applies), a snapshot pull fails and keeps its last good set,
and the relay logs one warning for the segment. Valkey answers a key of another type the same way. An `ids` of type `NULL` is the same as no `ids`: an empty set, so every id is not a member (a writer or a hand edit may store `NULL` for an emptied set). An empty list is not: a list is never a valid `ids`. A `lookup` segment of this layout reads the whole item for each evaluation. A small set (up to
`maxEntries` members) is held in memory by the relay and answered with no call, as on Valkey.

### Metadata and the version

The item `pk = s1#<segment>`, `sk = meta` is optional. A writer keeps in it the attribute `version` (a number that only
grows) and `updatedAt` (Unix milliseconds, UTC). Every 5 seconds (more often when a snapshot segment of the connection has a shorter `version.interval`) the relay reads, with one consistent `BatchGetItem`,
the metadata items of the segments that follow it: a `snapshot` segment, and a `lookup` segment with a cache, that
declares no `version`. A segment with a `version.key`, or with no cache, has its item left alone. When the `version` of a segment that declares no `version` in its definition changes,
the relay pulls a `snapshot` segment again and drops the cached answers of a `lookup` segment. Any new
`version` counts as a change, also a lower one (a restored table). After a hand edit, raise it:

```shell
aws dynamodb update-item --region eu-west-1 --table-name semaphore_flags \
  --key '{"pk": {"S": "s1#staff"}, "sk": {"S": "meta"}}' \
  --update-expression 'SET updatedAt = :now ADD version :one' \
  --expression-attribute-values '{":now": {"N": "1796000000000"}, ":one": {"N": "1"}}'
```

`ADD` creates the item at version 1 when it does not exist. If a metadata item that the relay followed is deleted, that is
a change too: the relay drops the cached answers and the held set of that segment once, and then treats the segment as
one with no metadata (the cache time bounds the answers). A failed read of the metadata drops nothing.

With the default `consistentRead: false` a lookup can see the new `version` before the changed member item is readable.
So after the relay sees a new `version` of a segment, it reads the members of that segment with a consistent read for one
more interval (5 seconds), and so is the whole request of an evaluation that also asks for other segments, because
`BatchGetItem` sets the read for the table. These reads cost 1 read unit instead of 0.5 per item, only after a change. The first version that the relay reads of a segment opens the same window, because a change may have landed while the relay was not reading (a start whose first read failed, or a reload that rebuilt the connection): so after every start and every reload the lookups of a segment that follows the metadata are read consistently for one metadata interval (5 seconds), once. With `version.key: <pk value>` in the definition the relay
reads the attribute `version` (string or number) of the item with that partition key and the sort key `meta` instead,
and ignores the metadata.

The `version` and `updatedAt` of the metadata item decide whether the relay can read it. If `mode`, `layout` or `pending` has a type that is not a string, the relay ignores that attribute (it reads it as absent, so a `pending` of the wrong type is not a pending change), keeps following the `version`, and logs one warning for the segment while it lasts. A `version` or `updatedAt` that is not a whole number makes the whole item damaged: the relay reads the segment as one with no metadata.

### At the start

When a connection is up, the relay checks it once, off the request path, so that the first evaluation does not pay for it. For DynamoDB that is one consistent `BatchGetItem` (the metadata items of the segments that follow them, or a key that cannot exist): it warms the client (the connection to the service and the credentials) and tells a missing table or a denied read at once, as one warning in the log and in the health of the connection. The check runs under `timeouts.request` of the connection, never under `lookupTimeout`. The relay starts and serves flags whatever the result: a store that is down at the start answers the segment rules by their `onError`, and the check is tried again until it works.

### Options

| Key | Where | Default | Meaning |
|---|---|---|---|
| `table` | connection | `semaphore_flags` | The table of the flags and the segments |
| `consistentRead` | connection | `false` | `true` makes the reads of the lookups and of the metadata strongly consistent: twice the read units, never older than the last write. An eventually consistent read is normally less than a second behind. The read of the set for a held set or a snapshot is always consistent |
| `lookupTimeout` | connection | `100ms` | Bounds the `BatchGetItem` of the lookups of one evaluation (the re-asks included). A longer call ends as a timeout and the lookups are unknown. The default is the one of Valkey: the client is warm after the check at the start, and a table in the region of the relay answers well within it. Raise it for a table in another region. The metadata, version and snapshot reads use `timeouts.request` |
| `layout` | definition | see above | `keys` or `set` |
| `key` | definition | not allowed | The items are named by the segment name |

The segment names are `a-z`, `0-9`, `_` and `-` (at most 64), so they never hold a `#`.

### Permissions

The relay only reads the table and not the index `members_idx`:

```json
{
  "Effect": "Allow",
  "Action": ["dynamodb:BatchGetItem", "dynamodb:Query"],
  "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_flags"
}
```

### DAX

DAX (the DynamoDB Accelerator) is an in-memory cache in front of a table. With it the member lookups of a busy relay
are answered by the cluster instead of the table. It is optional, and you can add it later:

1. Make the table and point the relay at it, as above. Nothing else is needed.
2. Later, create a DAX cluster for the table (the cluster is reachable only inside its VPC, so the relay must run there).
3. Add one line to the connection and restart the relay:

```yaml
# bootstrap file
connections:
  segments-db:
    type: dynamodb
    region: eu-west-1
    daxEndpoint: dax://my-cluster.abc123.dax-clusters.eu-west-1.amazonaws.com:8111
    daxItemTtl: 5m   # the item TTL of the cluster, the default
```

`daxEndpoint` is the cluster endpoint (`daxs://` for a cluster with TLS). The relay uses the credentials and the region
of the connection. `daxItemTtl` must be the item TTL of the cluster (its parameter group, 5 minutes by default), from
`1s` to `24h`. The flags stay on the table: only the segment lookups use DAX. `daxEndpoint` with `consistentRead: true`
is refused when the file is loaded, because DAX never answers a consistent read.

What goes through DAX and what does not:

- A member lookup of a segment goes through DAX (an eventually consistent read), unless the segment changed lately.
- The metadata, the version, the size, the snapshot and the held set always read the table, consistently. DAX's query
  cache is never used.
- A segment whose version changed is read from the table for `daxItemTtl` plus a margin, then goes back to DAX.
  - The window is the longer of `daxItemTtl` and the metadata interval (5 seconds), plus one metadata interval, plus 5
    seconds: 5 minutes 10 seconds with the defaults. It is not configurable.
  - Why: DAX may still hold the old item, or the answer "not found", for one item TTL.
  - Why the margin: a cache fill reads the table eventually consistent, so a fill made just after the writer put the
    members can still cache the old state, and keeps it for a full item TTL. The margin covers that replica lag (normally
    under a second) and clocks that run apart.
- After a start or a reload every segment that follows a version reads the table for the same window, once, for the same reason.
  - The same holds after every change of the segment definitions: the relay starts the window again for the segments that follow a version.
  - A rolling restart therefore puts the followed segments of each relay on the table for about `daxItemTtl` (5 minutes 10 seconds with the defaults): size the table for that load.
- A segment with a fixed `version.value` follows nothing and goes to DAX from the start. For the first seconds after a start,
  until the DAX client is connected, its lookups are unknown and `onError` applies. There is no fallback to the table.
  Because no version change opens a window for it, a segment that follows no version can serve an answer that is old for
  up to `daxItemTtl` after you edit its items by hand.
- An evaluation that asks for segments in both states sends two requests at the same time, one to each client. Without
  DAX it is always one.

How a change is picked up: the writer adds the member items and then raises the `version` (see above). The relay sees the
new version within one metadata interval and reads that segment from the table from then on. When the window ends the
cache entries from before the change have expired, and the segment is read through DAX again.

Which segments follow a version, with DAX:

- Every lookup segment that declares no `version` follows the metadata of its writer, with or without a relay cache
  (`lru`). A segment with `lru` off joins the one metadata read of the interval that the other segments already make
  (one extra read for each interval when no other segment follows).
- A segment with `version.key` follows that item. A segment with a fixed `version.value` follows nothing.
- Without `daxEndpoint` nothing changes: a lookup segment with no relay cache reads no metadata.
- A segment that has no metadata item (written by hand) has no version that can change: after the first window it is
  read through DAX all the time. After you edit it by hand without raising a version, an answer can stay old for the
  item TTL of the cluster, plus the cache time of the relay (`lru`). Raise the `version` after a hand edit, or let the
  writer SDK do it. The first metadata item that appears is a change and opens a window.

`daxEndpoint` on a connection that no dynamic segment uses is accepted: the relay logs one warning that names the
connection ("daxEndpoint is set but no dynamic segment uses this connection"), so that you can add segments later.

Is DAX working? When a dynamic segment uses the connection, the relay reads one key that cannot exist through DAX at
the start of that connection (a connection that no segment uses is not dialled and not checked). A wrong endpoint or a missing
`dax:` permission shows in the log (one line for each failure class, see below) and never stops the start. Then:

- `/info` shows, for the connection (`config.segmentStores[].accelerator`; there is none for a connection without
  `daxEndpoint`): its `state`, the last failure class (`lastFailure`) and its time in UTC (`lastFailureAt`), the `requests` sent,
  the `failures` by class (calls that failed), and `bypassedLookups`, the lookups that read the table because of a window.
  - `idle`: no request was sent yet.
  - `connecting`: the DAX client is still being built, which is no failure. If it is not built after one minute the state
    becomes `failing`, class `timeout`. With the checks below (at 0, 5, 15, 35 and 75 seconds) that is at the check
    after the first minute, about 75 seconds after the first one.
  - `ok`: the last request worked.
  - `failing`: the last request to DAX failed: a timeout, a connection error, throttling, a server error or a refused
    credential. A bad item is not one of these: the cluster answered. It is a problem of the segment (see below).
  - What keeps the state true: every lookup that goes through DAX sets it. The relay also checks it itself, off the
    request path, with one read of a key that cannot exist, so that a connection without traffic shows its true state:
    - While the state is not `ok` (`idle`, `connecting`, `failing`) the first check is at once, then after 5 seconds,
      then 10, 20, 40, and then once a minute, until it is `ok` again; the wait starts again at 5 seconds after that.
    - While the state is `ok` the relay checks once a minute, and sends nothing in a minute in which a lookup went
      through DAX. A DAX that stops answering while nobody asks is therefore `failing` in `/info` within one to two
      minutes: a minute in which a lookup went through DAX sends no check, and the check after it comes one minute later.
    - A DAX that recovers while nobody asks shows `failing` for up to one minute more (the longest wait between checks).
      Lookups do not wait for the shown state: each one tries DAX, and the state is shown in `/info` only, it does not
      route.
    - The metadata pass does not check DAX. Lookups and the check above keep the state fresh.
    - The check runs at the end of the pass, after the snapshot refresh and the version reads, and it has a time bound of its own: a
      cluster that does not answer delays none of them. It has a trace span of its
      own (`segments accelerator check`) with the error status when it finds the cluster failing. A connection
      without `daxEndpoint` is never checked.
  - A set item that DAX or the table returned and that cannot be read (for example `ids` of another type) is a fault of
    the data of its segment, not of the client: its lookups are unknown (`onError` applies), and the relay logs one
    `WARN` line for the segment, with `client=dax` or `client=table` for the client it came through, until the item reads
    well again. It does not change the state of DAX or the health of the connection, and it is the same with and
    without DAX.
- The log has one `WARN` line for each failure class since the last recovery, and one `INFO` line when DAX works again,
  never one for each lookup. The line holds the class and a cause from a fixed list, never the text of the error (it can
  hold the endpoint): the cause is one of `no-route`, `unknown-host`, `connection-refused`, `connection-reset`,
  `network`, `timeout`, `access-denied`, `bad-credentials`, `table-not-found`, `throttled`, `server-error`,
  `invalid-request`, `api-error`, `not-ready` or `other`.
  The failure class `unavailable` includes anything the DAX client reports without a known code (a connection that the
  cluster closed, a reply the client cannot map): the relay tries such a read again before it counts a failure.

```text
WARN DAX requests are failing: the lookups sent to DAX are unknown class=server cause=access-denied
```

  - A missing `dax:` permission is `access-denied`; a wrong endpoint is `no-route` or `unknown-host`.
- The metrics `semaphore_segment_dax_requests_total`, `semaphore_segment_dax_failures_total` (by `class`) and
  `semaphore_segment_dax_bypassed_lookups_total` count the same for each connection (see the probes page).
- A failing cluster does not make the relay unready: the flags still serve, and only the lookups sent to DAX are unknown.
- If the cluster is not reachable at the start the relay starts anyway. The lookups that need DAX are unknown until the
  client finds the cluster members, which it retries on its own every few seconds: no restart is needed.

If the cluster does not answer (unreachable, a timeout, throttled), the lookups of that evaluation are unknown and the
rule's `onError` applies, as for a table that fails. The relay does not fall back to the table: a fallback would send the
whole load to a table that you sized for a cache in front of it.

Permissions: DAX has its own data-plane actions, and the cluster reads the table with its own service role. The relay
sends only `BatchGetItem` to the cluster (the lookups and the start-up check), so that is the one action to allow.

```json
{
  "Effect": "Allow",
  "Action": ["dax:BatchGetItem"],
  "Resource": "arn:aws:dax:eu-west-1:123456789012:cache/my-cluster"
}
```

- Keep the `dynamodb:BatchGetItem` and `dynamodb:Query` policy above: the relay reads the table directly too.
- The service role of the cluster (trusted by `dax.amazonaws.com`) needs `dynamodb:BatchGetItem`, `dynamodb:GetItem`,
  `dynamodb:Query` and `dynamodb:DescribeTable` on the table. Whoever may use the cluster reads the table with that role.

With global tables use one DAX cluster in each region, each with its relay. A change that you make in one region
reaches the table of the other region after a short replication delay, and a cluster there can answer from before it.
This is accepted for segment data: the relay adds no settling wait.

The writer SDK and the command line write to the table with a plain DynamoDB client, never through DAX.

Checked against what:

- Against the gopherstack 1.10.3 emulator, with the real DAX client of the relay (`aws-dax-go-v2`) and the DAX data plane
  of the emulator, which reads the tables of its DynamoDB endpoint: member, not a member and a missing key (`keys` and
  `set` layouts); one evaluation that reads one segment from the table (inside its window) and another through DAX; a
  cluster that goes away (the lookups are unknown, the table is not read in its place, the state is `failing`) and comes
  back; and, with the item cache of the emulator on, the case this design exists for: DAX holds the answer "not a member",
  the writer adds the member and raises the version, the segment with a version answers "member" at once from the table,
  a segment without a version still answers "not a member" until the item TTL (the limit described above), and after the
  window the relay is back on DAX and gets the new item, because the entry has expired.
- The whole relay (the HTTP API with a `daxEndpoint`, lookups of both layouts, `/info` and the DAX metrics) against the
  same emulator, with the request of the lookups as the relay sends it (with its projection).
- With fakes of the table and of a cluster that caches with a TTL and reads the table a little behind: the routing, the
  length of the window (replica lag included) and every failure class.
- Not against a real DAX cluster: the item TTL of the emulator runs on real time and is short in the rows, a real cluster
  has the TTL, node failover, throttling, TLS (`daxs://`) and IAM of AWS.

### Limits and costs

- With DAX a segment whose version changed reads the table for the whole window (about 5 minutes 10 seconds with the
  defaults) instead of DAX: one strongly consistent read for each distinct id (a `keys` lookup: 1 read unit each) or for the whole set item (a `set` lookup: up to 100 read units for a 400 KB set). A writer that changes a segment
  often keeps its lookups on the table.
- The `set` layout is one item, and DynamoDB limits an item to 400 KB: about 9,000 members of 36 characters (an id plus
  about 3 bytes of overhead each). A larger segment uses the `keys` layout.
- An id is 1 to 1,980 bytes of UTF-8 (the limit of a partition key). The relay refuses ids over `segments.resolver.maxIdBytes`
  first, which is 512 by default as for Valkey: raise it, up to 1,980, for longer ids. With `normalize: trimLower`, an id that is empty or white space only,
  or that is not valid UTF-8, is not a member and costs no call. A longer id can never be stored (the writer refuses it), so it is not a member and costs no call, on a `lookup` and a `snapshot` segment alike; `onError` is not reached and the status is healthy. The relay counts it (`semaphore_segment_lookups_total{result="oversized"}`) and writes one warning for each segment each minute, with the segment, the length and the limit but never the id.
- Read units: a `keys` lookup reads one item of at most 4 KB for each distinct id: 0.5 read unit (1 with
  `consistentRead`). A `set` lookup reads the whole item: 0.5 read unit for each 4 KB of it, so a set of 400 KB costs 50
  units per call. The cache of the relay and the held set keep the calls rare.
- An evaluation sends one `BatchGetItem` for all its lookups, of both layouts and every segment of the connection.
  DynamoDB takes 100 keys in one request: with more distinct ids the relay sends several requests, at most 4 at the same
  time. Keys that DynamoDB leaves unprocessed (a throttle) are asked again twice after a short random wait (about 25 ms,
  then 50 ms), then those ids are unknown.
- A throttled or failed call makes the lookups unknown and is never cached.

## Fields of a definition

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | Name used in rules |
| `connection` | string | required | Connection of the bootstrap file |
| `key` | string | see below | Redis, Valkey: the key of the set, or the prefix of member keys. MongoDB: the collection. DynamoDB: not allowed, the segment name names the items |
| `layout` | `set` or `keys` | `set` (DynamoDB: `keys` for `lookup`, `set` for `snapshot`) | Redis, Valkey, DynamoDB: one set, or one key (item) for each member. `keys` needs `mode: lookup` |
| `mode` | `snapshot` or `lookup` | `snapshot` | `snapshot` keeps the whole set in memory. `lookup` asks the store and caches answers. MongoDB has `snapshot` only |
| `missingKey` | `notMember` or `unknown` | `notMember` | What a segment that is not in the store means. With `unknown` the lookup is unknown, on a `lookup` and a `snapshot` segment alike: the store is healthy (the status is not `STORE_ERROR`) and `onError` applies. A `lookup` segment also writes one warning when it is found missing and one line when it is back |
| `onError` | `notMember`, `member`, `unknown` | `notMember` | What an unanswered lookup becomes |
| `version.key` | string | none | A version key: a key the writer changes after it changes the members. MongoDB: `<collection>/<id>`, field `version`. DynamoDB: the partition key of an item with sort key `meta`, attribute `version` |
| `version.value` | string | none | A version written in the definition. Not with `version.key` |
| `version.interval` | duration | `5s` | How often the version is read. 100ms to 24h. Needs `version.key` |
| `lru` | object | see below | Cache of a `lookup` segment |
| `breaker` | object | see below | Circuit breaker of a `lookup` segment |

Without `key`, the set is `semaphore:segment:{<name>}` for Redis and Valkey, and a collection with the segment name for
MongoDB.

## Load members

```shell
redis-cli SADD 'semaphore:segment:{beta}' alice carol
redis-cli SET semaphore:segment:beta:version "$(date +%s)"
```

- A `snapshot` segment reads the version and pulls the set again only when it changed. With no version it pulls the
  whole set at every refresh.
- On a `valkey` or `dynamodb` connection, a `snapshot` segment that declares no `version` follows the metadata that the
  [segments SDK](segments-sdk.md) writes (on DynamoDB see [DynamoDB](#dynamodb) for the item). The relay reads it every `5s` by default (the metadata read has no setting of its own: `version.interval` applies to a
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
  - The user of the connection needs `+hmget` too, for a `snapshot` segment and for a `lookup` segment that has a cache
    (both follow the metadata). Without it the relay logs one warning, follows no metadata, and a lookup segment keeps
    its cached answers until their time-to-live. The relay tries again after one minute, then after twice the wait each
    time, up to 15 minutes, with one `HMGET`; when the permission is granted it logs one line and follows the metadata
    again, with no restart. Only a refusal (`NOPERM`) turns it off: a timeout or `LOADING` does not.
  - `/info` shows it for each flag set under `config.flagSets[].segments.dynamicStates.snapshots`: `versionSource`
    (`sdk` or `key`; left out when nothing versions the segment and it is pulled at every refresh), and for `sdk` the
    `version`, `updatedAt` (UTC), `members` and `pending` that the relay read. While the last read of the metadata
    failed, `stale` is `true` and these are the last good read, not the state of the store. A segment that the SDK writes for the
    first time shows `pending` and no version until the first change is announced.
  - A `lookup` segment that declares no `version` follows it too: when the metadata version of the segment changes, the
    relay drops the cached answers of that segment (and its held set), see
    [How changes are picked up](#how-changes-are-picked-up).
- To replace a segment, build the new set under another key and rename it over the old one. Do not delete it and add
  members again. Redis and Valkey remove an empty set, so an emptied segment looks missing.
- `semaphore-cli segment import` writes a set for you, see [segment](../tooling/segment.md).

## How changes are picked up

The rules below hold for Valkey and DynamoDB. A Redis segment has no metadata: it uses its `version.key`, or the cache
time. The version of a segment comes from one place, and the relay reads it at the interval described above (`5s` by
default).

| The segment has | What the relay does when the version changes |
|---|---|
| `version.key` in the definition | A `snapshot` segment pulls the set again. A `lookup` segment drops its cached answers and its held set. The metadata is not read |
| no `version`, and the store has metadata (written by the [segments SDK](segments-sdk.md) or `semaphore-cli segment`, or by you) | The same, when the metadata version changed. This holds for `snapshot` and `lookup` segments alike |
| no `version`, and no metadata (a segment that is managed by hand) | A `snapshot` segment is pulled at every refresh. A `lookup` segment keeps its cached answers until `ttl` or `negativeTtl` ends, and a held set is read again on its own schedule |

- A change that the SDK or the CLI writes raises the metadata version, so every relay sees it within one interval, for a
  `snapshot` and a `lookup` segment alike. For a `lookup` segment the relay drops the cache of that segment only.
  A burst of changes that one read sees is one drop.
- A change that you make by hand (`SADD`, `put-item`) raises nothing. Raise the version yourself after it:
  call `Writer.Bump` of the SDK on Valkey, or raise the `version` of the metadata item on DynamoDB (see below).
  The CLI command `bump` of a `lookup` segment that has no `version.key` is refused today. Without a raised version
  the relay waits for the cache time of a `lookup` segment.
- A failed read of the metadata drops nothing. The cache time bounds how long old answers live.
- An explicit `version` in the definition always wins. The relay never mixes it with the metadata.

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

## Circuit breaker of lookup segments

After a number of failed calls in a row the relay stops asking the store about a `lookup` segment for a while: the
lookups are answered by `onError` at once. Then one call goes through, and if it succeeds the breaker closes.
`segments.resolver.default.breaker` in the bootstrap file sets it for every `lookup` segment. A segment definition can
override any key of it with its own `breaker` key; a key it leaves out is taken from the bootstrap file.

```yaml
# bootstrap file
segments:
  resolver:
    default:
      breaker: {enabled: true, failures: 5, cooldown: 10s}
```

```yaml
# segments file
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    mode: lookup
    breaker: {failures: 3, cooldown: 30s}
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | bool | `true` | `false` turns the breaker off |
| `failures` | integer | `5` | 1 or more: failed calls in a row that open it |
| `cooldown` | duration | `10s` | how long it stays open before one probe |

When a breaker opens the relay writes a warning, and one information line when it closes. With traces on, the
`segmentLookups` span of a refused lookup has an error status and says the state of the breaker, what opened it
(`timeout` or `store`) and the failed calls in a row. `/info` shows the breaker of each `lookup` segment as it runs,
under `segmentBindings.lookups`.

## Limit on lookup calls

`segments.resolver.default.concurrency.limit` caps the lookup calls that run at once on one segment connection. It is
off by default (`0` or unset), and there is no setting for one segment.

```yaml
# bootstrap file
segments:
  resolver:
    default:
      concurrency: {limit: 64}
```

A call over the limit does not wait and is not sent to the store: its lookups are answered by the `onError` of their
segment, and the answer says `STORE_ERROR`. Lookups that join a call that is already running do not count, lookups
that an open breaker refuses take no place, and a refusal does not count against the breaker. The relay writes one
warning when it starts to refuse, and one information line at the first call it lets through 10 seconds or more after
the last refusal.

A refusal of the limit is not an error of the store. In the metrics it is
`semaphore_segment_unknown_total{reason="concurrency_limit"}` (not `reason="store"`), and it also counts in
`semaphore_segment_lookups_total{result="short_circuited"}`. The span of the refused lookup has the attributes
`semaphore.segment.concurrency.limit` and `semaphore.segment.concurrency.connection`.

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
  `atomic: false` the relay never sends `MULTI`. The relay tries the transaction again on the same schedule
  as the metadata (one minute, doubling to 15 minutes, one lookup command in `MULTI`/`EXEC`), logs one line when it
  works, and goes back to it with no restart. The state shows in the status of the provider (`Transaction`,
  `MetadataDenied`).
- A cached answer lives for the `lru` time: `ttl` for a member and `negativeTtl` for a non-member, for both layouts. A
  change that was announced with a raised version reaches the relay sooner, see
  [How changes are picked up](#how-changes-are-picked-up). Without any version, a change in place is seen at the latest
  after that time.
- With `type: valkey` or `type: dynamodb`, a `set` segment whose members all fit in `maxEntries` is held in memory whole: the relay reads it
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
| `lookupTimeout` | connection | duration | `100ms` | Bounds one lookup of one evaluation, on `redis` and `valkey` as on DynamoDB. A store that never answers ends the lookup at this bound: the lookup is unknown and the `onError` of the rule applies |
| `keyPrefix` | connection | string | `semaphore:segment:` | Prefix of default keys. No `{` or `}` |
| `waitForStores` | `segments` | bool | `true` | `/readyz` waits for the first connection to each store |

Other connection keys are in [bootstrap config](../relay-proxy/bootstrap-config.md).

## What was tested on Valkey and Redis

Tested against real servers in containers:

- The relay on Valkey and on Redis: a single node, a Sentinel set (with a failover of the master), and a TLS endpoint
  (a right and a wrong CA).
- The relay on a Valkey Cluster of three primaries in one container (with the Valkey client and with the Redis client).
- The writer ([SDK](segments-sdk.md)) on a single Valkey node, a single Redis node and that Valkey Cluster.

Not tested on real infrastructure:

- ElastiCache Global Datastore. Point the writer at the primary region (a replica refuses writes with `ErrReadOnly`);
  the relay sends only read commands, but this was not run on a real datastore.
- A cluster with replicas (a stub server that speaks the protocol covers only that reads do not go to a replica).
- The writer and the `semaphore-cli segment` commands over TLS or Sentinel.

Try these in a test environment before you rely on them.

## In-process providers

In-process providers evaluate flags locally from `POST /v1/flag/configuration`, without calling the segment store.

- **Snapshot segments:** eligible snapshots are written into the flag's rules for keyed flag sets within the size bounds.
  - Refreshes that change members rebuild the flag set, change the configuration ETag, and send a WebSocket notice.
  - Before the first pull, the flag is refused rather than served with an empty segment.
  - If the store fails after a pull, the last held members stay in place.
  - With `server.inProcessEvaluation` on, `/readyz` waits for needed snapshot pulls up to `startTimeout`, even when `segments.waitForStores` is `false`.
  - A snapshot is refused instead of inlined when `onError` is not `notMember`, `segments.resolver.default.normalize` is `trimLower`, or a member exceeds `segments.resolver.maxIdBytes`.
  - Segments over a bound, ineligible member spellings, nested attribute tests, JSON Logic rules, and public flag sets are also refused.
- **Lookup segments:** never inlined; their members stay in the store.
  - Flags that use a `lookup` segment are served disabled with `metadata.semaphore_in_process_refused` naming remote evaluation.
  - Other flags in the same flag set remain served.
  - Evaluate `lookup` flags over OFREP or another remote endpoint.
- **Privacy:** every holder of a flag set's API key receives the members of every inlined `snapshot` segment.
  - Keep the key as private as the segment data, or leave `server.inProcessEvaluation` off.

See [endpoints](../relay-proxy/endpoints.md#in-process-providers) for the configuration bounds, refusal reasons, and full compatibility table.

## Limits

- A definition whose connection is missing or cannot serve segments is rejected alone. The other segments and the flags
  still load. The segment answers "not a member".
- The user needs read access only: `SMISMEMBER`/`EXISTS`/`SCARD`/`SSCAN`/`GET`, `HMGET` (Valkey: the SDK metadata that snapshot and cached lookup segments follow) and `MULTI`/`EXEC` (Redis, Valkey; with `atomic: false` no `MULTI`/`EXEC`) or `find` (MongoDB), or `BatchGetItem` and `Query` (DynamoDB).

- With Valkey or Redis, the check of the segment store at the start samples keys: it reads one key for each namespace
  (the key of a set up to its hash tag, or the prefix of the member keys), and at most 16 namespaces.
  - Why: a wrong-type key in a namespace that the check did not sample is not found at the start.
- When a probed key holds a
  value of another type (a string where the segment is a set, or the reverse), the check fails with the text
  `the segment store check: valkey segment: init failed: the key holds a value of another type: valkey segment: store
  returned an error` (`redis segment` for a Redis connection). The text never names the key or its value. The segment is
  not served until you fix the key. Delete the key or rename it, then write the segment again with the
  [writer](segments-sdk.md) or the [segment command](../tooling/segment.md).

Next: [segment command](../tooling/segment.md) to load members.
