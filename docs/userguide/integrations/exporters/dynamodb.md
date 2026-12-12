# DynamoDB

Counts the use of each flag in a DynamoDB table: a count for each flag and hour and day, and the time of the last use.
The table is yours: the relay does not create it. The usage routes and the [Go package](../../tracking/reading-usage.md) read it back.

## Example

```yaml
version: 2
connections:
  usage-db:
    type: dynamodb
    region: eu-west-1
exporters:
  usage:
    kind: dynamodb
    connection: usage-db
    eventType: usage
    tableName: semaphore_usage
```

`eventType: usage` is required. The connection takes the [DynamoDB flag source](../retrievers/dynamodb.md) options.

## Create the table

One table: key `pk` and `sk`, index `last-index` on `gpk` and `gsk`, time to live on `exp`. Run once, with your table:

```sh
aws dynamodb create-table --region eu-west-1 --table-name semaphore_usage --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
    AttributeName=gpk,AttributeType=S AttributeName=gsk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --global-secondary-indexes 'IndexName=last-index,KeySchema=[{AttributeName=gpk,KeyType=HASH},{AttributeName=gsk,KeyType=RANGE}],Projection={ProjectionType=ALL}'
aws dynamodb update-time-to-live --region eu-west-1 --table-name semaphore_usage \
  --time-to-live-specification Enabled=true,AttributeName=exp
```

Without the table every flush fails with a fixed message. Without the time to live nothing expires.

## What arrives

The relay counts in memory. At the end of each window (`flushInterval`, default `60s`) it writes the items that changed,
up to 16 `UpdateItem` calls at a time, and the last use of each flag (see Limits for how often). All times are UTC.
An item of counts is the totals of one relay instance (a "writer") for the flags of one shard in one hour or day,
packed in one map:

```json
{"pk": "u3#h#2026-06-15T12#default#2c", "sk": "9f2c41d07a3b5e68c1d0f4a2b7e91c35", "c": {"checkout": 42, "new-ui": 7}, "v": 3, "exp": 1782133200}
```

- `pk` is `u3#h#<hour>#<flag set>#<shard>` (`u3#d#<day>#<flag set>#<shard>` for a day). In the flag set name `#` is `%23`
  and `%` is `%25`. The shard is two hex characters, a stable hash of the flag key (FNV-1a, modulo 256): the counters of
  one bucket are spread over 256 partition keys, which also removes one hot partition key.
- `sk` is the writer: 32 hex characters. 24 are random (made when the relay starts exporting), 8 are a counter. A writer
  whose totals in one shard would pass 300 KB writes the later flags to further items, `<writer>#1`, `<writer>#2`.
- `c` maps each flag key to the total of that writer so far in the bucket (not an increment), `v` is the version of the
  item (it grows with each write that changes it), `exp` the expiry in unix seconds.
- Only the flags used since the last flush change an item, but a changed item is rewritten whole: DynamoDB bills a write by
  the size of the item (one unit for each 1 KB), so one item with many counters costs far less than one item for each flag.
- The readers add the totals of all writers. Items of earlier versions (`u1#...`, one shared item per flag, written with `ADD`)
  are still read until they expire.
- A last use is `pk = u1#last#<flag set>`, `sk` the flag key, `at` the unix seconds of the last use, `exp` the flush
  time plus `lastUsedRetention` (with `0` the attribute is removed and the item never expires), and `gpk` and `gsk`
  for the index: `gsk` is `at` with 20 digits, `#` and the flag key. A last use only moves forward, and its attributes
  change together in one conditional update.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind`, `eventType` | string | required | `dynamodb`, and `usage` |
| `connection` | string | required | A `dynamodb` connection |
| `tableName` | string | `semaphore_usage` | The table: 3 to 255 letters, digits, `_`, `-` and `.` |
| `hourlyBuckets`, `dailyBuckets` | boolean | `true` | `false` turns the hourly or daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `rollUp` | boolean | `true` | `false` turns off the roll-up of closed buckets by this relay (see [Roll-up](#roll-up)) |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after a flush a last use stays; `0` never removes it |

Both bucket switches cannot be `false`. `timeouts.request` of the connection bounds a flush and each read (30 seconds by default); the relay also cuts a flush after the longest of `flushInterval`, `30s` and `retry.maxElapsed`. See also the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

Writing needs `dynamodb:UpdateItem`; reading needs `dynamodb:Query` and `dynamodb:BatchGetItem` on the table, `dynamodb:Query` on its index; the roll-up (on by default) also needs `dynamodb:BatchWriteItem`. These are the calls the code makes, nothing else:

```json
{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["dynamodb:UpdateItem", "dynamodb:BatchWriteItem", "dynamodb:Query", "dynamodb:BatchGetItem"],
    "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_usage"},
  {"Effect": "Allow", "Action": "dynamodb:Query",
    "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_usage/index/last-index"}]}
```

Cost: an item of counts is about 1.2 KB for 10,000 flags of 24 bytes (39 flags in a shard), so 2 write units. A last use is
two or three (the item and the index, which changes its key at every update), and is written at most once in 10 minutes for
each flag. See also [Global tables](#global-tables).

## Limits

How a count gets to the table:

- The relay takes every record into its running totals first, then writes each item that changed (`SET` of the whole map,
  never an increment). A write that fails stays marked and is written again with the totals it has then, so a
  lost answer, a client retry or an outage counts nothing twice and loses nothing that the relay still holds.
- A relay that gets no new records still retries what failed, and makes the seals that are due, once a minute (a small
  background loop that the first flush starts and a clean stop ends); it makes no call when there is nothing to write.
- The exported events metric counts the records that the relay took into its totals, not the writes that DynamoDB took.
- A flush that could not write some keys is not an error for the queue: the records are counted already, so the relay
  never sends them again. It logs the number of failed writes (never a key) once for each flush.
- A record that comes more than one hour after its bucket ended goes to a late item, one for each bucket, kind and shard
  while the relay holds it (until an hour after its last record). A stream of late records rewrites that one item.
- One hour after a bucket ends, the relay writes each of its items once more and forgets it. That write also
  corrects a total that a delayed older request left on another replica, or that a replica with a clock that runs ahead
  kept. A late item gets the same write after an hour without a record. A request that is delayed until after that write
  is not corrected.
- A relay that stops cleanly writes what is left. If the table is down then, it logs how many writes it could not make.
- A crash or a kill loses the counts that were not written yet, as any in-memory buffer does: at most one flush interval
  of counts, or everything since the last successful write while the table is down.
- While the table is down the relay keeps one number for each flag and bucket (about 100 bytes). Items that stay unwritten
  for over 24 hours after their bucket ended are dropped and logged with the number.

What it does not know:

- The condition of a write is `attribute_not_exists(v) OR v <= :v`. A write that it refuses is taken as done: a newer
  version of the same writer's item is stored (a request that arrived late). The relay never reads an item back, so an item
  whose `v` was damaged (not a number) is refused too and counts as written.
- A request that is delayed past the replication lag can reach another replica after a newer version and take its place until
  the next write of that item, or the seal an hour after the bucket ended.
  - In that replica a reader can see a smaller value until then.
  - The bound is the end of the bucket plus one hour plus one minute (the retry interval): about 2 hours for an hour
    bucket and about 25 hours for a day bucket.

Errors and refusals:

- An item that DynamoDB refuses for good (`ValidationException`, `ItemCollectionSizeLimitExceededException`) is dropped,
  not repeated: the relay logs the number and the code once, never a key, and counts it in its stats.
  - What the item stored before stays stored. The counts that were not stored when it was refused are lost.
  - The counts of its flags that come after go to a new item, so the total that readers sum stays right.
  - A flush in which every item is refused is no error either: the records are counted already.
- Any other error (throttling, `AccessDeniedException`, an unknown code, a missing table) leaves the keys marked. The next
  flush tries them again, once each.
- The last use of a flag is written the first time the relay sees the flag, then at most once in 10 minutes, and when the
  relay stops. It can be late by up to 10 minutes plus one flush interval plus the replication lag.
- A flag key that is empty, over 1003 bytes or not valid UTF-8 is left out of the write (one warning when it starts and one when it stops, with the number of flags, never a name; the reads answer such a flag as unused with no count); so is a flag set over 1024
  bytes, not valid UTF-8, or over 2048 bytes once escaped (`#` and `%` take three bytes each). The key of a flag is no longer part
  of the key of a counter, so counters hold every flag that a last use can hold.
- DynamoDB removes expired items up to 48 hours late; reads leave them out at once, by the clock of the relay. The newest
  write sets `exp`: relays that share a table must agree on retentions and clocks.
- Reads of counts and named last uses are strongly consistent (twice the read cost). The unused list reads the index, which is
  only eventually consistent: a flag used a moment ago can still show its older last use. A page that needs over 1,000 queries fails.
- Errors show only a code, never the table, a key or an address. Tested against the gopherstack emulator and a model of a global table, not AWS itself.

## Global tables

The exporter is safe on a DynamoDB global table, with the default (eventually consistent) mode, behind any routing:
one endpoint name that reaches different replicas, or relays in several regions.

- Why: on a global table each replica takes writes, and a conflict keeps the later write of the whole item. A count that every
  relay adds to would lose increments. Here every relay instance has its own items and writes its totals, so two replicas never write the same item.
- Counts converge within the replication lag. A reader sees the totals that its replica has so far:
  a count can be a little low during the lag and is never too high.
- Several flushes of one relay may go to different replicas: the totals only grow and each write carries the whole item, so the later one wins in every replica.
- A restarted relay is a new writer. Its old items stay and are summed.
- Expiry: AWS replicates the deletes of the time to live to the other replicas of a version 2019.11.21 global table (the
  delete in the region where it expires uses no write unit, the replicated deletes use replicated write units). Enable
  the time to live on `exp` on the table and check it on each replica. Source: the DynamoDB developer guide, "Using time to live (TTL) in DynamoDB".
- Last use: one shared item for each flag; the later write wins, not the later time. It is written at most once in 10 minutes
  for each flag and relay, so across regions it can be off by 10 minutes plus one flush interval plus the replication lag.
  Use it for "unused for days", not for exact times.
- Old data stays readable: `u1` items from earlier versions are summed with the new ones. A relay of an earlier version reads only
  `u1` items, so it does not see the counts that upgraded relays write (`u3`). Upgrade every relay that serves usage reads before
  you rely on the numbers it reports, or send usage reads only to upgraded relays once the first one writes.
What it costs without the roll-up (before a bucket is folded, or when every relay has `rollUp: false`). Requests and units are different things: a request is one call, a write unit is 1 KB of an item (rounded up for each
item), a read unit is 4 KB of what a query reads. These are worst cases: 10,000 flags with 24 byte keys, every flag used on
every relay in every flush (`flushInterval` 60 s). Only the flags used since the last flush change an item, so a real fleet
pays less. The sizes are counted with the DynamoDB size rules (names plus values) for the items this exporter writes, not
measured on AWS. An item of counts holds about 39 flags and is about 1.2 KB (2 write units); a last use costs 2 units (the
item and the index) and is written once in 10 minutes for each flag, so a tenth of them in each flush.

Writes, for one relay and one flush:

| | this layout | one item for each flag (before) |
|---|---|---|
| write requests | 1,512 (256 hourly + 256 daily + 1,000 last uses) | 30,000 |
| write units | 2,864 (432 + 432 + 2,000) | 40,000 |

Writes, whole fleet:

| | 50 relays | 500 relays |
|---|---|---|
| write requests per hour | 4.5 million (before: 90 million) | 45 million (900 million) |
| write units per hour | 8.6 million (before: 120 million) | 86 million (1.2 billion) |
| write units per second | 2,400 (33,300) | 23,900 (333,000) |
| write units per second on one partition key of the hourly bucket | 1.7 (8,300) | 16.7 (83,000) |

Reads of 10,000 flags (strongly consistent; eventually consistent costs half), one item for each writer in a bucket:

| | 50 relays | 500 relays |
|---|---|---|
| one flag, one hour | 1 request, 15 units | 1 request, 148 units |
| one flag, 30 daily buckets, 1 deployment a day | 30 requests, 900 units | 60 pages, 8,900 units |
| one flag, 30 daily buckets, 5 deployments a day | 30 requests, 2,700 units | 120 pages, 26,700 units |
| whole flag set, one hour | 257 requests, 3,840 units (15.5 MB) | 257 requests, 37,900 units (155 MB) |
| whole flag set, one day (1 deployment) | 257 requests, 7,700 units | 512 pages, 76,000 units |
| the same reads before: one flag, 30 days; whole set, one hour | 1 request, 30 units; 1 request, 171 units | the same |

- A named read of one flag costs more units than before (it reads one item for each writer), and a whole-set read costs
  257 requests (one for each shard and one for the items of earlier versions) and many more units, until the [roll-up](#roll-up) has folded the closed bucket into one item
  for each shard. Prefer named flags for dashboards.
- A whole-set read over a long window is many calls: a week of hourly buckets is about 43,000. Use daily buckets for
  long windows (the roll-up folds them too). A read ends at the request timeout of the connection (default 30 seconds) and
  then fails; it never answers with part of the data.
- A named read projects only the entries of the flags it asks for. That cuts the bytes that come back, not the read units:
  DynamoDB bills the size of the items it reads.
- Reads of one flag in one bucket read only the partition of its shard. Named flags of one shard share one query.
- A deployment replaces every relay, so a daily bucket holds `relays x (deployments + 1)` writers.
- Each replica of a global table also pays for the replicated writes.

A small flag set (200 flags, 130 of the 256 shards hold one) costs less to write, and the same to read for one flag. A
query bills the size of what it reads, rounded up once for each call, and an empty shard bills the minimum, so a whole-set
read is about one unit for each of the 257 calls:

| | this layout | one item for each flag (before) |
|---|---|---|
| write requests for one relay and flush | 280 | 600 |
| write units for one relay and flush | 300 | 800 |
| one flag, one hour, 50 relays | 1 request, 2 units | 1 request, 1 unit |
| whole flag set, one hour, 50 relays | 257 requests, about 257 units | 1 request, 4 units |

- Flags of 992 to 1003 bytes are now held by counters too: the key of a flag is no longer part of the key of a counter.

Next: [Notifiers](../notifiers/README.md).

## Roll-up

A closed hour or day holds one packed item for each relay and shard, so reading the whole bucket costs a query for each of
the 256 shards. The roll-up folds a closed bucket into one item for each shard (256 of them, about 1 KB each for 10,000 flags), and readers then read that.

- The relays do it by themselves, in a background loop of their own. Nothing to deploy.
  - The loop is separate from the one that writes counts and seals buckets, so a long fold never delays the writes of the relay.
- It goes by the clock, not by what a relay counted: a fleet that was replaced since the buckets were counted still folds them.
  - A round runs every 5 minutes, spread by a random wait so that the relays do not all start together.
  - A round asks for the markers of the hourly and daily buckets that are due and whose due pass this relay has not
    already seen covered (one `BatchGetItem` of up to 100 keys, eventually consistent), and folds each bucket whose marker
    does not cover the pass that is due.
  - A relay remembers, for each bucket of the last three days or so, the highest pass it has seen covered (in a marker it
    read, or by its own fold). It does not ask for that bucket again until a higher pass is due, and never for a bucket
    seen `confirmed`.
  - A marker read that is stale only delays the answer by a round, or costs one claim that finds the bucket folded.
  - The flag sets are the ones this relay has counted in since it started. A flag set that no relay serves after a
    restart is folded by the first relay that counts in it, or by the command line below.
- The fold sums what the packed items hold, takes for each flag the greater of that sum and the number already stored (a sum
  never goes down: packed items expire, and a replica can lag), and writes a shard only when its totals changed. It deletes
  nothing, so a replay or a second region folding the same bucket is harmless except for the limits on a global table below.
- One item is one complete answer for its shard. Why: a global table replicates every item on its own and in any order, so
  an answer spread over many items (one for each flag, and a marker) can arrive in pieces; one item cannot.
- A shard whose totals do not fit one item (300 KB, the size budget of the counts) is cut into parts of one write
  (`<shard>#<n>`); a reader uses it only when it holds every part of that one write (all parts carry the same `gen`, a token of the write).
- A relay takes a claim item (`!c`, kept 10 minutes) before a fold, so that one relay of a region folds while the others
  wait. The claim saves work; it is not a lock.

The passes of a bucket (`end` is the end of the bucket):

| Pass | Due at | What it does |
|---|---|---|
| 1 | `end` + 1 h 20 min (1 h lateness, 5 min seal, 15 min replication) | First fold |
| 2 | `end` + 6 h | Takes in the records that came late |
| 3 (final) | `end` + 24 h 20 min | Last fold of a table that has converged; marks the marker `final` |
| 4 (confirm) | `end` + 25 h 20 min | Folds again although the marker says `final`, writes what differs, marks it `confirmed` |

- A relay makes the highest pass that is due and that the marker (`pass`) does not cover. Only `confirmed` ends the passes.
- Why the confirm pass: two regions that wrote the final pass from different views (a replication backlog) are corrected
  by it, on the converged table.
- Limits on a global table: see [Limits on a global table](#limits-on-a-global-table).
- Timing budget: the seal delay (5 min) and the replication margin (15 min) are the whole room for clock skew between
  relays and for a slow tick of the loop. A relay whose clock is more than that wrong, or that is down for its tick, can
  write a count after the first pass; the next pass takes it in.
- A record that arrives more than 24 hours after its bucket ended is dropped, not written, and counted (`TooLate` in the
  exporter statistics, one per flag and bucket, not per record): the final pass may have run.

A table where every relay has `rollUp: false` pays one more query for each old bucket in a whole-set read (the query of the aggregate partition, which finds nothing, before the packed queries): a reader cannot know the setting of the other writers, so it still looks.

### Limits on a global table

The roll-up assumes that a write of one region reaches the other regions within 15 minutes (`ReplicationMargin`; the
passes also wait 1 hour, `Lateness`, 5 minutes, `SealDelay`, and the confirm pass 1 hour after the final one, `ConfirmDelay`).
Inside that, a read of a count does not go down, with these exceptions:

- Before the first complete shard item of a region the read comes from the packed items, which can hold more than the
  first item (a record written after the fold).
- A late record written less than 15 minutes before a fold (the second bullet below) can make a count go down once.
- A shard with very many flags is stored as several items (parts) that replicate one by one. While the parts of a new fold
  are on their way, the read comes from the packed items; when they have arrived it comes from the fold, which lacks a
  record written after it until the next pass. The count can go down once, and the next pass repairs it.

Outside the 15 minutes:

- A region that is cut off for longer than 15 minutes, and then folds, can write a lower total than another region
  wrote: the later write wins. The lower value stays until the next pass.
- The same happens inside the 15 minutes for a late record written less than 15 minutes before a fold, when two regions
  fold at the same moment: the region that did not get the record yet writes later. Late records are rare (the relays write a
  bucket within about an hour of its end); the total is repaired by the next pass.
- An outage of more than 1 hour that spans the confirm pass can leave a lower value for good, when the packed items have expired by then.
- The total of a flag is the greater of the stored one and the sum of the packed items that are left. A packed item that expires
  while other relays go on counting loses its share. Keep the packed retention above the roll-up horizon of about 49 hours
  (`hourlyRetention`, default 168 h; `dailyRetention`, default 720 h: both already are).

What to do:

- Repair a window while its packed items still exist: `semaphore-cli usage rollup --force --from ... --until ...` (see below).
- Set `rollUp: false` on the relays of a region that is known to be cut off.

What a reader sees. No read looks at the marker: the marker is only the bookkeeping of the relays that fold (which pass
ran, `final`, `confirmed`, and when it was written).

| Time | Named flags | Whole set |
|---|---|---|
| Before the first pass | The packed items of the flag | The packed items of the bucket (258 queries) |
| After it, the shard item is there (and whole) | The number of the flag in the item (zero when the item does not list it) | The numbers of the item |
| After it, the shard item is missing or not whole | The packed items of that flag (one query for its shard) | The packed items of that shard only; the other shards come from their items |

- A shard item that has not reached a region yet costs a few packed reads there, never a wrong number.
- A fold writes an item for every shard when the bucket has any count (an empty shard too, so that a whole-set read asks the
  packed items for no shard); a bucket with no count at all has no shard item, and its reads cost what they did before.
- Two cases remain, and nothing more:
  - Between passes a shard item can miss counts that were written after its fold: up to about 4 h 40 min after the first
    pass, and until the final pass for a record after the second.
  - When a shard gets its first item, a reader that had been reading its packed items can see a number drop by the late
    records written between the read of the fold and that moment, and a flag that only late records counted reads zero. They
    are back at the next pass.
- The common case costs one request for all the flags of a named read over all the buckets (`BatchGetItem`) and one query for each
  bucket of a whole-set read.

Turn it off in an entry (the CLI can then fold for you):

```yaml
exporters:
  usage:
    kind: dynamodb
    connection: usage-db
    eventType: usage
    rollUp: false
```

Upgrading a fleet that writes usage: relays of an older version hold a late count for up to 24 hours after its bucket
ended, counted from when the relay buffered it, not from the end of the bucket. A relay that rolls up closed buckets reads
a bucket as complete after its final pass, so a count that an older relay writes after that is not seen. While older relays
run, keep `rollUp: false` on the new ones (or replace the whole fleet within a day), then turn it on. If the two ran
together, fold the window again with `--force` (below).

The relay then needs these permissions on the table, besides the ones above: `dynamodb:Query`, `dynamodb:BatchGetItem`,
`dynamodb:BatchWriteItem` and `dynamodb:UpdateItem` (the shard items and the marker). Without them a round fails with one log line (not one for each bucket)
and reads stay right on the slower path.

Fold by hand (for a table whose relays have the roll-up off, to catch up old buckets, or after a long replication outage):

```sh
semaphore-cli usage rollup --config relay.yml --connection usage-db --table semaphore_usage \
  --flag-set default --from 2026-06-01 --until 2026-06-08 --kind hour --kind day
```

- It prints counts only. A bucket that is not yet due is reported as waiting, and one the marker covers as done.
- `--force` folds every bucket of the window whatever its marker says, even a confirmed one.

What the marker checks cost: a relay asks for the marker of a bucket only when a pass is due that it has not seen covered,
so for each flag set about 4 to 8 marker keys an hour (4.2 an hour measured on the model over a simulated day), plus the
buckets that no relay has folded yet, which are asked about again each round until one does. That is eventually consistent
reads (half a read unit for each key), a few hundred keys a day for each flag set and relay, not 50 keys every 5 minutes.

A bucket with no counts at all is still visited (once for each pass) and gets a marker only, so the relays do not look at it
again. The visit costs about 259 reads and one write; four passes and 25 buckets a day make about 26,000 read units a day
for a flag set that is idle, in each region that folds it. A flag set that no relay counted in since it started is not
folded by the relays.

Cost for one hourly bucket of 10,000 flags written by 50 relays (the counts of the model of a global table, strongly
consistent reads, a shard item is about 600 bytes, so one write unit):

| Step | Requests | Read units | Write units |
|---|---|---|---|
| Fold, pass 1 | 259 reads, 11 `BatchWriteItem` (257 items), 1 `UpdateItem` | 1,946 | 257 |
| Each later pass (2, 3, 4): every shard is read again | 259 reads, writes only the shards that changed and the marker | about 2,000 | 1 plus the changed shards |
| Whole set, before | 258 queries | 1,946 | |
| Whole set, after | 1 query (257 items) | 40 | |
| One flag, before | 3 requests | 9 | |
| One flag, after | 1 request (1 item) | 1 | |

With the real 1 KB write unit a shard item of 10,000 flags of 24 bytes (about 1.4 KB) takes 2 units: about 500 for the
fold, against 10,001 when every flag had its own item.

The whole-set read is 50 times cheaper in units and 258 times fewer requests, and the gap grows with the number of relays:
the aggregates do not. A fold costs about one whole-set read plus the writes, once for each pass and bucket, not for each reader.
Tested on a model of a global table and, for the calls, on an emulator; not on AWS. CI runs the cost test at a tenth of
the size (every CI job uses the race detector); the figures come from the full-size run:
`go test -count=1 -run TestRollUp_Cost -v ./exporter/dynamodbexporter`.
