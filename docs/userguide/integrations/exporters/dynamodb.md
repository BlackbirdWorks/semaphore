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

At the end of each window (`flushInterval`, default `60s`) the relay makes one `UpdateItem` for each flag in each hour,
each day and for its last use, up to 16 at a time. All times are UTC. An item of a count is one flag in one hour or day
for one relay instance (a "writer"):

```json
{"pk": "u2#h#2026-06-15T12#default", "sk": "checkout#9f2c41d07a3b5e68c1d0f4a2b7e91c35", "n": 42, "exp": 1782133200}
```

- `pk` is `u2#h#<hour>#<flag set>` (`u2#d#<day>#<flag set>` for a day). In the flag set name `#` is `%23` and `%` is `%25`.
- `sk` is the flag key, `#`, and 32 hex characters: the writer. 24 are random (made when the relay starts exporting), 8 are a counter.
- `n` is the total of that writer so far in the bucket (not an increment), `exp` the expiry in unix seconds.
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
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after a flush a last use stays; `0` never removes it |

Both bucket switches cannot be `false`. `timeouts.request` of the connection bounds a flush and each read (30 seconds by default); the relay also cuts a flush after the longest of `flushInterval`, `30s` and `retry.maxElapsed`. See also the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

Writing needs `dynamodb:UpdateItem`; reading needs `dynamodb:Query` and `dynamodb:BatchGetItem` on the table, `dynamodb:Query` on its index:

```json
{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["dynamodb:UpdateItem", "dynamodb:Query", "dynamodb:BatchGetItem"],
    "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_usage"},
  {"Effect": "Allow", "Action": "dynamodb:Query",
    "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_usage/index/last-index"}]}
```

Cost: a counter is one write unit (an item is about 120 bytes), a last use two or three (it writes the index): about four to five for each flag in each flush. See also [Global tables](#global-tables).

## Limits

- A relay writes its running total, never an increment, so a call that is repeated (a lost answer, an AWS client retry,
  a flush that is sent again whole) counts nothing twice. When the relay's queue drops the records of a flush that
  failed after some of its writes landed, the next flush keeps what landed. Two rare cases can count a record twice
  or hold a write back until the replicas meet: the queue drops only the first records of a failed flush, or a failed flush is
  followed by a drop while the next write goes to another replica of a global table that does not hold the first one yet.
- An item that DynamoDB refuses for good (`ValidationException`, `ItemCollectionSizeLimitExceededException`) is dropped,
  not repeated: the relay logs the number and the code, never a key. When every item of a flush is refused, it fails.
- Any other error (throttling, `AccessDeniedException`, an unknown code) is repeated once, then fails the flush. While
  a permission is missing for only some items, the items that succeed are counted again on every repeat.
- A flag key that is empty, over 991 bytes or not valid UTF-8 is left out of the write (one warning when it starts and one when it stops, with the number of flags, never a name; the reads answer such a flag as unused with no count); so is a flag set over 1024
  bytes, not valid UTF-8, or over 2048 bytes once escaped (`#` and `%` take three bytes each).
- DynamoDB removes expired items up to 48 hours late; reads leave them out at once, by the clock of the relay. The newest
  write sets `exp`: relays that share a table must agree on retentions and clocks.
- Reads of counts and named last uses are strongly consistent (twice the read cost). The unused list reads the index, which is
  only eventually consistent: a flag used a moment ago can still show its older last use. A page that needs over 1,000 queries fails.
- Errors show only a code, never the table, a key or an address. Tested against the gopherstack emulator and a model of a global table, not AWS itself.

## Global tables

The exporter is safe on a DynamoDB global table, with the default (eventually consistent) mode, behind any routing:
one endpoint name that reaches different replicas, or relays in several regions.

- Why: on a global table each replica takes writes, and a conflict keeps the later write of the whole item. A count that every
  relay adds to would lose increments. Here every relay instance has its own items and writes its total, so two replicas never write the same item.
- Counts converge within the replication lag. A reader sees the totals that its replica has so far:
  a count can be a little low during the lag and is never too high.
- Several flushes of one relay may go to different replicas: the totals only grow, so the later one wins in every replica.
- A restarted relay is a new writer. Its old items stay and are summed.
- Expiry: AWS replicates the deletes of the time to live to the other replicas of a version 2019.11.21 global table (the
  delete in the region where it expires uses no write unit, the replicated deletes use replicated write units). Enable
  the time to live on `exp` on the table and check it on each replica. Source: the DynamoDB developer guide, "Using time to live (TTL) in DynamoDB".
- Last use: one shared item for each flag; the later write wins, not the later time. Across regions the value can be off by
  one flush interval plus the replication lag. Use it for "unused for days", not for exact times.
- Old data stays readable: `u1` items from earlier versions are summed with the new ones, and old and new relays can run at the same time.
- Flags of 992 to 1003 bytes were stored before and are not now (the writer part is added to the key): they are left out of the write and logged, see Limits.

What it costs (flush every minute, flags used in every flush, items of about 120 bytes):

| | 10,000 flags, 50 relays | 10,000 flags, 500 relays |
|---|---|---|
| writes per relay and flush (hour, day, last use) | 30,000 | 30,000 |
| writes per hour, whole fleet | 90 million | 900 million |
| items in one hourly bucket (60 / 600 MB) | 500,000 | 5 million |
| items in one daily bucket, 1 / 5 deployments a day | 1 / 3 million | 10 / 30 million |
| one flag, one hour: requests, read units (strong) | 1, 2 | 1, 15 |
| one flag, 30 daily buckets (1 deployment a day) | 30 requests, 90 units | 30 requests, 900 units |
| whole flag set, one hour | 58 pages, 14,600 units | 573 pages, 146,000 units |
| whole flag set, one day (1 deployment) | 115 pages, 29,300 units | 1,145 pages, 293,000 units |

- The write count and size per item are the same as before: one write for each flag, bucket kind and flush, each under 1 KB (one write unit).
- A deployment replaces every relay, so a daily bucket holds `relays x (deployments + 1)` writers.
- Reads of a single flag stay cheap. Reading a whole flag set for a period costs the number of flags times the number of
  writers: for big fleets prefer named flags. A stored roll-up for whole-set reads is planned.

Next: [Notifiers](../notifiers/README.md).
