# DynamoDB

Counts the use of each flag in a DynamoDB table: a count for each flag and hour, for each flag and day, and the time of
the last use. The table is yours: the relay writes to it and does not create it. Reading is not available yet for
DynamoDB: the usage routes and the [Go package](../../tracking/reading-usage.md) do not read this kind back.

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

`eventType: usage` is required. The connection takes the options of the [DynamoDB flag source](../retrievers/dynamodb.md)
(region, endpoint, credentials, retries, `timeouts.request`).

## Create the table

One table, with the key `pk` and `sk`, an index `last-index` on `gpk` and `gsk`, and the time to live on `exp`. Run this
once, with the table name of the entry:

```sh
aws dynamodb create-table --region eu-west-1 --table-name semaphore_usage --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
    AttributeName=gpk,AttributeType=S AttributeName=gsk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --global-secondary-indexes 'IndexName=last-index,KeySchema=[{AttributeName=gpk,KeyType=HASH},{AttributeName=gsk,KeyType=RANGE}],Projection={ProjectionType=ALL}'
aws dynamodb update-time-to-live --region eu-west-1 --table-name semaphore_usage \
  --time-to-live-specification Enabled=true,AttributeName=exp
```

Without the table every flush fails with a fixed message (the relay logs it once, when it starts and when it ends).
Without the time to live the items never expire.

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay makes one `UpdateItem` for each flag in each hour,
each day and for its last use, up to 16 at a time. All times are UTC. An item of a count is one flag in one hour or day:

```json
{"pk": "u1#h#2026-06-15T12#default", "sk": "checkout", "n": 42, "exp": 1782133200}
```

`pk` is `u1#h#<hour>#<flag set>` (`u1#d#<day>#<flag set>` for a day), `sk` the flag key, `n` the count, and `exp` the
expiry in unix seconds. In the flag set name `#` is written `%23` and `%` is `%25`. The count is added on the server
(`ADD`), so replicas that write the same item lose nothing. An item of a last use is `pk = u1#last#<flag set>`,
`sk` the flag key, `at` the unix seconds of the last use, `exp` the flush time plus `lastUsedRetention` (with `0` the
attribute is removed and the item never expires), and `gpk` and `gsk` for the index: `gsk` is `at` with 20 digits, `#`
and the flag key. A last use only moves forward, and its attributes change together in one conditional update.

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

Both bucket switches cannot be `false`. `timeouts.request` of the connection bounds one whole flush (30 seconds by
default). See also the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and cost

The identity needs `dynamodb:UpdateItem` on the table. A flush writes one item for each flag in each hour, each day and
for its last use, so with both bucket kinds on it costs three writes for each flag used in the window. A short
`flushInterval` raises the cost.

## Limits

- Counts are at least once. `ADD` is not repeat-safe. An item that failed (throttling, a network error) is sent again
  once in the same flush, alone; an item that was applied is not sent again by the flush. When an item still fails, or
  the flush ends at its timeout, the flush fails and is sent again whole, so the items that were applied in it are
  counted twice. An item that was applied but whose answer was lost is counted twice too. The last uses do not change.
- An item that DynamoDB refuses for good (`ValidationException`, for example a count that is no number) is dropped, not
  repeated: the relay logs the number and the code, never a key. When every item of a flush is refused, the flush fails.
- A flag key that is empty, over 1003 bytes or not valid UTF-8, and a flag set over 1024 bytes or not valid UTF-8, is
  left out (logged once). The 1003 bytes keep the sort key of the index within the 1024 of DynamoDB.
- DynamoDB removes expired items up to 48 hours late. An error shows only its code, such as
  `ProvisionedThroughputExceededException`, never the table, a key or an address.
- Tested against the gopherstack emulator in a container, not against AWS itself. The calls have client spans without
  the table name or a key.

Next: [Notifiers](../notifiers/README.md).
