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
each day and for its last use, up to 16 at a time. All times are UTC. An item of a count is one flag in one hour or day:

```json
{"pk": "u1#h#2026-06-15T12#default", "sk": "checkout", "n": 42, "exp": 1782133200}
```

`pk` is `u1#h#<hour>#<flag set>` (`u1#d#<day>#<flag set>` for a day), `sk` the flag key, `n` the count, and `exp` the expiry in unix seconds. In the
flag set name `#` is `%23` and `%` is `%25`. The count is added on the server (`ADD`), so replicas that write the same item lose nothing. An item of a
last use is `pk = u1#last#<flag set>`, `sk` the flag key, `at` the unix seconds of the last use, `exp` the flush time plus `lastUsedRetention` (with
`0` the attribute is removed and the item never expires), and `gpk` and `gsk` for the index: `gsk` is `at` with 20 digits, `#` and the flag key. A
last use only moves forward, and its attributes change together in one conditional update.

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

Cost: a counter is one write unit (under 1 KB), a last use two or three (it writes the index): about four to five for each flag in each flush.

## Limits

- Counts are at least once: one is never lost, but it is added more than once when (1) a call was applied, its answer
  lost, and the flush sends the item again (the flush then succeeds), (2) the AWS client repeats a call after a
  timeout or network error (standard retry, 3 attempts unless the connection sets `retry.maxAttempts`), or (3) a flush
  that failed is sent again whole, so the items applied in it count twice. Last uses are not affected.
- An item that DynamoDB refuses for good (`ValidationException`, `ItemCollectionSizeLimitExceededException`) is dropped,
  not repeated: the relay logs the number and the code, never a key. When every item of a flush is refused, it fails.
- Any other error (throttling, `AccessDeniedException`, an unknown code) is repeated once, then fails the flush. While
  a permission is missing for only some items, the items that succeed are counted again on every repeat.
- A flag key that is empty, over 1003 bytes or not valid UTF-8 is left out (logged once); so is a flag set over 1024
  bytes, not valid UTF-8, or over 2048 bytes once escaped (`#` and `%` take three bytes each).
- DynamoDB removes expired items up to 48 hours late; reads leave them out at once, by the clock of the relay. The newest
  write sets `exp`: relays that share a table must agree on retentions and clocks.
- Reads of counts and named last uses are strongly consistent (twice the read cost). The unused list reads the index, which is
  only eventually consistent: a flag used a moment ago can still show its older last use. A page that needs over 1,000 queries fails.
- Errors show only a code, never the table, a key or an address. Tested against the gopherstack emulator, not AWS itself.

Next: [Notifiers](../notifiers/README.md).
