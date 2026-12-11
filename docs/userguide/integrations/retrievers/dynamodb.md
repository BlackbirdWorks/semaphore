# DynamoDB

Reads flags from one DynamoDB table: one item for each flag, and a flag file is the items of one partition.

The same table can also hold [dynamic segments](../../configure-flags/segments-dynamic.md#dynamodb), under their own
partition keys (`s1#...`); the flag source never reads them.

## Example

```yaml
version: 2
connections:
  dynamo:
    type: dynamodb
    region: eu-west-1
flags:
  sources:
    - {connection: dynamo, key: checkout.json}
```

`key: checkout.json` reads the flag file `checkout`: the items with `pk = v1#checkout` in the table of the connection
(`table`, default `semaphore_flags`). A flag file works in `flags.sources`, or as a flag file of a flag set file, but not
in `flagSets.sources`. It cannot be listed: a `prefix` is refused.

## What the table holds

A table with the string keys `pk` (partition) and `sk` (sort), and the index `changed` (partition `pk`, sort `upd`, a
number, projection keys only):

```shell
aws dynamodb create-table --region eu-west-1 --table-name semaphore_flags \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S AttributeName=upd,AttributeType=N \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE --billing-mode PAY_PER_REQUEST \
  --global-secondary-indexes 'IndexName=changed,KeySchema=[{AttributeName=pk,KeyType=HASH},{AttributeName=upd,KeyType=RANGE}],Projection={ProjectionType=KEYS_ONLY}'

aws dynamodb put-item --region eu-west-1 --table-name semaphore_flags --item '{
  "pk": {"S": "v1#checkout"}, "sk": {"S": "flag#new-checkout"}, "flag": {"S": "new-checkout"},
  "upd": {"N": "1767225600000"},
  "def": {"M": {"variations": {"M": {"enabled": {"BOOL": true}, "disabled": {"BOOL": false}}},
                "defaultRule": {"M": {"variation": {"S": "enabled"}}}}}
}'
```

`flag` is the name and `def` the definition. `upd` is the update time in Unix milliseconds (UTC); the writer sets it on
every write and it only grows. A delete is a tombstone: the same keys with `del` = true, a new `upd`, no `def`, and
`ttl` and `exp` (seconds, the same number in both) some days ahead. Turn on TTL for one of them on the table (`ttl` for a
table of flags, `exp` for a table shared with usage counters), or tombstones stay for ever. `del`
must be the boolean `true`: any other value leaves the item live. An item with a binary attribute (`B`, `BS`) cannot
be read: the flag keeps the definition the relay holds, and a warning is logged.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `dynamodb` |
| `region` | string | required | The AWS region of the table |
| `table` | string | `semaphore_flags` | The table that holds the flag files |
| `endpoint` | string | AWS | An `http` or `https` URL, for an emulator or a VPC endpoint |
| `credentials.type` | string | `chain` | `chain`, `static`, `assumeRole` or `webIdentity` |
| `caBundleFile` | string | system roots | A PEM file of extra certificate authorities |
| `timeouts.connect` | duration | `10s` | Time to open a connection |
| `timeouts.request` | duration | `30s` | Time for one `Query` page or `BatchGetItem` |
| `retry.maxAttempts` | integer | `3` | 1 to 20 |
| `retry.maxBackoff` | duration | `20s` | Longest wait between tries |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Credentials and permissions

The default `chain` uses the environment of the relay. The relay only reads, and needs `Query` on the table and on its index `changed`, and `BatchGetItem` on the table:

```json
{
  "Effect": "Allow",
  "Action": ["dynamodb:Query", "dynamodb:BatchGetItem"],
  "Resource": [
    "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_flags",
    "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_flags/index/changed"
  ]
}
```

## How changes are picked up

The first read of a file, and again every 10 minutes and every hour, is a `Query` of the whole partition. Every other
poll asks the index `changed` for the items updated in the last 2 minutes before the newest update seen, and reads
those items from the table. A removal without a tombstone is found at the next full read. It does not use DynamoDB
Streams.

An item the relay already holds is read again at every poll for about 2 minutes after its `upd`, so a rewrite with
the same `upd` and a higher `rev` (also a live item written over a tombstone) is served at the next poll. After that
a quiet poll is one `Query` and no read of the table.

## Limits

- DynamoDB limits an item to 400 KB, so one flag definition cannot be larger.
- A rewrite with the same `upd` of an item older than about 2 minutes is seen only at the next full read (at most 10
  minutes). Give every write a newer `upd` or `rev` and write it within 2 minutes of the first.
- A table that does not exist keeps the flags it served.
- The old layout (one item for each flag, key `flag`, read with `Scan`) is not read any more.

Next: [Flag file format](../../configure-flags/create-flags.md).

## One table for flags, segments and usage

One table can hold the flag source, the [dynamic segments](../../configure-flags/segments-dynamic.md) and the
[usage counters](../exporters/dynamodb.md) of a relay. The key prefixes keep them apart:

| Data | Partition key starts with | Index it needs |
|---|---|---|
| Flags | `v1#` | `changed` (`pk`, `upd`) |
| Segments | `s1#` | `members_idx` (`seg`, `mid`) for the writer |
| Usage counts | `u1#`, `u3#`, `u4#` | `last-index` (`gpk`, `gsk`) |

- Make all three indexes and the attributes they name (`upd` is a number, the others strings). Name the same table in the
  connection and in the `tableName` of the usage exporter.
- Reads and writes of the three share the capacity of the table (or its on-demand limits): size it for the sum.
- Turn on the time to live on `exp`: the usage items and the flag tombstones expire with it.
  - A table has one time to live attribute. Write tombstones with both `ttl` and `exp` set to the same time: a table
    with the time to live on `ttl` keeps working, and a shared one uses `exp`. A tombstone written with `ttl` only is
    not removed by DynamoDB in a table with the time to live on `exp`: delete old ones yourself.
- To split the rights, give each role the actions it needs on the keys it uses, with the condition key
  `dynamodb:LeadingKeys` (for example `v1#*` for the flag reader). The relay's own roles need all three prefixes.
- Verified: the relay served a flag whose rule uses a lookup segment, counted its use, folded the closed hour and read
  the counts from the aggregate, all on one table of an emulator. The IAM condition was not tried against AWS.
