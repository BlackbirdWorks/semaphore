# Flags from DynamoDB

The relay can read its flags from one DynamoDB table. Use a connection of type `dynamodb`. The table is a single table
for all flag files: a flag file is the set of the items with one partition key (`v1#<file>`), one item for each flag.
The relay serves the flags the same way as for S3: see [flag sets from your buckets](flag-sources.md). The
[user guide page](../userguide/integrations/retrievers/dynamodb.md) shows how to create the table, write a flag and
delete one; this page holds the rules behind them.

- You change a flag by writing its item with a newer `upd`. No restart.
- The relay does not watch the table: a change reaches it at the next poll, see `flagSets.pollInterval`. DynamoDB
  Streams are not used.
- The first read of a file is a `Query` of the whole partition. Every later poll asks the index `changed` for the
  items updated since the last sync, and reads those items. See [How a poll reads](#how-a-poll-reads).
- A table that did not change is never loaded twice (the ETag is the SHA-256 of the flag file).
- A file cannot be listed here: you name each one with a `key`, `<file>.json`, never a `prefix`.
- A file is a **flag file**, not a flag set file. Name it in the `flags` section of the bootstrap file, or as a flag
  file of a flag set file (`connection:` and `key:`). `flagSets.sources` does not take a `dynamodb` connection.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the table again.

## Example

Make the table, with the index, and put one flag in it, with the AWS CLI:

```shell
aws dynamodb create-table --region eu-west-1 --table-name semaphore_flags \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S AttributeName=upd,AttributeType=N \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE --billing-mode PAY_PER_REQUEST \
  --global-secondary-indexes 'IndexName=changed,KeySchema=[{AttributeName=pk,KeyType=HASH},{AttributeName=upd,KeyType=RANGE}],Projection={ProjectionType=KEYS_ONLY}'

aws dynamodb wait table-exists --region eu-west-1 --table-name semaphore_flags

aws dynamodb put-item --region eu-west-1 --table-name semaphore_flags --item '{
  "pk": {"S": "v1#checkout"}, "sk": {"S": "flag#new-checkout"}, "flag": {"S": "new-checkout"},
  "upd": {"N": "1767225600000"},
  "def": {"M": {"variations": {"M": {"enabled": {"BOOL": true}, "disabled": {"BOOL": false}}},
                "defaultRule": {"M": {"variation": {"S": "enabled"}}}}}
}'
```

The relay:

```yaml
version: 2
connections:
  dynamo:
    type: dynamodb
    region: eu-west-1
    table: semaphore_flags            # the default
    maxRequestsPerSecond: 5           # optional
flags:
  sources:
    - {connection: dynamo, key: checkout.json}     # the items with pk v1#checkout
```

A flag set file can use the file as one of its flag files, with its own API keys:

```yaml
apiKeys: [<your-api-key>]
flags:
  - connection: dynamo
    key: checkout.json
```

## The items

| Attribute | Type | Meaning |
|---|---|---|
| `pk` | string | The partition key: `v1#<file>`, the file is the `key` of the source without `.json` |
| `sk` | string | The sort key: `flag#<flag key>`. The flag key is read from here; `flag` is a copy and is not read |
| `def` | map | The definition of the flag, as in [create flags](../configure-flags/create-flags.md) |
| `upd` | number | The update time in Unix milliseconds (UTC), set by the writer on every write. It is the sort key of the index `changed` |
| `rev` | number, optional | A whole number from 0 to 9223372036854775807, the tie-break of one `upd`. Absent or unreadable counts as 0 |
| `del` | boolean | `true` on a tombstone, the item of a deleted flag. Any other value leaves the item live |
| `ttl`, `exp` | number | Seconds since the epoch: the time to live of a tombstone (the relay reads neither). Write both |

- The version of an item is `upd`, then `rev`. The greater replaces the one the relay holds. At one version a tombstone
  wins over a live item. Advance `upd` or `rev` on every write.
- A delete is a tombstone: the same keys, `del` = true, a new `upd`, no `def`. Turn on the time to live on `ttl` (a table
  of flags) or on `exp` (a table shared with usage counters), or tombstones stay for ever.
- The relay builds one JSON document from the live items, with the flags in the order of their keys. The same items
  give the same bytes, so the ETag does not depend on the order DynamoDB returns them in.
- A partition with no item is an empty flag file: its flags are removed, and the relay logs `dynamodb file: the partition v1#<file> of the table holds no items, so the file is empty; if the flags are in the table of an older layout, move them or change the setting table`.
  A table that does not exist is not found: the flags already served are kept, see [If it does not work](#if-it-does-not-work).
- The whole file is limited in size like any flag file, see [limits](flag-sources.md#limits). The size of every
  definition that was read counts toward the limit, and the read stops as soon as the file would be over it.
- DynamoDB limits one item to 400 KB. A flag whose definition is larger cannot be stored in the table.
- The old layout (one item for each flag with the key `flag`, read with `Scan`) is not read any more.
  The [user guide page](../userguide/integrations/retrievers/dynamodb.md#move-from-the-old-table) has a recipe to copy it.

## Attribute types

| DynamoDB | In the flag |
|---|---|
| `S` | a string |
| `N` | a number, with the digits DynamoDB sends. The relay never rounds it |
| `BOOL`, `NULL` | `true` or `false`, `null` |
| `L` | an array |
| `M` | an object, with its names in order |
| `SS`, `NS` | an array, sorted as text (a set has no order): the numbers `"10"`, `"9"`, `"-1"` give `[-1,10,9]` |
| `B`, `BS` | not supported: JSON has no bytes |

- An item whose `def` is missing, is not a map, or holds a `B` or `BS` attribute at any depth (or lists and maps nested
  too deep) cannot be read. The flag keeps the definition the relay holds, and a flag with none held is absent. The
  relay logs `dynamodb file: items whose definition JSON cannot hold are not read; the flags keep the definition held (a flag with none held is absent)`
  with `items`, once when the number changes, and `dynamodb file: every flag item can be read again` when none is left.
- DynamoDB keeps a number with at most 38 digits and writes it in its own normal form: `12.50` is read back as `12.5`.
  The relay passes on what the service sends.

## How a poll reads

| Poll | Calls |
|---|---|
| The first of a file, and every 10 minutes after (the reconcile) | A `Query` of the partition (`pk` = `v1#<file>` and `sk` begins with `flag#`) with `ConsistentRead`, a page at a time |
| Every hour | The same: the backstop full read, whatever the other counts say |
| Any other | A `Query` on the index `changed` for the items with `upd` at least 2 minutes before the newest `upd` seen (the overlap), then a `BatchGetItem` with `ConsistentRead` of the items it does not hold yet |

- The index is eventually consistent and holds the keys only; the items are read from the table.
- An item the relay holds is read again at every poll for about 2 minutes after its `upd` (the overlap), so a rewrite with
  the same `upd` and a higher `rev`, or a live item written over a tombstone, is served at the next poll. After that a
  quiet poll is one `Query` and no `BatchGetItem`. A rewrite with the same `upd` of an older item is seen at the next full read.
- A removal without a tombstone, and a tombstone that DynamoDB expired before a relay saw it, is found at the next full
  read (10 minutes at most).
- The relay takes the time of the poll from the `Date` header of the DynamoDB answers (the earliest of the poll), so a
  clock of the relay that differs from the writers' does not matter. An `upd` later than that time plus the overlap is
  served but does not move the sync mark (`futureItems` in `/info`, and a WARN). If the answers carry no usable `Date`, the relay logs
  `dynamodb file: the answers carry no usable Date header; a far-future update time cannot be told`.
- An item without `upd` is not in the index. The relay serves it, reads the whole file at every poll while one exists and logs
  `dynamodb file: items without an update time are served; every pass reads the whole file until they have one` (and `dynamodb file: no item is without an update time any more` when none is left).
- Without the index (missing, or the role may not query it) every poll is a full read, and the relay logs once
  `dynamodb file: the index changed cannot be used (it is missing, or the request or the permission to query it is refused); every pass reads the whole file until it works: create the index on the table named by the setting table`,
  and `dynamodb file: the index changed works again` later.
- The state per file is in `config.incremental` of `/info` (`lastFullReason`, `fullReads`, `deltaReads`, `itemsWithoutUpdate`,
  `futureItems`, `unreadableItems`, `deltaUnavailable`, `tombstonesApplied`, `tombstonesHeld`, `storeClockSupplied`). It holds counts only.
- The pages of a read are not one snapshot. If items change while a long partition is read, the file can mix two
  states for one poll; the next poll reads the new state. A change of several items is not a transaction.

## Permissions

The relay only reads. It needs `Query` on the table and on its index `changed`, and `BatchGetItem` on the table:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["dynamodb:Query", "dynamodb:BatchGetItem"],
    "Resource": [
      "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_flags",
      "arn:aws:dynamodb:eu-west-1:123456789012:table/semaphore_flags/index/changed"
    ]
  }]
}
```

- The relay never writes and never describes or lists the tables.
- The reads of the table are consistent, so a flag you just changed is not missed by a lagging replica. A consistent read
  costs twice an eventually consistent one in read capacity.
- A poll of a quiet table is one `Query` on the index, whose cost is the keys of the last 2 minutes. A full read costs the
  size of the partition, every 10 minutes. Raise `flagSets.pollInterval` or keep the partition small when the table is large.
- `maxRequestsPerSecond` on the connection slows the pages down; it does not reduce what a read needs.

## Connection settings

A `dynamodb` connection takes the settings of the other AWS connections: `region` (required), `endpoint`, `credentials`,
`timeouts`, `retry` and `caBundleFile`. See [connections](../concepts/connections.md).

| Key | Default | Meaning |
|---|---|---|
| `region` | required | The AWS region of the table |
| `table` | `semaphore_flags` | The table of the connection |
| `endpoint` | none (AWS) | The address of an emulator or a VPC endpoint |
| `credentials` | `chain` | `chain`, `static`, `assumeRole` or `webIdentity`, the same as for S3 |
| `timeouts.request` | `30s` | The longest one `Query` page or `BatchGetItem` may take, all attempts included. One read of a file has 10 times this |
| `retry.maxAttempts` | `3` | The attempts of the AWS SDK for one request. The relay adds no retry of its own |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- The AWS SDK retries a throttled request and a server error by itself, up to `retry.maxAttempts`. After that the poll
  fails and the relay tries again at the next poll.
- `timeouts.request` (30 seconds by default) means two things for this connection:
  - In the connection, it is the time to wait for the response headers of one attempt of the AWS SDK.
  - In the flag source, it is the deadline of one whole `Query` page or `BatchGetItem`: the body and all the attempts of the SDK, with the
    waits between them, are inside it.
- The read of one file has a deadline of its own: 10 times `timeouts.request`, 5 minutes by default. A partition of many
  pages is not cut short by the page timeout, but no read, however many pages or throttles, runs longer than that.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| The items | The flag file is built. An unchanged one is not loaded again |
| No item in the partition, table exists | An empty flag file: the flags of this file are removed |
| `ResourceNotFoundException` | A flag file that was served keeps its flags; one that was never there is not served yet |
| `AccessDeniedException`, an invalid or expired token, a wrong signature | Refused. A flag file that was served keeps its flags |
| `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded` | Throttled: the flags keep what they served and the relay tries again at the next poll |
| A server error, a timeout, a lost connection | The same |

- A failed read leaves the state of the file as it was. The ETag is the SHA-256 of the flag file built from the live items.

## One flag set, one outage

The files of the `flags` section are one flag set, and the relay loads the files of one flag set together. While a
DynamoDB table of that section cannot be read, the relay keeps the previous state of the **whole section**, the other
files with it, until the table can be read again.

- Example: `flags.sources` names a table and a file. The service is down and you edit the file: the edit is not served
  until the table can be read.
- This is how the flag data works for every kind of source in a flag set, not only DynamoDB.
- When a table must not hold back other files, put it in a flag set file of its own (the second example above, with
  `apiKeys`): each flag set file is loaded on its own.

## What is not supported

- DynamoDB Streams or any push. The relay polls.
- A `prefix`: tables are not listed.
- A listing of the files of a table: you name each `<file>.json`.
- `flagSets.sources`: a table is a flag file, never a flag set file.
- A layout other than the one above: the keys are `pk` and `sk`, the index is `changed`.

## Security

- The credentials are the ones of the connection, as for S3. They are never written to a log, an error, `/info`,
  `/readyz`, `/metrics`.
- The errors of the AWS SDK name the endpoint, the table, the account and the role. The relay shows its own text and
  the error code of the service (`AccessDeniedException`) instead.
- A read has a client span for each request, from the tracing of the AWS SDK (`Query`, `BatchGetItem`). It holds no item and no
  credentials. When the service refuses a request, the span of the SDK carries the error message of the service, which
  can name the account and the role that were refused.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

Read the log of the relay, in this order:

1. `flags dynamo/checkout.json: the store refuses the object (denied)`: DynamoDB refused the request.
   - `keptPrevious` is `true` when the flags of the table were served before and are kept.
   - Check the credentials, the region and the policy (see [Permissions](#permissions)).
2. `flags dynamo/checkout.json: the object does not exist`: the table is not in this region and account (check
   `region` and the name before `.json`). With `"keptPrevious":true` it was deleted, and the flags stay.
3. `flags dynamo/checkout.json: the store could not be read now (error)`: no answer, a server error or a throttle. The
   log does not say which. Check the endpoint, the network and the capacity of the table.
4. `dynamodb file: items whose definition JSON cannot hold are not read; the flags keep the definition held (a flag with none held is absent)`
   with `connection`, `table`, `file` and `items`: some items have no `def` map, or hold a `B` or `BS` attribute. Find
   them with `aws dynamodb query --table-name semaphore_flags --key-condition-expression 'pk = :p' --expression-attribute-values '{":p":{"S":"v1#checkout"}}'`.
5. `dynamodb file: the index changed cannot be used ...` (ERROR) or `dynamodb file: items without an update time are
   served; ...` (WARN): see [How a poll reads](#how-a-poll-reads). The flags are current, at the cost of a full read at every poll.
6. `dynamodb file: the partition v1#<file> of the table holds no items, so the file is empty ...`: the `key` names a file with
   no item (or a table of the old layout): check `key` (`<file>.json`) and the `table` of the connection.
7. Nothing is logged and the flags never appear: check `key` (`<file>.json`) in the `flags` section.

A refused or failed read keeps the last good flags and the relay tries again at the next poll. See the
[runbook](runbook.md) for a store outage.

## What was verified

- Against the gopherstack emulator 1.10.2 in a container, on 2026-12-12, with a built relay and the `aws` CLI: the table and
  the index of the example, the flag served, a changed flag served at the next poll (`pollInterval: 1s`), a tombstone
  (`FLAG_NOT_FOUND` afterwards), the copy from the old layout, `/info` `config.incremental` with `lastFullReason`
  `first`, `noUpdateTime`, `deltaUnavailable`, the counts `itemsWithoutUpdate`, `futureItems`, `unreadableItems`, and the log
  lines quoted on this page for an empty partition, an item with a binary value, an item without `upd`, an `upd` in the
  future, a missing index and a missing table (`flag data: a flag set file is not usable`).
- Against the gopherstack emulator in the tests with the `docker` tag (`TestEmulator_DeltaContract`, `TestEmulator_Types`,
  `TestEmulator_Binary`, `TestEmulator_Pages`, `TestEmulator_Tables`, `TestEmulator_IndexMissing`,
  `TestEmulator_SuppliesStoreClock`) and against a fake DynamoDB in the tests without a tag (`dynamostore` package).
- Not verified: real AWS (IAM policies, `ConsistentRead` pricing, throttling by a real table, the 400 KB item limit, the
  38 digit numbers, global tables, VPC endpoints, `assumeRole` and `webIdentity` against STS, a real index lag) and DynamoDB Local.
- GO Feature Flag has no DynamoDB retriever, so the layout of the items is this project's own.
