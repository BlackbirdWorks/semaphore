# Flags from DynamoDB

The relay can read its flags from a DynamoDB table. Use a connection of type `dynamodb`. Each table is one flag file:
one item for each flag. The relay serves the flags the same way as for S3: see
[flag sets from your buckets](flag-sources.md).

- You change a flag by changing its item (`PutItem`, `UpdateItem`, `DeleteItem`). No restart.
- The relay reads the table at every poll, with `Scan`. It does not watch it: a change reaches the relay at the next
  poll, see `flagSets.pollInterval`. DynamoDB Streams are not used.
- A table that did not change is never loaded twice.
- A table cannot be listed here: you name each one with a `key`, `<table>.json`, never a `prefix`.
- A table is a **flag file**, not a flag set file. Name it in the `flags` section of the bootstrap file, or as a flag
  file of a flag set file (`connection:` and `key:`). `flagSets.sources` does not take a `dynamodb` connection.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the table again.

## Example

Make a table whose key is the flag name, and put one item in it, with the AWS CLI:

```shell
aws dynamodb create-table --region eu-west-1 --table-name checkout \
  --attribute-definitions AttributeName=flag,AttributeType=S \
  --key-schema AttributeName=flag,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb wait table-exists --region eu-west-1 --table-name checkout

aws dynamodb put-item --region eu-west-1 --table-name checkout --item '{
  "flag": {"S": "new-checkout"},
  "variations": {"M": {"enabled": {"BOOL": true}, "disabled": {"BOOL": false}}},
  "defaultRule": {"M": {"variation": {"S": "enabled"}}}
}'
```

The relay:

```yaml
version: 2
connections:
  dynamo:
    type: dynamodb
    region: eu-west-1
    maxRequestsPerSecond: 5            # optional
flags:
  sources:
    - {connection: dynamo, key: checkout.json}     # the table checkout
```

Ask for the flag:

```shell
curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'content-type: application/json' -d '{"context":{"targetingKey":"u"}}'
```

A flag set file can use the table as one of its flag files, with its own API keys:

```yaml
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - connection: dynamo
    key: checkout.json
```

## The items

- One item is one flag. The attribute `flag` is its name (a string). The other attributes are its definition, as in
  [create flags](../configure-flags/create-flags.md).
- Make `flag` the only key of the table (the partition key, no sort key). Any other key attribute of the table would be
  part of the definition of every flag.
- An item without a `flag` attribute, or with one that is not a string, is left out. **A left-out item means that flag
  is not served.** The relay logs it once when it appears and again when the number of items changes (also when none is left out any more), not at every poll (see
  [If it does not work](#if-it-does-not-work)); the other flags are served.
- Two items with the same `flag` (possible only with a sort key): the one whose definition is greater as JSON text is
  used, and the relay logs it. The definition that is not used still counts toward the size limit. The answer never
  depends on the order of the scan.
- The relay builds one JSON document from the table, with the flags in the order of their names. The same items give
  the same bytes, whatever the order DynamoDB returns them in.
- A table that exists and has no item is an empty flag file: its flags are removed. A table that does not exist is not
  found: see [If it does not work](#if-it-does-not-work).
- The whole file is limited in size like any flag file, see [limits](flag-sources.md#limits). The read stops as soon as
  the file would be over the limit.
- DynamoDB limits one item to 400 KB. A flag whose definition is larger cannot be stored in the table. The relay does
  not split a flag over several items.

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

- An item that has a `B` or `BS` attribute, at any depth, or lists and maps nested 64 levels or more, is left out and
  logged like an item without a name: its flag is not served.
- DynamoDB keeps a number with at most 38 digits and writes it in its own normal form: `12.50` is read back as `12.5`
  (seen with the emulator below). The relay passes on what the service sends.

## Permissions

The relay only reads. It needs one action, on each table it names:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "dynamodb:Scan",
    "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/checkout"
  }]
}
```

- The relay never writes and never describes or lists the tables.
- It reads with `ConsistentRead`, so a flag you just changed is not missed by a lagging replica. A consistent read
  costs twice an eventually consistent one in read capacity.
- The relay reads the whole table at every poll, with no short-cut: DynamoDB gives no ETag, so the relay cannot ask
  "has it changed". The cost of a poll is the size of the table.

A worked example, a table of 10,000 flags of 1 KB each, polled every 30 seconds:

| | |
|---|---|
| Data | 10,000 x 1 KB = about 10 MB |
| Pages | 1 MB a page: 10 `Scan` requests for each poll |
| Read capacity of one poll | a consistent read is 1 unit for 4 KB: about 2,560 read capacity units |
| Polls an hour | 120 (every 30 s): about 307,000 units an hour, 1,200 requests an hour |

What follows from it:

- Keep the table small: one item for each flag, no other data in the table, no big definitions.
- Raise `flagSets.pollInterval` when the table is large. At 5 minutes the example costs 12 polls an hour, about 31,000
  units.
- On demand billing charges for the units read: the example is the cost of 2,560 units for each poll. With provisioned
  capacity, the table needs a rate that covers one poll (2,560 units over the seconds it takes), or the scan is
  throttled and the poll takes longer. Throttled pages are retried by the SDK and then fail the poll, which keeps the
  flags it has.
- `maxRequestsPerSecond` on the connection slows the pages down; it does not reduce what a poll reads.

## Connection settings

A `dynamodb` connection takes the settings of the other AWS connections: `region` (required), `endpoint`, `credentials`,
`timeouts`, `retry` and `caBundleFile`. See [connections](../concepts/connections.md).

| Key | Default | Meaning |
|---|---|---|
| `region` | required | The AWS region of the tables |
| `endpoint` | none (AWS) | The address of an emulator or a VPC endpoint |
| `credentials` | `chain` | `chain`, `static`, `assumeRole` or `webIdentity`, the same as for S3 |
| `timeouts.request` | `30s` | The longest one `Scan` page may take, all attempts included. The whole table has 10 times this |
| `retry.maxAttempts` | `3` | The attempts of the AWS SDK for one request. The relay adds no retry of its own |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- The AWS SDK retries a throttled request and a server error by itself, up to `retry.maxAttempts`. After that the poll
  fails and the relay tries again at the next poll.
- `timeouts.request` (30 seconds by default) means two things for this connection:
  - In the connection, it is the time to wait for the response headers of one attempt of the AWS SDK.
  - In the flag source, it is the deadline of one whole `Scan` page: the body and all the attempts of the SDK, with the
    waits between them, are inside it.
- The read of the whole table has a deadline of its own: 10 times `timeouts.request`, 5 minutes by default. A table of
  many pages is not cut short by the page timeout, but no read, however many pages or throttles, runs longer than that.
- The size of every item that was read counts toward the [size limit](flag-sources.md#limits), also the items that are
  left out.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| The items | The flag file is built. An unchanged one is not loaded again |
| No item, table exists | An empty flag file: the flags of this table are removed |
| `ResourceNotFoundException` | A flag file that was served keeps its flags; one that was never there is not served yet |
| `AccessDeniedException`, an invalid or expired token, a wrong signature | Refused. A flag file that was served keeps its flags |
| `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded` | Throttled: the flags keep what they served and the relay tries again at the next poll |
| A server error, a timeout, a lost connection | The same |

- DynamoDB keeps no modification time for a table. The relay records none. Changes are detected by content, so every
  edit is served.
- The pages of a scan are not one snapshot. If items change while the pages of a long table are read, the flag file can
  mix two states for one poll; the next poll reads the new state. A change of several items is not a transaction.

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
- A filter, an index or a query: the whole table is the flag file.
- `flagSets.sources`: a table is a flag file, never a flag set file.
- A partition key other than `flag` with a different layout: the key attributes are part of the definition.

## Security

- The credentials are the ones of the connection, as for S3. They are never written to a log, an error, `/info`,
  `/readyz`, `/metrics`.
- The errors of the AWS SDK name the endpoint, the table, the account and the role. The relay shows its own text and
  the error code of the service (`AccessDeniedException`) instead.
- A read has a client span for each request, from the tracing of the AWS SDK (`DynamoDB.Scan`). It holds no item and no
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
4. `dynamodb table: items without a string flag attribute, or that JSON cannot hold, are left out` with `items` and
   `table`: some items have no `flag`, or it is not a string, or they have a `B` or `BS` attribute. Find them with
   `aws dynamodb scan --table-name checkout`.
5. `dynamodb table: a flag name is used by several items, the greatest definition is used` with `replaced`: the table
   has a sort key, and two items have the same `flag`.
6. Nothing is logged and the flags never appear: check `key` (`<table>.json`) in the `flags` section.

A refused or failed read keeps the last good flags and the relay tries again at the next poll. See the
[runbook](runbook.md) for a store outage.

## What was verified

- Against the gopherstack emulator 1.10.0 in a container (the tests with the `docker` tag): all the attribute types
  above, a table of 2.5 MB read in several pages, the same ETag on a second read, the size limit, an empty table and a
  table that does not exist.
- Against a fake DynamoDB (the tests without a tag): the order of the scan, pages, the size limit that stops the read,
  throttling, server errors, refused credentials, a wrong access key, the retries of the SDK (none beyond
  `retry.maxAttempts`), error texts without the endpoint, the account or the keys, spans, and the relay with the stream.
- Not verified: real AWS (IAM policies, `ConsistentRead` pricing, throttling by a real table, the 400 KB item limit,
  the 38 digit numbers, a table with a sort key, global tables, VPC endpoints, `assumeRole` and `webIdentity` against
  STS) and DynamoDB Local.
- GO Feature Flag has no DynamoDB retriever, so the layout of the items is this project's own: it follows the MongoDB
  one (see [flags from MongoDB](flag-sources-mongodb.md)).
