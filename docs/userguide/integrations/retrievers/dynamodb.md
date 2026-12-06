# DynamoDB

Reads flags from a DynamoDB table: one item for each flag.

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

`key: checkout.json` reads the table `checkout`. A table is a flag file, so it works in `flags.sources`, or as a flag
file of a flag set file, but not in `flagSets.sources`. It cannot be listed: a `prefix` is refused.

## What the table holds

A table whose only key is the string attribute `flag` (partition key, no sort key), and one item for each flag:

```shell
aws dynamodb create-table --region eu-west-1 --table-name checkout \
  --attribute-definitions AttributeName=flag,AttributeType=S \
  --key-schema AttributeName=flag,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb put-item --region eu-west-1 --table-name checkout --item '{
  "flag": {"S": "new-checkout"},
  "variations": {"M": {"enabled": {"BOOL": true}, "disabled": {"BOOL": false}}},
  "defaultRule": {"M": {"variation": {"S": "enabled"}}}
}'
```

The attribute `flag` is the name; the other attributes are the definition. An item without a string `flag`, or with a
binary attribute (`B`, `BS`), is left out and its flag is not served.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `dynamodb` |
| `region` | string | required | The AWS region of the tables |
| `endpoint` | string | AWS | An `http` or `https` URL, for an emulator or a VPC endpoint |
| `credentials.type` | string | `chain` | `chain`, `static`, `assumeRole` or `webIdentity` |
| `caBundleFile` | string | system roots | A PEM file of extra certificate authorities |
| `timeouts.connect` | duration | `10s` | Time to open a connection |
| `timeouts.request` | duration | `30s` | Time for one `Scan` page |
| `retry.maxAttempts` | integer | `3` | 1 to 20 |
| `retry.maxBackoff` | duration | `20s` | Longest wait between tries |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

A `client` block takes more options of the AWS client.

## Credentials and permissions

The default `chain` uses the environment of the relay. The relay only reads, and needs one action on each table:

```json
{
  "Effect": "Allow",
  "Action": "dynamodb:Scan",
  "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/checkout"
}
```

## How changes are picked up

The relay scans the whole table at every `flagSets.pollInterval`, with consistent reads. It does not use DynamoDB
Streams. An unchanged table is not loaded again.

## Limits

- A scan reads the whole table at every poll: keep the table small and raise `flagSets.pollInterval` for a large one.
- DynamoDB limits an item to 400 KB, so one flag definition cannot be larger.
- A table that does not exist keeps the flags it served; an empty table removes its flags.

Next: [Flag file format](../../configure-flags/create-flags.md).
