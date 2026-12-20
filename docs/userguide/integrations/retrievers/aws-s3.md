# AWS S3

Reads flag files from an Amazon S3 bucket, or from MinIO or any S3-compatible store. Use it when your flags live in
a bucket and you change them by uploading files.

## Example

Put this in the bootstrap file. The relay reads every flag file below `flags/`:

```yaml
version: 2
connections:
  bucket:
    type: s3
    region: us-east-1
    bucket: acme-flags
flags:
  sources:
    - {connection: bucket, prefix: flags/}
```

## What the bucket holds

One object for each flag file, in `.yaml`, `.yml`, `.json` or `.toml`. For `flagSets.sources`, keep flag set files
under another prefix (for example `flagsets/`) than the flag files.

```text
acme-flags/
  flags/checkout.yaml
  flags/search.yaml
```

```yaml
# flags/checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

## The prefix

The relay lists the keys that start with `prefix`. A `prefix` that does not end with a slash gets one, so `prefix: flags` reads `flags/`: it never reads `flags-old/checkout.yaml`. Write the slash anyway, so the setting says what it reads. To read one object, name it with `key` instead of `prefix`.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `s3` |
| `region` | string | required | The AWS region; never read from the environment |
| `bucket` | string | required | The bucket name |
| `endpoint` | string | AWS | An `http` or `https` URL, for MinIO or an emulator |
| `pathStyle` | boolean | `false` | Addresses the bucket by path, as MinIO needs |
| `credentials.type` | string | `chain` | `chain`, `static`, `assumeRole` or `webIdentity` |
| `credentials.accessKeyId`, `secretAccessKey`, `sessionToken` | secret | none | For `static` |
| `credentials.externalId` | secret | none | For `assumeRole` |
| `credentials.roleArn`, `sessionName`, `tokenFile` | string | none | For `assumeRole` and `webIdentity` |
| `caBundleFile` | string | system roots | A PEM file of extra certificate authorities |
| `timeouts.connect` | duration | `10s` | Time to open a connection |
| `timeouts.request` | duration | `30s` | Time for one request |
| `retry.maxAttempts` | integer | `3` | 1 to 20 |
| `retry.maxBackoff` | duration | `20s` | Longest wait between tries |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

When `maxRequestsPerSecond` is smaller than what one poll needs, the next poll continues where the last one stopped: a round of reads keeps everything it paid for (the listing, the pages of a folder, the files it read) until a poll finishes without being cut, so no request is made twice in a round. Any value of 1 or more works. A full round takes about the requests of a round divided by the limit, in poll intervals, and a change in the bucket can take up to twice that to be served. The relay logs a warning, once for the round, when a round needs more than 3 polls: the limit is small for the number of flag set files.

## MinIO and S3-compatible stores

Set `endpoint` and `pathStyle: true`, and give static keys:

```yaml
version: 2
connections:
  minio:
    type: s3
    endpoint: http://127.0.0.1:9000
    region: us-east-1
    bucket: flags
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: MINIO_ACCESS_KEY}
      secretAccessKey: {fromEnv: MINIO_SECRET_KEY}
flags:
  sources:
    - {connection: minio, prefix: flags/}
```

## Credentials and permissions

The default `chain` uses the environment of the relay: environment variables, a role of the pod or the machine. The
relay only reads. Give its identity `s3:ListBucket` on the bucket (for your prefixes) and `s3:GetObject` on the
objects below them.

## How changes are picked up

The relay lists the prefixes at every `flagSets.pollInterval` and reads only objects that changed. Optionally,
`flagSets.eventAccelerator` makes it poll at once when an SQS queue reports an S3 event. It needs an S3 entry in
`flagSets.sources` (see the [bootstrap file](../../relay-proxy/bootstrap-config.md)).

## Limits

- A removed object removes its flags at the next poll.
- One source reads at most `flagSets.maxObjects` objects (default 20000) in a poll.
- A flag set file larger than 1 MiB is refused.

Next: [Flag file format](../../configure-flags/create-flags.md).
