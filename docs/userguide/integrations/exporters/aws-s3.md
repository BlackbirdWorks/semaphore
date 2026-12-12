# AWS S3

Writes the events as files to an Amazon S3 bucket, or to MinIO or another S3-compatible store. Use it to collect
events for later analysis.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  evaluation-data:
    type: s3
    region: eu-west-1
    bucket: evaluation-data-bucket
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: s3
    connection: evaluation-data
    path: evaluations/
```

The `s3` connection holds the region, the bucket and the credentials; its options are on the
[S3 flag source page](../retrievers/aws-s3.md#options).

## What arrives

Each flush writes one object, `flag-variation-<hostname>-<timestamp>.json` below `path` (`flag-usage-<hostname>-<timestamp>.json` for `eventType: usage`), with one JSON object for
each event, as on the [file exporter page](file.md#what-arrives). `format: csv` and `format: parquet` write those
formats.

The object key is `path` without a leading or trailing slash, one slash, and the file name:

| `path` | Object key |
|---|---|
| none | `flag-variation-...json` (bucket root) |
| `evaluations`, `evaluations/` or `/evaluations/` | `evaluations/flag-variation-...json` |

Earlier versions wrote objects with no `path`, or a `path` that ended in a slash, under a key with a leading or doubled
slash (`/flag-variation-...`, `evaluations//flag-variation-...`). New objects land under the key above, so check the
prefixes of Athena or Glue tables and of lifecycle rules.

## MinIO and S3-compatible stores

Give the connection an `endpoint`, `pathStyle: true` and static keys. The exporter is the same:

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  minio:
    type: s3
    endpoint: http://127.0.0.1:9000
    region: us-east-1
    bucket: evaluation-data
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: MINIO_ACCESS_KEY}
      secretAccessKey: {fromEnv: MINIO_SECRET_KEY}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: s3
    connection: minio
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `s3` |
| `connection` | string | required | An `s3` connection that sets a `bucket` |
| `path` | string | none | A prefix for the object keys |
| `format` | string | `json` | `json`, `csv` or `parquet` |
| `filename` | string | see [exporters](README.md#files-and-tables) | Go template of the object name |
| `csvTemplate` | string | see [file](file.md#what-arrives) | Go template of a CSV line |
| `parquetCompressionCodec` | string | `SNAPPY` | The Parquet codec |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

Credentials come from the connection; the default `chain` uses the environment of the relay. Give its identity
`s3:PutObject` on the objects below `path`.

## Limits

- Each flush adds an object: set a lifecycle rule on the bucket to expire old ones.
- A `filename` without `{{ .Timestamp}}` replaces the same object at every flush.
- A failed upload is tried again; an object can be written twice, under the same name only if `filename` is fixed.

Next: [AWS Kinesis](aws-kinesis.md).
