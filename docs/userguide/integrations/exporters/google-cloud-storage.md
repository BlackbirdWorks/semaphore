# Google Cloud Storage

Writes the events as files to a Google Cloud Storage bucket. Use it to collect events for later analysis.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: googleStorage
    bucket: evaluation-data-bucket
    path: evaluations/
    googleCredentials: {fromEnv: GOOGLE_CREDENTIALS_JSON}
```

## What arrives

Each flush writes one object, `flag-variation-<hostname>-<timestamp>.json` below `path` (`flag-usage-<hostname>-<timestamp>.json` for `eventType: usage`), with one JSON object for
each event, as on the [file exporter page](file.md#what-arrives). `format: csv` and `format: parquet` write those
formats.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `googleStorage` |
| `bucket` | string | required | The bucket |
| `path` | string | none | A prefix for the object names |
| `googleCredentials` | secret | application default credentials | The JSON of a service account key |
| `format` | string | `json` | `json`, `csv` or `parquet` |
| `filename` | string | see [exporters](README.md#files-and-tables) | Go template of the object name |
| `csvTemplate` | string | see [file](file.md#what-arrives) | Go template of a CSV line |
| `parquetCompressionCodec` | string | `SNAPPY` | The Parquet codec |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

Without `googleCredentials` the relay uses the application default credentials of its environment, for example a
service account of the node. The account needs to create objects in the bucket (the role Storage Object Creator).

## Limits

- Each flush adds an object: set a lifecycle rule on the bucket to expire old ones.
- A `filename` without `{{ .Timestamp}}` replaces the same object at every flush.
- A failed upload is tried again; an object can be written twice.

Next: [Google Cloud Pub/Sub](google-cloud-pubsub.md).
