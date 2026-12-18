# Azure Blob Storage

Writes the events as files to an Azure Blob Storage container. Use it to collect events for later analysis.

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
    kind: azureBlobStorage
    container: evaluation-data
    accountName: myaccount
    accountKey: {fromEnv: AZURE_STORAGE_KEY}
    path: evaluations/
```

## What arrives

Each flush writes one blob, `flag-variation-<hostname>-<timestamp>.json` below `path` (`flag-usage-<hostname>-<timestamp>.json` for `eventType: usage`), with one JSON object for each
event, as on the [file exporter page](file.md#what-arrives). `format: csv` and `format: parquet` write those formats.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `azureBlobStorage` |
| `container` | string | required | The container |
| `accountName` | string | required | The storage account |
| `accountKey` | secret | the default Azure credential | The key of the account |
| `path` | string | none | A prefix for the blob names; empty segments are dropped, so `a/`, `/a` and `a//b` are the prefixes `a`, `a` and `a/b`, and `a/` no longer gives a double slash |
| `format` | string | `json` | `json`, `csv` or `parquet` |
| `filename` | string | see [exporters](README.md#files-and-tables) | Go template of the blob name |
| `csvTemplate` | string | see [file](file.md#what-arrives) | Go template of a CSV line |
| `parquetCompressionCodec` | string | `SNAPPY` | The Parquet codec |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

With `accountKey` the relay signs its requests with the key of the account. Without it, the relay uses the default
Azure credential of its environment (a managed identity, for example); that identity needs to write blobs in the
container (the role Storage Blob Data Contributor).

## Limits

- Each flush adds a blob: set a lifecycle rule on the account to expire old ones.
- A `filename` without `{{ .Timestamp}}` replaces the same blob at every flush.
- A failed upload is tried again; a blob can be written twice.

Next: [Apache Kafka](kafka.md).
