# Azure Blob Storage

## Overview

Export evaluation data to Azure Blob Storage.

Every time `FlushInterval` or `MaxEventInMemory` is reached, a new file is uploaded to Azure Blob Storage.

> [!NOTE]
> If an Azure Blob Storage upload fails, events remain in memory and are retried on the next `FlushInterval` or `MaxEventInMemory` flush.

## Configure the relay proxy

Add the exporter to the `exporters` map of the [bootstrap file](../../relay-proxy/bootstrap-config.md):

```yaml
version: 2
exporters:
  evaluations:
    kind: azureBlobStorage
    container: evaluation-data
    accountName: myaccount
    accountKey: {fromEnv: AZURE_STORAGE_KEY}
```

- `container` and `accountName` (required); `accountKey` (a secret).
- Optional: `path`, `format` (`json`, `csv`, `parquet`), `filename`, `csvTemplate`, `parquetCompressionCodec`.

The settings that every exporter takes (`flushInterval`, `maxEventInMemory`, `eventType`, `meta`, `overflowPolicy`, `retry` and the other pipeline settings) are in the [bootstrap file reference](../../relay-proxy/bootstrap-config.md) (section `exporters.<name>`).

## Configure the Go module

Add the following configuration to your `semaphore.Config{}` object:

```go
ffConfig := semaphore.Config{
    // ...
    DataExporter: semaphore.DataExporter{
        // ...
        Exporter: &azureexporter.Exporter{
            Container:   "test-semaphore",
            Format:      "json",
            Path:        "yourPath",
            Filename:    "flag-variation-{{ .Timestamp}}.{{ .Format}}",
            AccountName: "semaphore",
            AccountKey:  "XXXX",
        },
    },
    // ...
}
client, err := semaphore.New(ffConfig)
defer client.Close()
```

| Field name                | Mandatory | Default                                                                                                                            | Description                                                                                                                                                                                    |
|---------------------------|:---------:|------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `Container`               | Yes       | **none**                                                                                                                           | Name of your Azure Blob Storage container.                                                                                                                                                     |
| `AccountName`             | Yes       | **none**                                                                                                                           | Name of your Azure Blob Storage account.                                                                                                                                                       |
| `AccountKey`              | No        | **none**                                                                                                                           | Secret key of your Azure Blob Storage account.                                                                                                                                                 |
| `Format`                  | No        | `JSON`                                                                                                                             | Output file format: `JSON`, `CSV`, or `Parquet`.                                                                                                                                               |
| `Filename`                | No        | `flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}`                                                                       | Go template for exported filenames. Available fields: `{{ .Hostname}}`, `{{ .Timestamp}}`, and `{{ .Format}}`. `{{ .Timestamp}}` is the milliseconds since the epoch followed by 12 random digits (for example `1764450000123482915037264`), so two exports in the same second almost always get different names; two exports in the same millisecond have about a one-in-a-trillion chance of drawing the same 12 digits and so the same name. A template without `{{ .Timestamp}}` gives every export the same name: the file exporter appends to that file for JSON and CSV and overwrites it for Parquet, and the object stores replace the object, so the earlier events are lost for Parquet and for object stores.                                                                                 |
| `CsvTemplate`             | No        | `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}\n` | Go template for CSV rows (ignored for other formats). See [`exporter/feature_event.go`](https://github.com/BlackbirdWorks/semaphore/blob/main/exporter/feature_event.go) for available fields. |
| `Path`                    | No        | **container root level**                                                                                                           | Directory path inside the Azure Blob Storage container.                                                                                                                                        |
| `ParquetCompressionCodec` | No        | `SNAPPY`                                                                                                                           | Parquet compression codec. See [available options](https://github.com/apache/parquet-format/blob/master/Compression.md).                                                                       |

`FlushInterval` and `MaxEventInMemory` are fields on `semaphore.DataExporter` (alongside `Exporter`), not on `azureexporter.Exporter`:

| Field              | Mandatory | Default    | Description                                                                                                 |
|--------------------|:---------:|------------|-------------------------------------------------------------------------------------------------------------|
| `FlushInterval`    | No        | `1 minute` | Interval (`time.Duration`) before flushing events (flushes earlier if `MaxEventInMemory` is reached first). |
| `MaxEventInMemory` | No        | `100000`   | Maximum number of events buffered in memory before flushing.                                                |
