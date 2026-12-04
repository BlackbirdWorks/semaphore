# File System

## Overview

Export evaluation data to a directory on your local file system.

Every time `FlushInterval` or `MaxEventInMemory` is reached, a new file is written to the output directory.

> [!NOTE]
> If writing the file fails, events remain in memory and are retried on the next `FlushInterval` or `MaxEventInMemory` flush.

## Configure the relay proxy

Add the exporter to the `exporters` map of the [bootstrap file](../../relay-proxy/bootstrap-config.md):

```yaml
version: 2
exporters:
  evaluations:
    kind: file
    outputDir: /var/semaphore/exports
    format: json
```

- `outputDir` (required): the directory of the files.
- With `format: csv` and no `csvTemplate`, a `feature` exporter writes `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}` and a `tracking` exporter (`eventType: tracking`) writes `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}}`. A custom template that reads a field the events of the exporter do not have is rejected when the exporter is built.
- Optional: `format` (`json`, `csv`, `parquet`), `filename`, `csvTemplate`, `parquetCompressionCodec`.

The settings that every exporter takes (`flushInterval`, `maxEventInMemory`, `eventType`, `meta`, `overflowPolicy`, `retry` and the other pipeline settings) are in the [bootstrap file reference](../../relay-proxy/bootstrap-config.md) (section `exporters.<name>`).

## Configure the Go module

Add the following configuration to your `semaphore.Config{}` object:

```go
ffConfig := semaphore.Config{
    // ...
    DataExporter: semaphore.DataExporter{
        // ...
        Exporter: &fileexporter.Exporter{
            OutputDir:   "/output-data/",
            Format:      "csv",
            Filename:    "flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}",
            CsvTemplate: "{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}\n",
        },
    },
    // ...
}
client, err := semaphore.New(ffConfig)
defer client.Close()
```

| Field name                | Mandatory | Default                                                                                                                            | Description                                                                                                                                                                                    |
|---------------------------|:---------:|------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `OutputDir`               | Yes       | **none**                                                                                                                           | Output directory where exported files are stored.                                                                                                                                              |
| `Format`                  | No        | `JSON`                                                                                                                             | Output file format: `JSON`, `CSV`, or `Parquet`.                                                                                                                                               |
| `Filename`                | No        | `flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}`                                                                       | Go template for exported filenames. Available fields: `{{ .Hostname}}`, `{{ .Timestamp}}`, and `{{ .Format}}`. `{{ .Timestamp}}` is the milliseconds since the epoch followed by 12 random digits (for example `1764450000123482915037264`), so two exports in the same second almost always get different names; two exports in the same millisecond have about a one-in-a-trillion chance of drawing the same 12 digits and so the same name. A template without `{{ .Timestamp}}` gives every export the same name: the file exporter appends to that file for JSON and CSV and overwrites it for Parquet, and the object stores replace the object, so the earlier events are lost for Parquet and for object stores.                                                                                 |
| `CsvTemplate`             | No        | `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}\n` | Go template for CSV rows (ignored for other formats). See [`exporter/feature_event.go`](https://github.com/BlackbirdWorks/semaphore/blob/main/exporter/feature_event.go) for available fields. |
| `ParquetCompressionCodec` | No        | `SNAPPY`                                                                                                                           | Parquet compression codec. See [available options](https://github.com/apache/parquet-format/blob/master/Compression.md).                                                                       |

`FlushInterval` and `MaxEventInMemory` are fields on `semaphore.DataExporter` (alongside `Exporter`), not on `fileexporter.Exporter`:

| Field              | Mandatory | Default    | Description                                                                                                 |
|--------------------|:---------:|------------|-------------------------------------------------------------------------------------------------------------|
| `FlushInterval`    | No        | `1 minute` | Interval (`time.Duration`) before flushing events (flushes earlier if `MaxEventInMemory` is reached first). |
| `MaxEventInMemory` | No        | `100000`   | Maximum number of events buffered in memory before flushing.                                                |

With the default name, JSON and CSV output is one file per flush (before, one file per second that every flush of that second appended to). A small `MaxEventInMemory` or `FlushInterval` therefore makes many files, and nothing limits their number. A `Filename` without `{{ .Timestamp}}` keeps one file that every flush appends to (JSON and CSV).
