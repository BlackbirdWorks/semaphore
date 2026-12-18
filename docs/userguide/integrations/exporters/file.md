# File

Writes the events to files in a directory on the disk of the relay. Use it to keep events on a volume that another
tool collects.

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
    kind: file
    outputDir: ./exports
    format: json
```

## What arrives

Each flush writes a new file in `outputDir`, named `flag-variation-<hostname>-<timestamp>.json` (`flag-usage-<hostname>-<timestamp>.json` for `eventType: usage`). With `format: json`
it holds one JSON object for each event:

```json
{"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

With `format: csv` each event is a line made by `csvTemplate`; the default is
`{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}`.
A tracking exporter has its own default (`{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}}`) and
a usage exporter too. An exporter receives one `eventType`, so each file holds one kind of line. In a batch that mixes
kinds, the default CSV template is refused with an error that names the two kinds; a `csvTemplate` that you set is
applied to every event.
`format: parquet` writes a Parquet file. The values of the metadata, evaluation context and tracking details maps are
written as text (a number or boolean as its JSON text). A batch that mixes kinds is refused with an error that names
the two kinds.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `file` |
| `outputDir` | string | required | The directory of the files |
| `format` | string | `json` | `json`, `csv` or `parquet` |
| `filename` | string | see [exporters](README.md#files-and-tables) | Go template of the file name |
| `csvTemplate` | string | see above | Go template of a CSV line; may read only the fields of the events of the exporter |
| `parquetCompressionCodec` | string | `SNAPPY` | The Parquet codec |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Permissions

The relay needs write access to `outputDir`. It creates the directory when it is missing.

## Limits

- A short `flushInterval` makes many files; nothing deletes them.
- A `filename` without `{{ .Timestamp}}` makes one file: JSON and CSV are appended to it, Parquet is overwritten.
- A failed write is tried again; events can be written twice.

Next: [Webhook](webhook.md).
