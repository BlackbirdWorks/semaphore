# Log

Writes each event as a line of the log of the relay. Use it to try events out, or when a log collector already
ships the log of the relay.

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
    kind: log
    logFormat: '[{{ .FormattedDate}}] user="{{ .UserKey}}", flag="{{ .Key}}", value="{{ .Value}}"'
```

## What arrives

For each event the relay logs one line at level `info`, with the message `feature event` (`usage record` for usage
records, `tracking event` for tracking events) and the text made by `logFormat` in the attribute `event`:

```text
[2021-04-09T12:15:47Z] user="u1", flag="new-checkout", value="true"
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `log` |
| `logFormat` | string | see below | A Go template of one line; it may read only the fields of the events of the exporter |

The default `logFormat` is the one in the example for `feature`, `[{{ .FormattedDate}}] user="{{ .UserKey}}", event="{{ .Key}}"`
for `tracking`, and a line with `flagSet`, `flag`, `count`, `lastUsed` and the window for `usage`.

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Limits

- The lines go to the log of the relay, at its log level and in its log format: with `observability.logging.level: warn` you see none.
- Each replica of the relay logs only its own events.

Next: [AWS S3](aws-s3.md).
