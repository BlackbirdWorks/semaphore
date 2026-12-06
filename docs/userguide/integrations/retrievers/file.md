# File

Reads flag files from a directory on the relay's disk. Use it for a first run, for tests, or with a volume that
another tool fills (a mounted ConfigMap, a synced Git checkout).

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, prefix: flags/}
```

## What the directory holds

One file for each flag file, below the directory `path`. A key is read below `path` and cannot leave it.

```text
store/
  flags/checkout.yaml
```

```yaml
# store/flags/checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `file` |
| `path` | string | required | The directory |
| `maxRequestsPerSecond` | integer | none | Caps the reads of the connection |

## Credentials and permissions

None. The relay needs read access to the directory and to the files below it.

## How changes are picked up

The relay lists the directory at every `flagSets.pollInterval` and reads the files that changed. A file counts as
changed when its size or modification time changed.

## Limits

- Only `.yaml`, `.yml`, `.json` and `.toml` files are read; files whose name starts with a dot are ignored.
- A removed file removes its flags at the next look.
- Keep flag set files and flag files under different prefixes.

Next: [Flag file format](../../configure-flags/create-flags.md).
