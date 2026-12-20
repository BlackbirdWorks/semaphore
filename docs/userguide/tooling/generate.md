# Generate an OpenFeature flag manifest

> [!WARNING]
> This command is experimental and may change.

`semaphore-cli generate manifest` builds an OpenFeature flag manifest from a flag file. The
[OpenFeature CLI](https://github.com/open-feature/cli) turns the manifest into type-safe flag accessors.

```shell
semaphore-cli generate manifest --config flags.yaml --flag_manifest_destination flag-manifest.json
```

## Prepare the flags

Add a `metadata` block to each flag that belongs in the manifest:

- `defaultValue`: required. The default value of the flag.
- `description`: optional.
- A flag without `metadata.defaultValue` is left out of the manifest.

```yaml
enableFeatureA:
  variations:
    var_a: false
    var_b: true
  defaultRule:
    variation: var_a
  metadata:
    description: Controls whether Feature A is enabled.
    defaultValue: false
```

## Options

| Flag | Meaning |
|---|---|
| `--flag_manifest_destination` | Required. Where the manifest is written |
| `--config`, `-c` | The flag file to read |
| `--format`, `-f` | Format of the flag file: `yaml` (default), `json` or `toml` |

## Result

```json
{
  "flags": {
    "enableFeatureA": {
      "flagType": "boolean",
      "defaultValue": false,
      "description": "Controls whether Feature A is enabled."
    }
  }
}
```

## From the relay

The relay serves the same manifest on the `ops` listener, with an API key:

```shell
curl -s -H 'X-API-Key: <your-api-key>' http://localhost:1032/openfeature/v0/manifest
openfeature pull --provider-url http://localhost:1032 --auth-token <your-api-key>
```

Flags without `metadata.defaultValue` are left out there too. Then run `openfeature generate go` (or another language)
on the manifest.

Next: [command line overview](cli.md).
