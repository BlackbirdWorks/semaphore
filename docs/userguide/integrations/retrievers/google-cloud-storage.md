# Google Cloud Storage

Reads flag files from a Google Cloud Storage bucket.

## Example

```yaml
version: 2
connections:
  gcs:
    type: googleStorage
    bucket: acme-flags
    credentialsJson: {fromFile: /run/secrets/gcs-key.json}
flags:
  sources:
    - {connection: gcs, prefix: flags/}
```

## What the bucket holds

One object for each flag file, in `.yaml`, `.yml`, `.json` or `.toml`. A connection `prefix` puts every key below a
folder.

```text
acme-flags/
  flags/checkout.yaml
```

```yaml
# flags/checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `googleStorage` |
| `bucket` | string | required | The bucket name |
| `prefix` | string | none | A folder put before every key |
| `credentialsJson` | secret | ambient credentials | The key file of a service account |
| `endpoint` | string | Google | The JSON API address of an emulator; `https`, or `http` for a loopback host |
| `timeouts.request` | duration | `30s` | Time for one request, at most `10m` |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

A `client` block takes more options of the HTTP transport.

## Credentials and permissions

Without `credentialsJson` the relay uses the application default credentials of its environment (the service account
of the pod or machine, or `GOOGLE_APPLICATION_CREDENTIALS`). The identity needs `storage.objects.list` and
`storage.objects.get` on the bucket; the role `roles/storage.objectViewer` has both.

## How changes are picked up

The relay lists the prefix at every `flagSets.pollInterval`. An object whose generation did not change is not
downloaded again.

## Limits

- A removed object removes its flags at the next look.
- One source reads at most `flagSets.maxObjects` objects (default 20000) in a look.
- With an `endpoint` and no `credentialsJson` the relay sends no credentials (for emulators).

Next: [Flag file format](../../configure-flags/create-flags.md).
