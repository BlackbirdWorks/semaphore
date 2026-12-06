# Azure Blob Storage

Reads flag files from an Azure Blob Storage container.

## Example

```yaml
version: 2
connections:
  azure:
    type: azureBlobStorage
    accountName: acmeflags
    container: flags
    accountKey: {fromEnv: AZURE_STORAGE_KEY}
flags:
  sources:
    - {connection: azure, prefix: flags/}
```

## What the container holds

One blob for each flag file, in `.yaml`, `.yml`, `.json` or `.toml`. A connection `prefix` puts every key below a
folder.

```text
flags (container)/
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
| `type` | string | required | `azureBlobStorage` |
| `accountName` | string | required | The storage account |
| `container` | string | required | The container name |
| `prefix` | string | none | A folder put before every key |
| `accountKey` | secret | ambient credentials | The shared key of the account |
| `endpoint` | string | `https://<accountName>.blob.core.windows.net` | For an emulator such as Azurite; `https`, or `http` for a loopback host |
| `timeouts.request` | duration | `30s` | Time for one request, at most `10m` |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

A `client` block takes more options of the HTTP transport.

## Credentials and permissions

With `accountKey` the relay signs requests with the shared key. Without it the relay uses the default Azure
credential chain (managed identity, workload identity, Azure CLI login); give that identity the role
`Storage Blob Data Reader` on the container or account. A connection string or SAS token is not accepted.

## How changes are picked up

The relay lists the prefix at every `flagSets.pollInterval`. A blob whose ETag did not change is not downloaded
again.

## Limits

- A removed blob removes its flags at the next look.
- One source reads at most `flagSets.maxObjects` objects (default 20000) in a look.
- An emulator on `http` needs `accountKey`.

Next: [Flag file format](../../configure-flags/create-flags.md).
