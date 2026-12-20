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
| `client` | block | none | HTTP transport settings, see [Client settings](#client-settings) |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

When `maxRequestsPerSecond` is smaller than what one poll needs, the next poll continues where the last one stopped: a round of reads keeps everything it paid for (the listing, the pages of a folder, the files it read) until a poll finishes without being cut, so no request is made twice in a round. Any value of 1 or more works. A full round takes about the requests of a round divided by the limit, in poll intervals, and a change in the bucket can take up to twice that to be served. The relay logs a warning, once for the round, when a round needs more than 3 polls: the limit is small for the number of flag set files.

## Client settings

The optional `client` block tunes the HTTP transport of the connection. Leave it out, or omit a key, and the relay keeps the transport it
has always built (the defaults in the table). A key that is not in the table, a value out of its range or a wrong type stops the start, and the error
names the key, never a value.

```yaml
version: 2
connections:
  flags-azure:
    type: azureBlobStorage
    accountName: acme
    container: flags
    client:
      maxIdleConnsPerHost: 4
      responseHeaderTimeout: 30s
flags:
  sources:
    - {connection: flags-azure, prefix: flags/}
```

| Key | Range | Meaning |
|---|---|---|
| `maxIdleConns` | 0 to 1024 (default 4) | Idle connections kept in all (0 is no limit) |
| `maxIdleConnsPerHost` | 0 to 1024 (default 4) | Idle connections kept for one host (0 is the Go default of 2, not no limit) |
| `maxConnsPerHost` | 0 to 1024 (default no limit) | Open connections to one host (0 is no limit) |
| `idleConnTimeout` | `0s` to `24h` (default `90s`) | How long an idle connection is kept (`0s` keeps it until the server closes it) |
| `tlsHandshakeTimeout`, `responseHeaderTimeout` | `0s` to `1m` | Waits of one request (defaults `10s`, `20s`; `0s` is no limit) |
| `expectContinueTimeout` | `0s` to `1m` | Wait for `100 Continue` (default none; `0s` sends the request body at once, without waiting) |
| `disableKeepAlives`, `forceAttemptHTTP2` | true or false (defaults `false`, `true`) | One connection for each request; HTTP/2 |
| `readBufferSize`, `writeBufferSize` | 0 to 1 MiB | Buffers of a connection (0 is the Go default) |

Every duration is a string such as `0s` or `2m`, and a number is an integer: a bare or quoted number for a duration and a quoted number for a count are refused. The retries stay with the relay, and no key changes the proxy, the dialer or the certificates.

## Credentials and permissions

With `accountKey` the relay signs requests with the shared key. Without it the relay uses the default Azure
credential chain (managed identity, workload identity, Azure CLI login); give that identity the role
`Storage Blob Data Reader` on the container or account. A connection string or SAS token is not accepted.

## How changes are picked up

The relay lists the prefix at every `flagSets.pollInterval`. A blob whose ETag did not change is not downloaded
again.

## Limits

- A removed blob removes its flags at the next poll.
- One source reads at most `flagSets.maxObjects` objects (default 20000) in a poll.
- An emulator on `http` needs `accountKey`.

Next: [Flag file format](../../configure-flags/create-flags.md).
