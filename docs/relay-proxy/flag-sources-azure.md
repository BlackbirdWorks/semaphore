# Flag sets from Azure Blob Storage

The relay can read its flag set files and flag files from an Azure Blob Storage container, the way it reads them from
S3. Use a connection of type `azureBlobStorage`. How the relay finds and serves the files is the same as for S3: see
[flag sets from your buckets](flag-sources.md). The connection can also be the source of `flags.sources` in the
same way as an S3 connection.

- You add, change and remove flag sets by writing and deleting blobs. No restart.
- The relay lists the prefix of a source. A blob whose ETag did not change is not downloaded again.
- A blob that is written again with the same bytes has a new ETag: the relay reads it once more and finds it unchanged.
- Folder blobs are not flag set files and are skipped: a name that ends in `/` and the directory entries of an account
  with a hierarchical namespace.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the container again.

## Example

```yaml
version: 2
connections:
  azure:
    type: azureBlobStorage
    accountName: acmeflags
    container: flags
    prefix: team-a                              # optional: every key lives below team-a/
    accountKey: {fromEnv: AZURE_STORAGE_KEY}    # optional: see Credentials
    maxRequestsPerSecond: 20                    # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: azure, prefix: flagsets/}    # lists team-a/flagsets/ in the container
```

A flag set file `team-a/flagsets/checkout.yaml` in the container is written as in [flag sets from your buckets](flag-sources.md#the-flag-set-file):

```yaml
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml                    # team-a/flags/checkout.yaml in the container
```

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `accountName` | required | The storage account |
| `container` | required | The name of the container |
| `prefix` | none | A folder put before every key. The prefix of a source and the keys of a flag set file are below it |
| `accountKey` | none | The shared key of the account, as a secret: `{fromEnv: NAME}` or `{fromFile: PATH}` |
| `endpoint` | `https://<accountName>.blob.core.windows.net` | The address of the blob service, for an emulator or a private endpoint, see [Emulator](#emulator) |
| `timeouts.request` | `30s` | The longest one request may take, at most `10m` |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

## Credentials

- With `accountKey` the relay signs its requests with the shared key of the account.
- Without it the relay uses the default Azure credential chain of its environment (a managed identity, a workload
  identity, the Azure CLI login).
- An emulator on `http` needs `accountKey`: without one the request is refused and nothing is sent. A custom `https`
  `endpoint` (a private endpoint) works with or without a key; without one the default Azure credential chain is used,
  and its token is sent to that endpoint.
- A connection string and a shared access signature (SAS) token are not settings. Use the account key, or an identity.
- The key is never written to a log, an error, `/info` or a trace.

The identity needs to list and read blobs of the container. With a managed identity, give it the role
`Storage Blob Data Reader` on the container or the account. The shared key needs no role.

## Emulator

Point `endpoint` at the account of the emulator, for example [Azurite](https://github.com/Azure/Azurite):

```yaml
version: 2
connections:
  azure:
    type: azureBlobStorage
    accountName: devstoreaccount1
    container: flags
    endpoint: http://127.0.0.1:10000/devstoreaccount1
    accountKey: {fromEnv: AZURITE_KEY}          # the well known key of Azurite
flagSets:
  sources:
    - {connection: azure, prefix: flagsets/}
```

`endpoint` must be `https`, or `http` for a loopback address. It carries no user, query or fragment: a shared access
signature in the address is refused.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

The relay logs `the pass failed` with the reason, keeps the last good flag sets and tries again at the next poll. The
message `object store access refused` means the identity lacks the role `Storage Blob Data Reader`, or the `accountKey`
is wrong. The message `the bucket or container does not exist` means `container`, `accountName` or `endpoint` is wrong.
See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `azureBlobStorage` retriever reads one blob (`accountName`, `accountKey`, `container`, `object`,
`serviceURL`). Here `serviceURL` is `endpoint`, and each object is a `key` entry of a flag set file. See
[the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
