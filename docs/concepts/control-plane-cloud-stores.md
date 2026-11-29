# Control-plane Google Cloud Storage and Azure Blob Storage stores

> Status: the relay serves `GCSStore` and `AzureBlobStore` (in `internal/manifestreader`) when a connection is of
> `type: googleStorage` or `type: azureBlobStorage`. They serve the manifest, the flag files, the flag-set documents and
> the segment definitions, like the [file](control-plane-file-store.md), [HTTP](control-plane-http-store.md) and S3
> stores. Publishing (`semaphore-cli publish`, history, rollback, `promote`) is still S3 and file only, see
> [Publishing](#publishing).

## Configuration

```yaml
connections:
  gcs:
    type: googleStorage
    bucket: semaphore-control
    prefix: prod
    credentialsJson: {fromFile: /run/secrets/gcs-key.json}   # none: ambient credentials
    timeouts: {request: 30s}
  blobs:
    type: azureBlobStorage
    accountName: mystorageaccount
    container: control
    prefix: prod
    accountKey: {fromEnv: AZURE_STORAGE_KEY}                 # none: ambient credentials
controlPlane:
  connection: gcs
  manifest: {key: manifests/stable.yaml, channel: stable}
```

| Setting | Default | Meaning |
|---|---|---|
| `bucket` (Google) | required | The bucket |
| `accountName`, `container` (Azure) | required | The storage account and the container |
| `prefix` | none | A clean relative path put before every key: the manifest key `manifests/stable.yaml` is read at `prod/manifests/stable.yaml` |
| `endpoint` | the service | An emulator or a private endpoint. `https`, or `http` for a loopback host. Google: the JSON API address (`https://host/storage/v1/`). Azure: the blob service address, default `https://<accountName>.blob.core.windows.net` |
| `credentialsJson` (Google) | none | A [secret reference](../relay-proxy/bootstrap-config.md) to the key file of a service account |
| `accountKey` (Azure) | none | A secret reference to the shared key of the account |
| `timeouts.request` | `30s` | Bounds one read from the request to the last byte of the body, at most `10m` |

Rules:

- Credentials: with none given, the store uses the ambient credentials of the environment (Google application default
  credentials, the default Azure credential chain, which needs `https`). A secret that is set but resolves to nothing
  (an empty file) stops the relay at start; it never falls back to the ambient credentials. With a Google `endpoint` and
  no `credentialsJson` the requests carry no credentials (an emulator).
- Only a service account key file is accepted as `credentialsJson`; other kinds of credentials come from the environment.
- Secrets are never printed: not by the store, the connection, a dump of the configuration or an error.
- A key is a clean relative path of at most `1024` bytes (no `.`, `..`, empty or backslash elements), prefix included
  in the object name. Another key is refused as a denied read.
- Connection settings need a restart (`pendingRestart` lists `connections`), like every other connection.

## Change detection and its cost

The reader polls: once per interval it asks for the manifest with the validator it holds, and reads the objects only when
the manifest changed.

| Store | Validator (the `ETag` the reader holds) | Conditional read | An unchanged object costs |
|---|---|---|---|
| Google Cloud Storage | The generation of the object | `ifGenerationNotMatch` | One request, `304`, no body |
| Azure Blob Storage | The `ETag` of the blob | `If-None-Match` | One request, `304`, no body |

- The generation changes on every write of the content; a change of the metadata alone does not change it, so the
  metageneration is not used.
- An answer that holds the validator the request sent is "not modified" even when it is a `200` (the body is not read).
  A `304` to a request that sent no validator is an error: it proves nothing.
- Neither store lists or asks for the metadata of an object.
- An object version is read by its generation (Google) or version id (Azure). A version that does not exist is a missing
  object.
- Objects must be stored as they are, with no `Content-Encoding: gzip`: the service would send them decoded and the
  checksum of the manifest would not match.

## Errors

| Answer | Result |
|---|---|
| `404` for the object | Missing object |
| `404` for the bucket, `ContainerNotFound` | Denied: the configuration is wrong |
| `401`, `403`, other `4xx` | Denied, not retried until the configuration changes |
| `429`, and Azure `503 ServerBusy` | Retried, throttled; `Retry-After` is the wait the reader keeps, at most `5m` |
| `5xx`, `408`, network error, timeout | Retried |
| A body larger than the limit | Too large: the store never holds more than the limit and reads at most one byte past it |

The retries of the cloud libraries are off: the reader owns the retries and their [request budget](request-budget.md).

## Publishing

`semaphore-cli publish`, `history`, `rollback` and `promote` work on S3 (and a local directory) only; they do not use
the store interface yet. Until they do, write the published files to the bucket or the container with the tool of the
cloud (`gcloud storage cp`, `azcopy`, `az storage blob upload`) at the same keys, then write the manifest last.

## Tests

The stores pass the store and reader conformance suites against a fake of each API in the unit tests. The Azure store
also passes them against the Azurite emulator under the `docker` tag. There is no Google Cloud Storage emulator in the
repository, so that store is tested against the fake only.
