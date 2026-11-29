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
- Only a service account key file is accepted as `credentialsJson` (a file of another `type`, such as a workload
  identity configuration, is refused); other kinds of credentials come from the environment. Azure takes the shared key
  of the account or, without it, the default Azure credential chain (environment variables, workload identity, managed
  identity, the Azure CLI). A shared access signature (SAS) and a connection string are not accepted, so no token
  travels in a URL and no error, log line or status can hold one.
- The library of Google reads `STORAGE_EMULATOR_HOST` and would send every request to that host without credentials.
  The relay refuses to start while it is set: use `endpoint`.
- Where the requests go. `endpoint` is the only address the store connects to for objects: a redirect to another host,
  to a lower scheme or past three hops is refused (a credential is added to every request, a redirect included), and
  an `http` endpoint is connected to over a loopback address only (checked for the address that is dialled, not the
  name) and never through a proxy. An `https` endpoint uses the proxy variables of the environment (`HTTPS_PROXY`,
  `NO_PROXY`), unlike the [HTTP store](control-plane-http-store.md), which never uses a proxy: a host behind a
  corporate proxy has to reach the cloud through it.
- An `endpoint` sends the credentials to that address. With a Google `credentialsJson` the token goes there; with no
  key it goes nowhere. With Azure and no `accountKey`, the token of the ambient credentials goes to the `endpoint` (only
  over `https`): set an `endpoint` for a private endpoint or another cloud of Azure, never for an address you do not
  trust. The libraries fetch their tokens by themselves (the metadata server, the token endpoint of the key file, the
  authority host of Azure): the rules above do not cover those requests.
- Secrets are never printed: not by the store, the connection, a dump of the configuration or an error.
- A key is a clean relative path (no `.`, `..`, empty or backslash elements, valid UTF-8, no control character, no
  trailing dot, fewer than 254 slashes) and the whole object name, prefix included, is at most `1024` bytes. Another
  key is refused as a denied read before any request; the manifest key is checked when the file is loaded.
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
- An object stored with `Content-Encoding: gzip` is sent compressed by Google and decoded on the way, so the relay
  holds the bytes that were uploaded before the compression and the checksum of the manifest covers them. The size
  limit counts the decoded bytes, whatever the stored size: a small compressed object that grows past the limit is too
  large. An object that is a gzip file with no `Content-Encoding` is served as stored, and does not match the checksum.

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
One read is one request. The Google library would resume a body that broke with a second request that carries a
`Range` header; the store refuses that request, so the read fails as retryable and the reader decides. The Azure store
reads the body as it comes, with no resume. Errors name no address, key or token.

## Publishing

`semaphore-cli publish`, `history`, `rollback` and `promote` work on S3 (and a local directory) only; they do not use
the store interface yet. Until they do:

- Write the published files to the bucket or the container with the tool of the cloud (`gcloud storage cp`, `azcopy`,
  `az storage blob upload`) at the same keys, the objects first and the manifest last: a relay that reads the manifest
  finds every object it names. Do not compress the objects with `-z` or `--content-encoding` unless the checksum was
  made over the uncompressed bytes (see above).
- There is no history, no `rollback` and no `promote` on these stores: they are operations of the publisher. To go back,
  write the files of the earlier generation again, manifest last.
- Manifest signatures (`controlPlane.manifest.signatures.required`, in review as pull request 212) are written by the
  publisher next to the manifest as `<manifest key>.sig`. The relay reads that object through the same store, so a
  signature that is uploaded works, but the publisher cannot write it to these stores yet. To use `signatures.required`
  today, publish to a local directory with the signing options, then upload that directory with the tool of the cloud:
  the objects first, the `.sig` object next and the manifest last. Without that, leave `signatures.required` off for
  a relay that reads a Google or Azure store.

## Tests

The stores pass the store and reader conformance suites against a fake of each API in the unit tests. The Azure store
also passes them against the Azurite emulator under the `docker` tag. The Google store also passes the store suite
against `fake-gcs-server`, an in-process emulator that does not come from this repository (it checks the generation
and the version reads; it ignores `ifGenerationNotMatch`, which the store's rule for a `200` with the held generation
covers, and it cannot be told to fail, so faults are covered by the fake of this repository). No real service is
reachable from the tests: the answers of Google (`304` for `ifGenerationNotMatch`, the document of a missing bucket)
and of Azure (`304` for `If-None-Match`, `x-ms-error-code`) follow the documentation of the services and the source of
the libraries, not a live run.
