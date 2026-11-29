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

- **Credentials.**
  - With none given, the store uses the ambient credentials of the environment: Google application default
    credentials, or the default Azure credential chain (which needs `https`).
  - A secret that is set but resolves to nothing (an empty file) stops the relay at start. It never falls back to the
    ambient credentials.
  - With a Google `endpoint` and no `credentialsJson` the requests carry no credentials (an emulator).
- **Accepted credential kinds.**
  - Google: only a service account key file is accepted as `credentialsJson`. A file of another `type`, such as a
    workload identity configuration, is refused. Other kinds of credentials come from the environment.
  - Azure: the shared key of the account or, without it, the default Azure credential chain (environment variables,
    workload identity, managed identity, the Azure CLI).
  - Azure: a shared access signature (SAS) and a connection string are not accepted, so no token travels in a URL and
    no error, log line or status can hold one.
- **Google environment variables.**
  - The library of Google reads `STORAGE_EMULATOR_HOST` and would send every request to that host without
    credentials. The relay refuses to start while it is set: use `endpoint`.
  - The library also reads `GOOGLE_CLOUD_UNIVERSE_DOMAIN` and, with no `endpoint`, would send the requests and the
    token to `storage.<that domain>`. The relay refuses to start while it is set to anything but `googleapis.com`
    and no `endpoint` is given.
  - With an `endpoint` the variable changes nothing of where requests go.
- **Where the requests go.** `endpoint` is the only address the store connects to for objects.
  - A redirect to another host, to a lower scheme or past three hops is refused (a credential is added to every
    request, a redirect included).
  - An `http` endpoint is connected to over a loopback address only (checked for the address that is dialled, not the
    name) and never through a proxy.
  - An `https` endpoint uses the proxy variables of the environment (`HTTPS_PROXY`, `NO_PROXY`), unlike the
    [HTTP store](control-plane-http-store.md), which never uses a proxy: a host behind a corporate proxy has to reach
    the cloud through it.
  - The connection is TLS 1.2 or later and checked against the trust store of the host (the Go variables
    `SSL_CERT_FILE` and `SSL_CERT_DIR` are honoured). There is no setting for another certificate authority.
- **Credentials and `endpoint`.** An `endpoint` sends the credentials to that address.
  - Google with a `credentialsJson`: the token goes there. With no key it goes nowhere.
  - Azure with no `accountKey`: the token of the ambient credentials goes to the `endpoint` (only over `https`).
    Set an `endpoint` for a private endpoint or another cloud of Azure, never for an address you do not trust.
  - A `WWW-Authenticate` challenge in an answer of the store is ignored: it can neither make the store ask for a
    token for another resource nor send a request again.
- **Token requests.** The libraries fetch their tokens with their own client, not with the transport above.
  - That client follows the proxy variables and the redirects of the standard library, and these requests are not
    limited to the `endpoint`.
  - They go to the hosts below, which no answer of the store can change.
  - Google, `credentialsJson`: the `token_uri` of the key file receives the signed assertion.
    - The relay refuses a key file whose `token_uri` is not `https` on `googleapis.com` or `accounts.google.com`
      (or an address on the loopback, for an emulator of the token endpoint), so a key file that was altered cannot
      send the assertion elsewhere.
    - The key file's `universe_domain` is honoured, but a universe other than `googleapis.com` makes the library
      refuse every request unless `GOOGLE_CLOUD_UNIVERSE_DOMAIN` names the same universe (and an `endpoint` is given,
      see above).
    - `client_x509_cert_url` and the other fields are not used.
  - Google, ambient credentials (no `credentialsJson`, no `endpoint`):
    - `GOOGLE_APPLICATION_CREDENTIALS` names the credentials file. Unlike `credentialsJson` it may be of any type,
      including a workload identity configuration that reads a file, a URL or a program of its own for a token.
    - The well-known file of `gcloud` is read when the variable is not set.
    - The metadata server is the last resort (`http://169.254.169.254`, plain http by design, at the address of
      `GCE_METADATA_HOST` when that is set).
    - `GOOGLE_API_USE_CLIENT_CERTIFICATE` and `GOOGLE_API_USE_MTLS_ENDPOINT` can move the requests, when there is no
      `endpoint`, to Google's mTLS host. The transport of the store holds no client certificate. With an `endpoint`
      they change nothing.
    - With an `endpoint` and no `credentialsJson` the library still looks for ambient credentials when it starts (a
      file read, and possibly a probe of the metadata server) but never sends them.
  - Google, telemetry:
    - The metrics export of the Google library (`GCP_STORAGE_GO_ENABLE_OTEL_METRICS`) is turned off in the store.
    - The tracing variable `GO_STORAGE_DEV_OTEL_TRACING` makes the library read the bucket metadata in the
      background, through the same transport and the same `endpoint`, as a second request.
  - Azure, no `accountKey`: the default Azure credential chain reads these variables: `AZURE_TENANT_ID`,
    `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_CLIENT_CERTIFICATE_PATH`, `AZURE_USERNAME`, `AZURE_PASSWORD`,
    `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_TOKEN_CREDENTIALS`, `IDENTITY_ENDPOINT`, `IDENTITY_HEADER`, `MSI_ENDPOINT`,
    `IMDS_ENDPOINT` and the Kubernetes token proxy variables.
    - `AZURE_AUTHORITY_HOST` (https only) is the host that receives the client secret or certificate.
    - The managed identity endpoint is plain http at `169.254.169.254` or at the address of `IDENTITY_ENDPOINT`.
    - The chain can run the Azure CLI (`az`) and the Azure Developer CLI (`azd`) of the host.
    - With an `accountKey` none of these is read.
  - The relay only takes these variables from its own environment: treat who can set them as who can choose where
    the credentials go.
- **Secrets** are never printed: not by the store, the connection, a dump of the configuration or an error.
- **Keys.** A key is a clean relative path.
  - It has no `.`, `..`, empty or backslash elements, is valid UTF-8, has no control character and no trailing dot,
    and has fewer than 254 slashes.
  - The whole object name, prefix included, is at most `1024` bytes.
  - Another key is refused as a denied read before any request. The manifest key is checked when the file is loaded.
- **Restart.** Connection settings need a restart (`pendingRestart` lists `connections`), like every other connection.

## Change detection and its cost

The reader polls: once per interval it asks for the manifest with the validator it holds, and reads the objects only when
the manifest changed.

| Store | Validator (the `ETag` the reader holds) | Conditional read | An unchanged object costs |
|---|---|---|---|
| Google Cloud Storage | The generation of the object | `ifGenerationNotMatch` | One request, `304`, no body |
| Azure Blob Storage | The `ETag` of the blob | `If-None-Match` | One request, `304`, no body |

- The generation changes on every write of the content. A change of the metadata alone does not change it, so the
  metageneration is not used.
- An answer that holds the validator the request sent is "not modified" even when it is a `200` (the body is not read).
- A `304` to a request that sent no validator is an error: it proves nothing.
- Neither store lists or asks for the metadata of an object.
- An object version is read by its generation (Google) or version id (Azure). A version that does not exist is a missing
  object.
- An object stored with `Content-Encoding: gzip` is sent compressed by Google and decoded on the way:
  - The relay holds the bytes that were uploaded before the compression, and the checksum of the manifest covers them.
  - The size limit counts the decoded bytes, whatever the stored size: a small compressed object that grows past the
    limit is too large.
  - An object that is a gzip file with no `Content-Encoding` is served as stored, and does not match the checksum.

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

- One read is one request.
- The Google library would resume a body that broke with a second request that carries a `Range` header. The store
  refuses that request, so the read fails as retryable and the reader decides.
- The Azure store reads the body as it comes, with no resume.
- Errors name no address, key or token.

## Publishing

`semaphore-cli publish`, `history`, `rollback` and `promote` work on S3 (and a local directory) only; they do not use
the store interface yet. Until they do:

- Write the published files to the bucket or the container with the tool of the cloud (`gcloud storage cp`, `azcopy`,
  `az storage blob upload`) at the same keys.
  - Write the objects first and the manifest last: a relay that reads the manifest finds every object it names.
  - Do not compress the objects with `-z` or `--content-encoding` unless the checksum was made over the uncompressed
    bytes (see above).
- There is no history, no `rollback` and no `promote` on these stores: they are operations of the publisher.
  - To go back, write the files of the earlier generation again, manifest last.
- Manifest signatures (`controlPlane.manifest.signatures.required`, in review as pull request 212):
  - The publisher writes them next to the manifest as `<manifest key>.sig`.
  - The relay reads that object through the same store, so a signature that is uploaded works.
  - The publisher cannot write it to these stores yet.
  - To use `signatures.required` today, publish to a local directory with the signing options, then upload that
    directory with the tool of the cloud: the objects first, the `.sig` object next and the manifest last.
  - Without that, leave `signatures.required` off for a relay that reads a Google or Azure store.

## Tests

The stores pass the store and reader conformance suites against a fake of each API in the unit tests.

- The Azure store also passes them against the Azurite emulator under the `docker` tag.
- The Google store also passes the store suite against `fake-gcs-server`, an in-process emulator that does not come
  from this repository.
  - It checks the generation and the version reads.
  - It ignores `ifGenerationNotMatch`, which the store's rule for a `200` with the held generation covers.
  - It cannot be told to fail, so faults are covered by the fake of this repository.
- No real service is reachable from the tests. The answers of Google (`304` for `ifGenerationNotMatch`, the document
  of a missing bucket) and of Azure (`304` for `If-None-Match`, `x-ms-error-code`) follow the documentation of the
  services and the source of the libraries, not a live run.
