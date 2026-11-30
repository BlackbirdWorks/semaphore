# Control-plane Google Cloud Storage and Azure Blob Storage stores

These stores read the manifest and its objects from a Google Cloud Storage bucket (`type: googleStorage`) or an Azure
Blob Storage container (`type: azureBlobStorage`).

## Example

```yaml
version: 2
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

## Credentials

- With no key given, the store uses the ambient credentials of the environment: Google application default
  credentials, or the default Azure credential chain.
- A secret that is set but resolves to nothing (an empty file) stops the relay at start. It never falls back to the
  ambient credentials.
- Google: `credentialsJson` must be a service account key file. A file of another `type`, such as a workload identity
  configuration, is refused; use the ambient credentials for those. Its `token_uri` must be `https` on `googleapis.com`
  or `accounts.google.com` (or a loopback address, for an emulator).
- Azure: the shared key of the account, or the default credential chain. A shared access signature and a connection
  string are not accepted, so no token travels in a URL.
- Secrets are never printed: not by the store, a dump of the configuration or an error.

## Security rules

- The relay refuses to start while `STORAGE_EMULATOR_HOST` is set: the Google library would send every request to that
  host without credentials. Use `endpoint`.
- The relay refuses to start while `GOOGLE_CLOUD_UNIVERSE_DOMAIN` is set to anything but `googleapis.com` and no
  `endpoint` is given.
- `endpoint` is the only address the store connects to for objects. A redirect to another host, to a lower scheme or
  past three hops is refused. An `http` endpoint is connected to over a loopback address only.
- An `endpoint` receives the credentials. Google with a `credentialsJson`: the token goes there. Azure with no
  `accountKey`: the ambient token goes there (only over `https`). Set an `endpoint` only for an address you trust.
- A `WWW-Authenticate` challenge in an answer is ignored.
- `https` endpoints use the proxy variables of the environment (`HTTPS_PROXY`, `NO_PROXY`), unlike the
  [HTTP store](control-plane-http-store.md). TLS 1.2 or later, checked against the trust store of the host
  (`SSL_CERT_FILE` and `SSL_CERT_DIR` are honoured). There is no setting for another certificate authority.
- Token requests of the cloud libraries use their own client and are not limited to the `endpoint`. With no
  `accountKey`, Azure sends the client secret or certificate to `AZURE_AUTHORITY_HOST` (https only). The relay takes
  these variables from its own environment: treat who can set them as who can choose where credentials go.

## Keys

A key is a clean relative path: no `.`, `..`, empty or backslash elements, valid UTF-8, no control character, no
trailing dot, fewer than 254 slashes. The whole object name, prefix included, is at most `1024` bytes. Another key is
refused as a denied read before any request. The manifest key is checked when the file is loaded.

## Change detection

The reader sends a conditional read of the manifest every poll interval; an unchanged object costs one request with a
`304` and no body. Google uses the generation of the object (`ifGenerationNotMatch`), Azure the `ETag`
(`If-None-Match`). Neither store lists objects. A version that does not exist is a missing object.

An object stored with `Content-Encoding: gzip` is decoded by Google on the way. The checksum of the manifest covers the
bytes that were uploaded, and the size limit counts the decoded bytes. Do not compress the objects with `-z` or
`--content-encoding` unless the checksum was made over the uncompressed bytes.

## Errors

| Answer | Result |
|---|---|
| `404` for the object | Missing object |
| `404` for the bucket, `ContainerNotFound` | Denied: the configuration is wrong |
| `401`, `403`, other `4xx` | Denied, not retried until the configuration changes |
| `429`, and Azure `503 ServerBusy` | Retried, throttled; `Retry-After` is the wait the reader keeps, at most `5m` |
| `5xx`, `408`, network error, timeout | Retried |
| A body larger than the limit | Too large |

The retries of the cloud libraries are off: the reader owns the retries and their [request budget](control-plane-polling.md#request-budget).
Errors name no address, key or token.

## Publishing

`semaphore-cli publish`, `history`, `rollback` and `promote` work on S3 and a local directory only. For these stores:

- Write the files to the bucket or container with the tool of the cloud (`gcloud storage cp`, `azcopy`,
  `az storage blob upload`) at the same keys: the objects first and the manifest last.
- There is no history, `rollback` or `promote`. To go back, write the files of the earlier generation again, manifest
  last.
- Manifest signatures (`controlPlane.manifest.signatures.required`): the publisher cannot write the `.sig` object to
  these stores yet. Publish to a local directory with the signing options, then upload it: the objects, then the
  `.sig` object, then the manifest. Otherwise leave `signatures.required` off for a relay that reads these stores.

See [control-plane polling](control-plane-polling.md) for limits, failures and the state directory.
