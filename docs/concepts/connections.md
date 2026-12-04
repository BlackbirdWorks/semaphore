# Connections

A **connection** is a named backend of the [bootstrap file](../relay-proxy/bootstrap-config.md): one S3 bucket, one
directory, one HTTP endpoint. The flag set sources and the exporters refer to it by name.

## Example

Two S3 connections, one on AWS and one on an S3 compatible store, and a flag set source that reads from the first:

```yaml
version: 2
connections:
  control:
    type: s3
    region: eu-west-1
    bucket: acme-flags
    credentials:
      type: assumeRole
      roleArn: arn:aws:iam::123456789012:role/semaphore-reader
  archive:
    type: s3
    endpoint: http://minio.internal:9000
    region: us-east-1
    bucket: acme-events
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: ARCHIVE_ACCESS_KEY_ID}
      secretAccessKey: {fromEnv: ARCHIVE_SECRET_ACCESS_KEY}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
```

## Settings you change

Every key, its default and its allowed values are in the [schema reference](../reference/schema.md). The usual ones:

| Key | What it does |
|---|---|
| `type` | `s3`, `file`, `http`, `github`, `gitlab`, `bitbucket`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `dynamodb`, `kinesis`, `sqs`, `redshift`, `redis` or `valkey`. A `redis` or `valkey` connection serves segments and flag sources (a `valkey` connection resolves its secrets at start, as `redis` does) |
| `region` | AWS region (required for AWS kinds) |
| `endpoint`, `pathStyle` | Point an S3 kind at an emulator or S3 compatible store |
| `credentials.type` | `chain` (default), `static`, `assumeRole` or `webIdentity` |
| `caBundleFile` | PEM file of extra certificate authorities, for a private store |
| `timeouts`, `retry` | Connect and request timeouts, retry attempts and backoff |

A `file` connection is described in [directory as flag source](directory-flag-source.md). Flag set sources use `s3`, `file`, `googleStorage`, `azureBlobStorage`, `http`, `github`, `gitlab` or `bitbucket` connections: see [Google Cloud Storage](../relay-proxy/flag-sources-gcs.md), [Azure Blob Storage](../relay-proxy/flag-sources-azure.md) [an HTTP server](../relay-proxy/flag-sources-http.md) [GitHub](../relay-proxy/flag-sources-github.md) [GitLab](../relay-proxy/flag-sources-gitlab.md) and [Bitbucket](../relay-proxy/flag-sources-bitbucket.md).

## Credentials

| Type | Use it for |
|---|---|
| `chain` (default) | The AWS default chain: environment, shared files, container and instance roles |
| `static` | Fixed `accessKeyId` and `secretAccessKey` (and `sessionToken`) |
| `assumeRole` | Assume `roleArn`; the source is the static keys when given, the chain otherwise |
| `webIdentity` | Assume `roleArn` with a web identity `tokenFile` |

- Use `fromEnv` or `fromFile` for secret values. A secret is never written to logs, errors or the status.
- Only `chain` (and `assumeRole` without source keys) reads the process environment. An invalid `AWS_*` variable
  makes such a connection fail to build, with an error that names the connection.
- Region and endpoint come from the connection only: `AWS_REGION`, `AWS_ENDPOINT_URL`, `AWS_PROFILE` and the shared
  config files are ignored.
- The requests of a connection use no proxy and ignore `AWS_CA_BUNDLE` (only the credential lookup of the `chain` type
  reads it): set `caBundleFile` for a private certificate authority.

## Reload

Connections are read at start. A change in the bootstrap file waits for a restart and is listed as `connections` in
`pendingRestart`. A `caBundleFile` is read when the connection is accepted: a missing, empty or certificate-less
file is refused.

## Request metric

`semaphore_s3_requests_total{connection,operation,result}` counts every HTTP attempt of a connection (a retried
request counts twice). `operation` is `get`, `list`, `head`, `put`, `delete` or `other`.

| `result` | HTTP outcome |
|---|---|
| `ok` | 2xx |
| `not_modified` | 304 to a conditional request, not a failure |
| `not_found` | 404 |
| `throttled` | 429 or a throttling error code such as `SlowDown` |
| `redirect` | any other 3xx (not followed) |
| `client_error` | any other 4xx |
| `server_error` | 5xx that is not a throttle |
| `error` | no usable answer: transport error, timeout, cancellation |
