# Flag sources

A flag source, also called a retriever, is a place the relay reads flag files from: a bucket, a directory, a Git
repository, a ConfigMap or a database. You name each place once as a connection in the
[bootstrap file](../../relay-proxy/bootstrap-config.md), then point `flags.sources` or `flagSets.sources` at it. A
flag file is a file of flag definitions, written as in [create flags](../../configure-flags/create-flags.md). A flag set
file names one flag set and its API keys; see [flag sources](../../relay-proxy/flag-sources.md).

## Example

One connection, one flag file in it, served as the flag set `default`:

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
```

The file `./store/flags/checkout.yaml`:

```yaml
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
```

## Every kind

| `type` | Reads from | Page |
|---|---|---|
| `s3` | An Amazon S3 bucket, MinIO or another S3-compatible store | [AWS S3](aws-s3.md) |
| `file` | A directory on the relay's disk | [File](file.md) |
| `http` | Files on an HTTP server | [HTTP](http.md) |
| `github` | Files of a GitHub repository branch | [GitHub](github.md) |
| `gitlab` | Files of a GitLab project branch | [GitLab](gitlab.md) |
| `bitbucket` | Files of a Bitbucket repository branch | [Bitbucket](bitbucket.md) |
| `googleStorage` | A Google Cloud Storage bucket | [Google Cloud Storage](google-cloud-storage.md) |
| `azureBlobStorage` | An Azure Blob Storage container | [Azure Blob Storage](azure-blob-storage.md) |
| `kubernetesConfigMap` | The data keys of a Kubernetes ConfigMap | [Kubernetes ConfigMap](kubernetes-configmap.md) |
| `redis` | String keys of a Redis server | [Redis](redis.md) |
| `valkey` | String keys of a Valkey server | [Valkey](valkey.md) |
| `mongodb` | A MongoDB collection | [MongoDB](mongodb.md) |
| `postgresql` | A PostgreSQL table | [PostgreSQL](postgresql.md) |
| `dynamodb` | A DynamoDB table | [DynamoDB](dynamodb.md) |

## Two ways to use a connection

- `flags.sources` names flag files. The relay serves them all as one flag set called `default`. Every kind works here.
- `flagSets.sources` names flag set files, one for each flag set, each with its own API keys. Every kind except
  `mongodb`, `postgresql` and `dynamodb` works here.

```yaml
flagSets:
  sources:
    - {connection: files, prefix: flagsets/}
```

How an entry names files:

| Kind | `flags.sources` | `flagSets.sources` |
|---|---|---|
| `s3`, `file`, `googleStorage`, `azureBlobStorage` | `prefix` or `key` | `prefix` only |
| `redis`, `valkey` | `prefix` or `key` | `prefix` or `key` |
| `http`, `github`, `gitlab`, `bitbucket`, `kubernetesConfigMap` | `key` only | `key` only |
| `mongodb`, `postgresql`, `dynamodb` | `key` only | not allowed |

A flag set file key ends in `.yaml`, `.yml` or `.json`; a flag file may also end in `.toml`.

## Settings every kind shares

| Key | Type | Default | Meaning |
|---|---|---|---|
| `flagSets.pollInterval` | duration | `60s` | Time between two polls of the stores, at least `1s` |
| `flagSets.maxObjects` | integer | `20000` | Most files the relay reads from one source in a poll |
| `connections.<name>.maxRequestsPerSecond` | integer | none | Caps the requests of one connection; a request over the cap waits for the next poll |

Secrets are never written in the file: use `{fromEnv: NAME}`, `{fromEnvB64: NAME}` (a base64 value) or
`{fromFile: PATH}`.

Next: [AWS S3](aws-s3.md).
