# Flag sources

A flag source is a place where the relay reads flag files from. You name it once as a connection in the
[bootstrap file](bootstrap-config.md), then point `flags.sources` or `flagSets.sources` at it. The relay looks again
at every `flagSets.pollInterval` (60 seconds by default) and serves what changed. You add, change and remove flags by
changing files.

## Example

Two sources: flag files in a bucket, and flag set files in a directory.

```yaml
version: 2
connections:
  bucket:
    type: s3
    bucket: acme-flags
    region: us-east-1
  local: {type: file, path: ./store}
flags:
  sources:
    - {connection: bucket, prefix: flags/}
flagSets:
  sources:
    - {connection: local, prefix: flagsets/}
```

## Every kind

| `type` | Required settings | Secrets | How you name files |
|---|---|---|---|
| `s3` | `region`; `bucket`; `endpoint` and `pathStyle: true` for MinIO or an emulator | `credentials` (default chain, role or static keys) | `prefix` or `key` |
| `file` | `path` | none | `prefix` or `key` |
| `http` | `url` | `headers` | `key` for each file |
| `github` | `repositorySlug` (`owner/repo`); `branch` (`main`) | `githubToken` | `key` for each file |
| `gitlab` | `repositorySlug`; `branch` (`main`) | `gitlabToken` | `key` for each file |
| `bitbucket` | `repositorySlug`; `branch` (`main`) | `bitbucketToken` | `key` for each file |
| `googleStorage` | `bucket` | `credentialsJson` (default credentials if unset) | `prefix` or `key` |
| `azureBlobStorage` | `accountName`, `container` | `accountKey` | `prefix` or `key` |
| `kubernetesConfigMap` | `namespace`, `configMap` | token file or `kubeconfig` | `key` for each file |
| `redis` | `addresses` | `password` | `prefix` or `key` |
| `valkey` | `addresses` | `password` | `prefix` or `key` |
| `mongodb` | `uri`, `database` | `uri` | `key: <collection>.json` (flags only) |
| `postgresql` | `uri` | `uri` | `key: <table>.json` (flags only) |
| `dynamodb` | `region` | `credentials` | `key: <file>.json` (flags only) |

A source that cannot be listed (`http`, `github`, `gitlab`, `bitbucket`, `kubernetesConfigMap`) needs one `key` line
for each flag set file. To add or remove such a file, edit the bootstrap file and send `SIGHUP`.

The `prefix or key` column is for `flags.sources`. In `flagSets.sources`, `s3`, `file`, `googleStorage` and
`azureBlobStorage` take `prefix` only and refuse `key`.

## Minimal connections

Every secret is a reference, never a value. This file passes `semaphore-cli config validate`.

```yaml
version: 2
connections:
  s3: {type: s3, region: us-east-1, bucket: acme-flags}
  minio:
    type: s3
    endpoint: http://127.0.0.1:9000
    region: us-east-1
    bucket: flags
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: MINIO_ACCESS_KEY}
      secretAccessKey: {fromEnv: MINIO_SECRET_KEY}
  dir: {type: file, path: ./store}
  web: {type: http, url: "https://flags.example.com/"}
  gh: {type: github, repositorySlug: acme/flags, githubToken: {fromEnv: GITHUB_TOKEN}}
  gl: {type: gitlab, repositorySlug: acme/flags, gitlabToken: {fromEnv: GITLAB_TOKEN}}
  bb: {type: bitbucket, repositorySlug: acme/flags, bitbucketToken: {fromEnv: BITBUCKET_TOKEN}}
  gcs: {type: googleStorage, bucket: acme-flags}
  azure: {type: azureBlobStorage, accountName: acme, container: flags, accountKey: {fromEnv: AZURE_KEY}}
  cm: {type: kubernetesConfigMap, namespace: default, configMap: flags}
  cache: {type: redis, addresses: ["redis:6379"], password: {fromEnv: REDIS_PASSWORD}}
  vk: {type: valkey, addresses: ["valkey:6379"], password: {fromEnv: VALKEY_PASSWORD}}
  docs: {type: mongodb, uri: {fromEnv: MONGODB_URI}, database: flags}
  sql: {type: postgresql, uri: {fromEnv: POSTGRES_URI}}
  ddb: {type: dynamodb, region: us-east-1}
flags:
  sources:
    - {connection: s3, prefix: flags/}
    - {connection: gh, key: flags/checkout.yaml}
    - {connection: docs, key: flags.json}
```

## Flag set files

A flag set file turns flag files into a named flag set with its own API keys. The file name is the name of the flag
set. It is YAML or JSON (flag files may also be TOML).

```yaml
apiKeys: [<your-api-key>]
flags:
  - key: flags/checkout.yaml
  - connection: bucket
    prefix: flags/team-a/
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | file name without extension | Name of the flag set |
| `segments[]` | list | none | Segments files, with the same `connection`, `prefix` and `key` as `flags[]` |
| `apiKeys` | list of strings | none | Keys that select this flag set. Required unless `public: true`; `null`, empty, and non-string entries are refused |
| `public` | bool | `false` | Set `true` to serve the flag set without an API key ([public flag sets](public-flag-sets.md)). Cannot be combined with `apiKeys` |
| `flags[].connection` | string | the source's connection | Where to read the flag files. Whoever can write a flag set file can serve flags from any connection in the bootstrap file, publicly if the file sets `public: true`. Limit who can write, or run separate relays |
| `flags[].key` | string | none | One flag file |
| `flags[].prefix` | string | none | Every flag file below it, in key order |

## Limits

- A flag set file may not be named `default`.
- A flag set file with missing, `null`, empty, wrong-type, or conflicting `apiKeys`/`public` settings is rejected at once with an `error` line, counted in `config.flagSources.invalidCount`, never served as public, and drops any previously served keys or public access immediately.
- When two files claim the same name or API key, the source listed first wins and the other file is invalid.
- A bad file never stops the others. Other bad edits (such as an unreadable or invalid flag file) keep serving the last good version of the flag set.
- A source that cannot be reached at start does not stop the relay. Its flag sets appear when it answers.
- With a `cacheDir`, a restart serves the saved copy at once.

Every kind has its own page in the [flag sources](../integrations/retrievers/README.md) section.

Next: [flag format](../configure-flags/create-flags.md) and [security](security.md).
