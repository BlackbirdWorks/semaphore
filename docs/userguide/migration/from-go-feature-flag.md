# Migrate from GO Feature Flag

For people who run a `GO Feature Flag` relay proxy and want to run Semaphore. Your applications and your flag files keep
working. What changes is how the relay is configured and where it reads its flags from.

## What keeps working

- OpenFeature providers (OFREP and the `GO Feature Flag` providers) and the OFREP endpoints.
- The flag file format, in YAML, JSON or TOML.
- The HTTP routes: `/v1/feature/...`, `/v1/allflags`, `/v1/data/collector`, `/ofrep/v1/...`. See
  [endpoints](../relay-proxy/endpoints.md).
- The old names, next to the new ones: the context key `gofeatureflag` (new: `semaphore`), the header
  `X-GOFEATUREFLAG-VERSION` (new: `X-SEMAPHORE-VERSION`) and the metadata `gofeatureflag_cacheable`.
- Metric names with the prefix `gofeatureflag_`, only with `observability.metrics.legacyNames: true`. The default prefix
  is `semaphore_`.
- API keys in the `X-API-Key` or `Authorization` header.

## What changes

The relay reads one [bootstrap file](../relay-proxy/bootstrap-config.md), given with `--config` or `SEMAPHORE_CONFIG`.
The old configuration file, the old environment variables and the keys `retrievers`, `flagSets` and `authorizedKeys`
are gone. A file in the old format is refused with `version 2 required`.

The relay reads flag files and flag set files from your buckets or a directory, see
[flag sources](../relay-proxy/flag-sources.md). It finds new, changed and removed files by itself, with no restart.

An old configuration:

```yaml
# goff-proxy.yaml
server:
  port: 1031
  monitoringPort: 1032
logLevel: info
pollingInterval: 60000
retrievers:
  - kind: s3
    bucket: acme-flags
    item: flags.yaml
exporters:
  - kind: s3
    bucket: acme-evals
    path: evaluations/
authorizedKeys:
  admin: [admin-key]
  evaluation: [web-key]
```

The same relay with Semaphore:

```yaml
version: 2
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: ":1032", role: ops}
observability:
  logging: {level: info}
connections:
  control: {type: s3, region: eu-west-1, bucket: acme-flags}
  evals: {type: s3, region: eu-west-1, bucket: acme-evals}
flagSets:
  pollInterval: 60s
  sources:
    - {connection: control, prefix: flagsets/}
exporters:
  evals-archive: {kind: s3, connection: evals, path: evaluations/}
auth:
  adminKeys: [{fromEnv: ADMIN_KEY}]
```

The flag file stays as it is. Put it in the bucket and name it in a flag set file `flagsets/web.yaml`:

```yaml
apiKeys: [web-key]
flags:
  - key: flags/flags.yaml
```

Start the relay and check the file first:

```shell
semaphore-cli config validate bootstrap.yaml
ADMIN_KEY=admin-key semaphore --config bootstrap.yaml
```

## Where each old setting went

| Old | Semaphore |
|---|---|
| `retrievers` | Flag files in a bucket or directory, listed by a flag set file |
| `pollingInterval` (milliseconds) | `flagSets.pollInterval` (a duration such as `60s`) |
| `flagSets` | One flag set file for each entry: `name`, `apiKeys`, `flags` |
| `exporters` | `exporters`, a map of named entries. The endpoint and credentials come from a named connection |
| `notifiers` | `notifiers`, a map of named entries. Use `webhookUrl`, not `slackWebhookUrl` |
| `server.port`, `server.monitoringPort` | `server.listeners`, one with `role: ops` for `/info`, `/metrics` and the admin API |
| `authorizedKeys.admin` | `auth.adminKeys` |
| `authorizedKeys.evaluation` | `apiKeys` of the flag set file |
| `logLevel`, `logFormat` | `observability.logging.level`, `observability.logging.format` (`logfmt` is now `text`) |
| `environment`, `evaluationContextEnrichment` | `evaluation.environment`, `evaluation.contextEnrichment` |
| `openTelemetryOtlpEndpoint` | `observability.tracing.otlpEndpoint` |
| `enablePollingJitter` | `flagSets.jitter`, always on, default `0.1` |
| Environment variables | Only `SEMAPHORE_*` variables |

Exporters and notifiers keep their `kind`. A `flushInterval` is now a duration (`60s`, not `60000`). Settings with no
equivalent are removed: `studio`, the AWS Lambda mode, Swagger, `fileFormat`, `startWithRetrieverError`,
`exporterCleanQueueInterval`. A strict reader refuses a key it does not know, so remove them.

## Differences you can hit

- Every request needs a key. For open access write a flag set file with no `apiKeys`, see
  [public flag sets](../relay-proxy/public-flag-sets.md).
- Exporters and notifiers belong to the whole relay, not to one flag set.
- The relay reads from S3, Google Cloud Storage, Azure Blob Storage, HTTP, GitHub, GitLab, Bitbucket, Kubernetes
  ConfigMap, Redis, MongoDB, PostgreSQL or a directory.
- A change in the bucket reaches the relay at its next poll, with no restart.
- The relay starts when the store is down and retries. `/readyz` answers `503` until each source has reported once.
- A date in a TOML flag file with no offset is read as UTC. `GO Feature Flag` reads it in the server's time zone.
- Without a sampler setting, tracing uses `parentbased_always_on`. The old default sampled every trace.
- The pprof routes start only with `server.ops.pprof.enabled`.
- The `user` request field is gone. Use `context`.
- Some metrics were renamed. Keep `legacyNames: true` until your dashboards are moved.

## Steps

1. Write the bootstrap file and check it with `semaphore-cli config validate`.
2. Put your flag files in the bucket and write a flag set file for each flag set.
3. Start Semaphore next to the old relay, on other ports, and compare answers.
4. Move dashboards and alerts to the `semaphore_` metrics.
5. Point your applications at Semaphore.

## Limits

- Per flag set exporters, notifiers and polling intervals do not exist. Run one relay for each team if you need them.
- The list of sources above is what the relay reads. Other retrievers exist only in the Go module.
