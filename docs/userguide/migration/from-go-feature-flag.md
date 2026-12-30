# Migrate from GO Feature Flag

For people who run a `GO Feature Flag` relay proxy and want to run Semaphore. Your applications and your flag files
keep working. What changes is how the relay is configured and where it reads its flags from.

## Steps

1. Pick a bucket (or directory) for the flag files. Upload the old flag file, for example `item: flags.yaml` of the
   bucket `acme-flags`, to the key `flags/flags.yaml`. The file itself does not change.
2. Write one flag set file for each flag set, for example `flagsets/web.yaml`. The file name is the flag set name.
   Upload it to the same bucket:

   ```yaml
   apiKeys: [<your-api-key>]
   flags:
     - key: flags/flags.yaml
   ```

3. Write the [bootstrap file](../relay-proxy/bootstrap-config.md) from the table below. The AWS credentials of an `s3`
   connection come from the default chain (environment, shared config, role) unless you set `credentials` with
   `fromEnv` references.
4. Check it: `semaphore-cli config validate bootstrap.yaml`.
5. Start Semaphore next to the old relay on other ports and compare answers:
   `semaphore --config bootstrap.yaml --listen :2031 --ops-listen :2032`.
6. Move dashboards and alerts to the `semaphore_` metrics, then point your applications at Semaphore.

## An old and a new configuration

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
notifiers:
  - kind: slack
    slackWebhookUrl: https://hooks.slack.com/services/XXX
authorizedKeys:
  admin: [<your-admin-key>]
  evaluation: [<your-api-key>]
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
notifiers:
  team-slack: {kind: slack, webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}}
auth:
  adminKeys: [{fromEnv: ADMIN_KEY}]
```

## Retriever kinds

Each old retriever `kind` becomes a connection with a `type`. The file or path it named is listed in a flag set file
as a `key` line. All settings are in [flag sources](../relay-proxy/flag-sources.md).

| Old `kind` | Connection `type` |
|---|---|
| `s3` | `s3` |
| `file` | `file` |
| `http` | `http` |
| `github`, `gitlab`, `bitbucket` | `github`, `gitlab`, `bitbucket` |
| `googleStorage` | `googleStorage` |
| `azureBlobStorage` | `azureBlobStorage` |
| `configmap` | `kubernetesConfigMap` |
| `mongodb`, `postgresql`, `redis` | `mongodb`, `postgresql`, `redis` |

`valkey` and `dynamodb` are also available as connection types.

## Where each old setting went

| Old | Semaphore |
|---|---|
| `retrievers` | Connections, and flag files listed by a flag set file |
| `pollingInterval` (milliseconds) | `flagSets.pollInterval` (a duration such as `60s`) |
| `flagSets` | One flag set file for each entry. The file name is the name. Keys: `apiKeys`, `flags` |
| `exporters`, `notifiers` | A map of named entries with the same `kind`. Credentials come from a connection or `fromEnv` |
| `slackWebhookUrl` | `webhookUrl` |
| `server.port`, `server.monitoringPort` | `server.listeners`, or the `--listen` and `--ops-listen` flags |
| `authorizedKeys.admin` | `auth.adminKeys` |
| `authorizedKeys.evaluation` | `apiKeys` of the flag set file |
| `logLevel`, `logFormat` | `observability.logging.level`, `observability.logging.format` (`logfmt` is now `text`) |
| `environment`, `evaluationContextEnrichment` | `evaluation.environment`, `evaluation.contextEnrichment` |
| `openTelemetryOtlpEndpoint` | `observability.tracing.otlpEndpoint` |
| `enablePollingJitter` | `flagSets.jitter`, default `0.1` |
| Environment variables | Only `SEMAPHORE_*` variables |

A `flushInterval` is a duration (`60s`, not `60000`). Remove settings with no equivalent: `studio`, the AWS Lambda
mode, `fileFormat`, `startWithRetrieverError`, `exporterCleanQueueInterval`. A file in the old format is
refused with `version 2 required`.

## What keeps working

- OpenFeature providers and the routes `/ofrep/v1/...`. The routes `/v1/feature/...`, `/v1/allflags` and
  `/v1/data/collector`, which GO Feature Flag providers call, need `server.inProcessEvaluation: true`, see
  [endpoints](../relay-proxy/endpoints.md). API keys go in the `X-API-Key` or `Authorization` header.
- The flag file format, in YAML, JSON or TOML.
- The names `gofeatureflag` (context key), `X-GOFEATUREFLAG-VERSION` and `gofeatureflag_` metrics (with
  `observability.metrics.legacyNames: true`). Use `semaphore`, `X-SEMAPHORE-VERSION` and `semaphore_` in new code.

## Differences you can hit

- Every request needs a key. For open access write a flag set file with `public: true` (and no `apiKeys`), see
  [public flag sets](../relay-proxy/public-flag-sets.md).
- Exporters and notifiers belong to the whole relay, not to one flag set. Run one relay for each team if you need more.
- The relay starts when the store is down and retries. `/readyz` answers `503` until each source has reported once.
- A date with no time zone is UTC in YAML, JSON and TOML. GO Feature Flag refuses it in JSON, in YAML (`T` form) and in a quoted TOML string, and reads a bare TOML date-time in the zone of the server. A TOML flag with two keys for one field that differ only in case
  (`variation` and `Variation`) is refused. Without a sampler setting, tracing uses `parentbased_always_on`.
- The pprof routes start only with `server.ops.pprof.enabled`.
- The `user` request field is gone. Use `evaluationContext` (`key`, `custom`) on the `/v1` routes and `context` on the
  OFREP routes.

Next: [relay getting started](../relay-proxy/getting-started.md).
