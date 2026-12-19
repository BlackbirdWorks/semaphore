# Migrate from GO Feature Flag

For people who run a `GO Feature Flag` relay proxy today and want to run Semaphore. Your applications and your flag
files keep working. What changes is how the relay is configured and where it reads its flags from.

An agent that converts a configuration file uses [Converting a `GO Feature Flag` configuration (for agents)](goff-config-conversion.md).

## What keeps working

- OpenFeature providers (OFREP and the `GO Feature Flag` providers) and the OFREP endpoints. See
  [client compatibility](../relay-proxy/client-compatibility.md).
- The flag file format and the HTTP paths: `/v1/feature/...`, `/v1/allflags`, `/v1/data/collector`, `/ofrep/v1/...`.
- The legacy names, next to the Semaphore names (the full table is in [rename to Semaphore](rename-to-semaphore.md)):
  - Evaluation context key `gofeatureflag`, next to `semaphore`.
  - Response header `X-GOFEATUREFLAG-VERSION`, next to `X-SEMAPHORE-VERSION`.
  - OFREP metadata `gofeatureflag_cacheable`, next to `semaphore_cacheable`.
  - Metric prefix `gofeatureflag_`, only with `observability.metrics.legacyNames: true`; the default prefix is `semaphore_`.
- API keys in the `X-API-Key` or `Authorization` header, and one flag set for each group of keys.

## What changes

The relay reads one [bootstrap file](../relay-proxy/bootstrap-config.md) (`--config` or `SEMAPHORE_CONFIG`). The old
configuration file (`goff-proxy.yaml` and the folders it was searched in), the `GOFF` environment variables and the
keys `retrievers`, `flagSets` and `authorizedKeys` are gone. `exporters` and `notifiers` stay as keys, with a new
format: a map of named entries. A file in the old format is refused with
`version 2 required`.

The relay no longer reads flags through a retriever of the configuration. It reads flag files and **flag set files**
from your S3 buckets (or a directory), the way GO Feature Flag read its retrievers: see
[flag sets from your buckets](../relay-proxy/flag-sources.md). There is no extra step: you write the files.

- A `flagsets` entry of the old configuration becomes one flag set file.
- The top-level `retrievers` with `authorizedKeys` (no `flagsets`) become the `flags` section of the bootstrap file: one
  flag set, `default`, with no flag set file. Each retriever is an entry of `flags.sources` and `authorizedKeys.evaluation`
  is `flags.apiKeys`; with none the flag set is public, as before.
- The relay finds new, changed and removed files by itself, with no restart.

An old relay configuration:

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

The same relay with Semaphore. The bootstrap file names the bucket and where the flag set files are:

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

The flags stay as they are. The old `flags.yaml` stays a flag file of the bucket, at the key `flags/flags.yaml`:

<!-- docs-test: flags -->
```yaml
display-banner:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: disabled
```

The old file has no `flagsets`, so the plain form is enough: the `flags` section of the bootstrap file names the flag file
and the key, and no flag set file is written:

```yaml
flags:
  sources:
    - {connection: control, key: flags/flags.yaml}
  apiKeys: [web-key]
```

With several flag sets, or when each team needs its own key, write flag set files instead. The key of
`authorizedKeys.evaluation` then becomes the `apiKeys` of a flag set file, `flagsets/web.yaml` in the same bucket:

```yaml
apiKeys: [web-key]
flags:
  - key: flags/flags.yaml
```

Then start the relay:

```shell
ADMIN_KEY=admin-key semaphore --config bootstrap.yaml
```

## Where each old setting went

| Old relay configuration | Semaphore |
|---|---|
| `retrievers`, `retriever` | The flag files in a bucket (or a directory) and one flag set file that lists them; see [flag sets from your buckets](../relay-proxy/flag-sources.md) |
| `pollingInterval` (milliseconds) | `flagSets.pollInterval` (a duration such as `60s`, default `60s`) |
| `flagSets`, `flagSetRetriever` | One flag set file for each entry, with `name`, `apiKeys` and `flags` (the retriever of the entry becomes a `key` or a `prefix` entry). See [flag sets](../concepts/flagset.md) |
| `exporters`, `exporter` | `exporters`, a map of named exporters; the endpoint and credentials are in a named [connection](../concepts/connections.md); some keys change form, see [Exporter and notifier keys](#exporter-and-notifier-keys) |
| `notifiers`, `notifier` | `notifiers`, a map of named notifiers; use `webhookUrl` (not `slackWebhookUrl`) |
| `server.port`, `server.host` | `server.listeners` (default: one `api` listener on `:1031`) |
| `server.monitoringPort`, `monitoringPort` | A listener with the role `ops`. It serves `/info`, `/metrics` and the admin API (and the health and the probes, which the main port serves as well). Without one the first three are not served (the old relay served some on the main port): they answer `404`; `/health` and the probes stay on the main port |
| `server.unixSocketPath` | `server.unixSocketPath`, the same key (and `server.unixSocketMode`); it replaces `server.mode: unixsocket` |
| `authorizedKeys.admin` | `auth.adminKeys` |
| `authorizedKeys.evaluation` | `apiKeys` of the flag set file |
| `logLevel`, `logFormat` | `observability.logging.level`, `observability.logging.format` |
| `evaluationContextEnrichment`, `environment` | `evaluation.contextEnrichment`, `evaluation.environment` |
| `enablePprof` | `server.ops.pprof.enabled` (needs an `ops` listener) |
| `hideBanner` | `server.hideBanner` |
| `ofrepEventStream` | `server.ofrepEventStream` |
| `openTelemetryOtlpEndpoint` | `observability.tracing.otlpEndpoint` |
| `persistentFlagConfigurationFile` | Nothing is needed: the relay keeps no flag data on disk and reads the sources again at start. `cacheDir` is an optional directory for what it serves, for a restart while the bucket is down |
| `enableBulkMetricFlagNames` | `observability.metrics.perFlagLabels` |
| `enablePollingJitter` | `flagSets.jitter`: always on, default `0.1` (`0` turns it off) |
| Environment variables (`LOGLEVEL`, `SERVER_PORT`, ...) | Only the `SEMAPHORE_*` variables of the [bootstrap file](../relay-proxy/bootstrap-config.md#environment-variables) |
| Restart or file change to change flags | Write the file in the bucket: the relay applies it in place at its next poll, without a restart |

## Settings that have no equivalent

A strict loader refuses a key it does not know, so remove each of these from the file.

| Old setting | What happens in Semaphore |
|---|---|
| `otel.*` | No keys. Tracing starts when `observability.tracing.otlpEndpoint` or `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Use `observability.tracing.serviceName` for `otel.service.name` and `observability.tracing.sampler` for `otel.traces.sampler`. `otel.exporter.otlp.protocol` and the headers follow the `OTEL_EXPORTER_OTLP_*` variables. There is no key for `otel.sdk.disabled` and `otel.resource.attributes` |
| `jaeger.*` | No equivalent: the remote Jaeger sampler is not available. Pick a `sampler` of `observability.tracing` |
| `disableFlagDetailsInStream` | No equivalent: the change streams always carry the flag definitions |
| `exporterCleanQueueInterval` | No equivalent: an exporter holds at most `maxEventInMemory` events and `overflowPolicy` says what happens beyond that |
| `fileFormat` | No equivalent: flag files are read from `flags/` as YAML or JSON, see [Differences you can hit](#differences-you-can-hit) |
| `disableNotifierOnInit` | No equivalent key |
| `envVariablePrefix` | No equivalent: the environment variables are the `SEMAPHORE_*` ones |
| `startWithRetrieverError` | No equivalent: the relay is not ready until every source was read once and exits at `startTimeout` otherwise, see [Start](#differences-you-can-hit) |
| `studio`, `startAsAwsLambda`, `awsLambdaAdapter`, `awsApiGatewayBasePath`, `server.mode: lambda` | Removed with the AWS Lambda mode and the studio |
| `swagger`, `enableSwagger`, `host` (Swagger) | Removed with the Swagger UI |
| `disableVersionHeader` | `server.versionHeader: false`: the headers stay on by default, as GO Feature Flag sends them, and the ops listener always sends them |
| `version` | Not a setting of the old relay. The `version: 2` of the bootstrap file is the file format and is required |
| `listen`, `apiKeys` (top level) | The deprecated forms of `server.port` and of `authorizedKeys`: use `server.listeners` and the `apiKeys` of a flag set |

## Exporter and notifier keys

An exporter or notifier keeps its `kind` and most keys, but a few change form:

- `flushInterval` was a number of milliseconds (`60000`). It is now a duration string (`60s`).
- `projectID` and `datasetID` are `projectId` and `datasetId`.
- The AWS endpoint, region and credentials of an exporter (`s3`, `kinesis`, `sqs`) move to the `connection` it names.
- The notifier key of a Slack webhook is `webhookUrl`; `slackWebhookUrl` is refused.
- `retriever` and `notifier` (singular) are gone; every list is now a map of named entries.

## Kinds that exist on one side only

- Retrievers: The `redis` retriever is the `redis` connection, see [Redis](../relay-proxy/flag-sources-redis.md). The `postgresql` retriever is the `postgresql` connection, see [PostgreSQL](../relay-proxy/flag-sources-postgresql.md). The `mongodb` retriever is the `mongodb` connection, see [MongoDB](../relay-proxy/flag-sources-mongodb.md). The `configmap` retriever is the `kubernetesConfigMap` connection, see [Kubernetes ConfigMap](../relay-proxy/flag-sources-kubernetes-configmap.md).
- Exporters: every old kind is there. `redshift` is new in Semaphore.
- Notifiers: `slack`, `microsoftteams`, `discord` and `webhook` are the same kinds on both sides.

## Command line

| `GO Feature Flag` | Semaphore |
|---|---|
| `go-feature-flag --config=goff-proxy.yaml` | `semaphore --config bootstrap.yaml` |
| `go-feature-flag-cli evaluate`, `lint`, `generate manifest` | [`semaphore-cli`](../tooling/cli.md) `evaluate`, `lint`, `generate manifest` |
| none | `semaphore-cli config validate` and `segment` |

Run `semaphore-cli config validate bootstrap.yaml` to check the file before you start the relay.

## Steps

1. Write the bootstrap file. Check it with `semaphore-cli config validate bootstrap.yaml`.
2. Keep your flag files where they are, or copy them into the bucket under a prefix of their own (`flags/`). Write one
   flag set file under another prefix (`flagsets/`) for each flag set, with the keys your applications use today.
3. Start Semaphore next to the old relay and compare the answers of an evaluation. Change both listener addresses
   (`:1031` and `:1032` in the example) so that they differ from the ports of the old relay.
4. Move your dashboards and alerts to the `semaphore_` metrics. Keep `observability.metrics.legacyNames: true` until you
   are done.
5. Point the applications at Semaphore.

## Differences you can hit

- **Keys.** Every request needs a key. With no `authorizedKeys` the old relay was open. To stay open, write a flag set
  file with no `apiKeys`: see [public flags](../relay-proxy/bootstrap-config.md#public-flags).
- **Exporters and notifiers.** They belong to the whole relay: every exporter gets the events of every flag set. The old
  relay could set exporters and notifiers per flag set; Semaphore cannot. When teams must not receive each other's events, run one
  relay for each team.
- **Stores.** The relay reads from an S3 bucket, a Google Cloud Storage bucket, an Azure Blob Storage container, an
  HTTP server (one URL for each flag set file), a GitHub repository, a GitLab project or a Bitbucket repository (one path for each flag set file), a Kubernetes ConfigMap (its data keys), a Redis server (its keys) or a directory, and flag files from a MongoDB collection or a PostgreSQL table.
  The other retrievers (for example none today) are not available in the relay yet.
  The Go module keeps all of them.
- **Dates.** A date without a time zone is UTC in YAML, JSON and TOML (`2030-01-01T12:00:00` is `2030-01-01T12:00:00Z`; a date alone is midnight UTC). GO Feature Flag refuses it in JSON, in YAML (`T` form) and in a quoted TOML string, reads `2030-01-01 12:00:00` in YAML as UTC, and reads a bare TOML date-time without an offset in the time zone of the server. A date with a zone is the same instant in both.
- **Flag file format.** Flag files are YAML, JSON or TOML. A TOML flag with two keys for one field that differ only in case (`variation` and `Variation`) is refused: `flag "f": the keys "variation" and "Variation" name the same field and differ only in case`.
- **Per flag set settings.** A flag set file has a name, keys, flags and segments only: no per flag set retriever kind, polling interval, exporter or notifier.
- **Changing flags.** A change in the bucket reaches the relay at its next poll (default `60s`), with no restart. The
  relay does not watch a file on disk, and `SIGHUP` applies `auth.adminKeys` and `flagSets` only.
- **Start.** The relay is not ready while a store has never been read: `/readyz` answers `503` with
  `waiting-for-flag-sets` while a source has not answered and `flag-source-unread` after a failed first read. When
  `startTimeout` (one minute) passes with a source never read, the relay exits with status 1 (a source whose flag sets
  the cache directory restored counts as read). Each flag set is served as
  soon as its own source has loaded. There is no `startWithRetrieverError`.
- **Removed.** The `studio` key, the AWS Lambda mode, the Swagger UI (the OpenAPI document is in the repository, see [endpoints](../relay-proxy/endpoints.md#openapi-documentation)),
  the `user` request field (see [removal of `ffuser`](remove-ffuser.md)) and the name of the option to turn off the
  version header (it is `server.versionHeader: false`).
- **Names.** Go imports, binaries and images changed, see [rename to Semaphore](rename-to-semaphore.md).
- **Metrics.** Some metrics were renamed, see [metric renames](metric-renames.md).
- **Log values.** `logFormat: logfmt` is `observability.logging.format: text`. The levels `dpanic`, `panic` and `fatal` are not accepted: use `error`. Write both in lower case.
- **Tracing sampler.** An old file with an OTLP endpoint and no sampler sampled every trace. With no `observability.tracing.sampler` and no `OTEL_TRACES_SAMPLER` the default is `parentbased_always_on`: a request that has no parent is sampled, and a request whose parent is not sampled is not. Set `always_on` to also sample those.
- **Names.** A flag set `name` matches `^[a-z][a-z0-9-]{0,62}$`, and a name is used once in all sources; it defaults to the file name without its extension.
- **Profiler.** The old relay started the pprof endpoints when `logLevel` was `debug`, even without `enablePprof`. Semaphore starts them only with `server.ops.pprof.enabled`.
- **Rules.** Some JsonLogic rules evaluate differently, see [JsonLogic behaviour changes](jsonlogic-3-11.md).
- **Providers.** A few provider behaviours are listed under the limits of [client compatibility](../relay-proxy/client-compatibility.md#limits).
