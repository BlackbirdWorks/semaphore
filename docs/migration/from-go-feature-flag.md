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
[flag sets from your buckets](../relay-proxy/flag-sources.md). There is no publish step. A manifest published with
[`semaphore-cli publish`](../tooling/publish.md) is the second way, see [two ways to run](../relay-proxy/direct-or-published.md).

- A `flagsets` entry of the old configuration becomes one flag set file.
- The top-level `retrievers` with `authorizedKeys` become one flag set file.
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
  sources:
    - {connection: control, prefix: flagsets/}
controlPlane:
  direct: {pollInterval: 60s}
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

The key of `authorizedKeys.evaluation` becomes the `apiKeys` of a flag set file, `flagsets/web.yaml` in the same bucket:

```yaml
apiKeys: [web-key]
flags:
  - key: flags/flags.yaml
```

Then start the relay:

```shell
ADMIN_KEY=admin-key semaphore --config bootstrap.yaml
```

To publish instead, the flag set is a document in the directory you publish:

```yaml
apiVersion: semaphore/v1
kind: FlagSet
flagSets:
  - name: web
    sources: [flags]
    apiKeys: [web-key]
```

and the bootstrap file has `controlPlane.connection` and `controlPlane.manifest` in place of `flagSets`. Then run
`semaphore-cli publish ./flags-repo --config bootstrap.yaml`.

## Where each old setting went

| Old relay configuration | Semaphore |
|---|---|
| `retrievers`, `retriever` | The flag files in a bucket (or a directory) and one flag set file that lists them; see [flag sets from your buckets](../relay-proxy/flag-sources.md) |
| `pollingInterval` (milliseconds) | `controlPlane.direct.pollInterval` (a duration such as `60s`, default `60s`); `controlPlane.manifest.pollInterval` for a published manifest |
| `flagSets`, `flagSetRetriever` | One flag set file for each entry, with `name`, `apiKeys` and `flags` (the retriever of the entry becomes a `key` or a `prefix` entry). A published manifest uses [flag-set documents](../concepts/flagset.md) |
| `exporters`, `exporter` | `exporters`, a map of named exporters; the endpoint and credentials are in a named [connection](../concepts/connections.md); some keys change form, see [Exporter and notifier keys](#exporter-and-notifier-keys) |
| `notifiers`, `notifier` | `notifiers`, a map of named notifiers; use `webhookUrl` (not `slackWebhookUrl`) |
| `server.port`, `server.host` | `server.listeners` (default: one `api` listener on `:1031`) |
| `server.monitoringPort`, `monitoringPort` | A listener with the role `ops`. Without one, `/health`, `/info` and `/metrics` are served on the `api` listener, as the old relay did without a monitoring port |
| `server.unixSocketPath` | `server.unixSocketPath`, the same key (and `server.unixSocketMode`); it replaces `server.mode: unixsocket` |
| `authorizedKeys.admin` | `auth.adminKeys` |
| `authorizedKeys.evaluation` | `apiKeys` of the flag set file |
| `logLevel`, `logFormat` | `observability.logging.level`, `observability.logging.format` |
| `evaluationContextEnrichment`, `environment` | `evaluation.contextEnrichment`, `evaluation.environment` |
| `enablePprof` | `server.ops.pprof.enabled` (needs an `ops` listener) |
| `hideBanner` | `server.hideBanner` |
| `ofrepEventStream` | `server.ofrepEventStream` |
| `openTelemetryOtlpEndpoint` | `observability.tracing.otlpEndpoint` |
| `persistentFlagConfigurationFile` | Nothing in the direct way: the relay keeps no flag data on disk and reads the sources again at start. Only the published way has `controlPlane.cacheDir`, an optional directory for the generation it serves |
| `enableBulkMetricFlagNames` | `observability.metrics.perFlagLabels` |
| `enablePollingJitter` | `controlPlane.direct.jitter` (or `controlPlane.manifest.jitter`): always on, default `0.1` (`0` turns it off) |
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
| `startWithRetrieverError` | No equivalent: the relay always starts and waits for the first manifest, see [Start](#differences-you-can-hit) |
| `studio`, `startAsAwsLambda`, `awsLambdaAdapter`, `awsApiGatewayBasePath`, `server.mode: lambda` | Removed with the AWS Lambda mode and the studio |
| `swagger`, `enableSwagger`, `host` (Swagger) | Removed with the Swagger UI |
| `disableVersionHeader` | Removed: the version header is always sent |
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

- Retrievers: `github`, `gitlab`, `bitbucket`, `configmap`, `mongodb`, `postgresql` and `redis` are not available in the relay yet; the Go module has them. The relay reads `s3`, `file`, `http`, `googleStorage` and `azureBlobStorage` stores.
- Exporters: every old kind is there. `redshift` is new in Semaphore.
- Notifiers: `slack`, `microsoftteams`, `discord` and `webhook` are the same kinds on both sides.

## Command line

| `GO Feature Flag` | Semaphore |
|---|---|
| `go-feature-flag --config=goff-proxy.yaml` | `semaphore --config bootstrap.yaml` |
| `go-feature-flag-cli evaluate`, `lint`, `generate manifest` | [`semaphore-cli`](../tooling/cli.md) `evaluate`, `lint`, `generate manifest` |
| none | `semaphore-cli publish`, `config validate` and `segment` |

Run `semaphore-cli config validate bootstrap.yaml` to check the file before you start the relay.

## Steps

1. Write the bootstrap file. Check it with `semaphore-cli config validate bootstrap.yaml`.
2. Keep your flag files where they are, or copy them into the bucket under a prefix of their own (`flags/`). Write one
   flag set file under another prefix (`flagsets/`) for each flag set, with the keys your applications use today.
3. If you want a published manifest instead, follow [two ways to run](../relay-proxy/direct-or-published.md).
4. Start Semaphore next to the old relay and compare the answers of an evaluation. Change both listener addresses
   (`:1031` and `:1032` in the example) so that they differ from the ports of the old relay.
5. Move your dashboards and alerts to the `semaphore_` metrics. Keep `observability.metrics.legacyNames: true` until you
   are done.
6. Point the applications at Semaphore.

## Differences you can hit

- **Keys.** Every request needs a key. With no `authorizedKeys` the old relay was open. To stay open, write a flag set
  file with no `apiKeys`: see [public flags](../relay-proxy/bootstrap-config.md#public-flags).
- **Exporters and notifiers.** They belong to the whole relay: every exporter gets the events of every flag set. The old
  relay could set exporters and notifiers per flag set; Semaphore cannot. When teams must not receive each other's events, run one
  relay for each team.
- **Stores.** The direct way reads from an S3 bucket or a directory. A published manifest can also be read from an HTTP
  server, Google Cloud Storage or Azure Blob Storage.
  The other retrievers (for example GitHub, GitLab, MongoDB, PostgreSQL and Redis) are not available in the relay yet.
  The Go module keeps all of them.
- **Flag file format.** Flag files are YAML, JSON or TOML for the direct way; `semaphore-cli publish` reads YAML and JSON only.
- **Per flag set settings.** A flag set file has a name, keys, flags and segments only: no per flag set retriever kind, polling interval, exporter or notifier.
- **Changing flags.** A change in the bucket reaches the relay at its next poll (default `60s`), with no restart. The
  relay does not watch a file on disk, and `SIGHUP` applies `auth.adminKeys` and `flagSets` only.
- **Start.** The relay stays up when the store is unreachable at the first start and retries with backoff. `/readyz`
  answers `503` with `waiting-for-manifest` until the first manifest is applied (or a verified copy in the state
  directory is loaded). There is no `startWithRetrieverError`.
- **Removed.** The `studio` key, the AWS Lambda mode, the Swagger UI (the OpenAPI document is in the repository, see [endpoints](../relay-proxy/endpoints.md#openapi-documentation)),
  the `user` request field (see [removal of `ffuser`](remove-ffuser.md)) and the option to turn off the
  version header (it is always sent).
- **Names.** Go imports, binaries and images changed, see [rename to Semaphore](rename-to-semaphore.md).
- **Metrics.** Some metrics were renamed, see [metric renames](metric-renames.md).
- **Log values.** `logFormat: logfmt` is `observability.logging.format: text`. The levels `dpanic`, `panic` and `fatal` are not accepted: use `error`. Write both in lower case.
- **Tracing sampler.** An old file with an OTLP endpoint and no sampler sampled every trace. The default of `observability.tracing.sampler` is `parentbased_always_off`: set `always_on` to keep the old behaviour.
- **Names.** A flag set `name` matches `^[a-z][a-z0-9-]{0,62}$`, and a name is used once in all sources; it defaults to the file name without its extension. A published flag file is `flags/<name>.yaml`, `.yml` or `.json` with the same rule, and `flags.goff.yaml` is refused: rename it `flags.yaml`.
- **Profiler.** The old relay started the pprof endpoints when `logLevel` was `debug`, even without `enablePprof`. Semaphore starts them only with `server.ops.pprof.enabled`.
- **Rules.** Some JsonLogic rules evaluate differently, see [JsonLogic behaviour changes](jsonlogic-3-11.md).
- **Providers.** A few provider behaviours are listed under the limits of [client compatibility](../relay-proxy/client-compatibility.md#limits).
