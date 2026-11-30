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

Flags are no longer read by the relay from a retriever. You publish them with
[`semaphore-cli publish`](../tooling/publish.md) to a store (an S3 bucket or a directory), and the relay polls a small
manifest in that store.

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

The same relay with Semaphore. The bootstrap file:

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
controlPlane:
  connection: control
  stateDir: /var/lib/semaphore/state
  manifest: {key: manifests/stable.yaml, pollInterval: 60s}
exporters:
  evals-archive: {kind: s3, connection: evals, path: evaluations/}
auth:
  adminKeys: [{fromEnv: ADMIN_KEY}]
```

The flags stay as they are. The old `flags.yaml` becomes the flag file `flags/flags.yaml` of the directory you publish:

<!-- docs-test: flags -->
```yaml
display-banner:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: disabled
```

The key of `authorizedKeys.evaluation` becomes the `apiKeys` of a flag set (`flagsets/web.yaml`):

```yaml
apiVersion: semaphore/v1
kind: FlagSet
flagSets:
  - name: web
    sources: [flags]
    apiKeys: [web-key]
```

Then publish and start the relay:

```shell
semaphore-cli publish ./flags-repo --config bootstrap.yaml
ADMIN_KEY=admin-key semaphore --config bootstrap.yaml
```

## Where each old setting went

| Old relay configuration | Semaphore |
|---|---|
| `retrievers`, `retriever` | A control plane store and `semaphore-cli publish`; see [control-plane polling](../concepts/control-plane-polling.md) |
| `pollingInterval` (milliseconds) | `controlPlane.manifest.pollInterval` (a duration such as `60s`, default `60s`) |
| `flagSets`, `flagSetRetriever` | [Flag-set documents](../concepts/flagset.md) in the store, with `sources` and `apiKeys` |
| `exporters`, `exporter` | `exporters`, a map of named exporters; the endpoint and credentials are in a named [connection](../concepts/connections.md); some keys change form, see [Exporter and notifier keys](#exporter-and-notifier-keys) |
| `notifiers`, `notifier` | `notifiers`, a map of named notifiers; use `webhookUrl` (not `slackWebhookUrl`) |
| `server.port`, `server.host` | `server.listeners` (default: one `api` listener on `:1031`) |
| `server.monitoringPort`, `monitoringPort` | A listener with the role `ops`. Without one, `/health`, `/info` and `/metrics` are served on the `api` listener, as the old relay did without a monitoring port |
| `server.unixSocketPath` | `server.unixSocketPath`, the same key (and `server.unixSocketMode`); it replaces `server.mode: unixsocket` |
| `authorizedKeys.admin` | `auth.adminKeys` |
| `authorizedKeys.evaluation` | `apiKeys` of each flag set |
| `logLevel`, `logFormat` | `observability.logging.level`, `observability.logging.format` |
| `evaluationContextEnrichment`, `environment` | `evaluation.contextEnrichment`, `evaluation.environment` |
| `enablePprof` | `server.ops.pprof.enabled` (needs an `ops` listener) |
| `hideBanner` | `server.hideBanner` |
| `ofrepEventStream` | `server.ofrepEventStream` |
| `openTelemetryOtlpEndpoint` | `observability.tracing.otlpEndpoint` |
| `persistentFlagConfigurationFile` | `controlPlane.stateDir`: a directory where the relay keeps the verified generation it serves, so a restart works while the store is down |
| `enableBulkMetricFlagNames` | `observability.metrics.perFlagLabels` |
| `enablePollingJitter` | `controlPlane.manifest.jitter`: always on, default `0.1` (`0` turns it off) |
| Environment variables (`LOGLEVEL`, `SERVER_PORT`, ...) | Only the `SEMAPHORE_*` variables of the [bootstrap file](../relay-proxy/bootstrap-config.md#environment-variables) |
| Restart or file change to change flags | A new generation of the manifest, applied in place without a restart |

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
2. Put your flag files in `flags/` and one flag-set document in `flagsets/` of a directory. Give each flag set the keys
   your applications use today.
3. Publish: `semaphore-cli publish ./flags-repo --config bootstrap.yaml`.
4. Start Semaphore next to the old relay and compare the answers of an evaluation. Change both listener addresses
   (`:1031` and `:1032` in the example) so that they differ from the ports of the old relay.
5. Move your dashboards and alerts to the `semaphore_` metrics. Keep `observability.metrics.legacyNames: true` until you
   are done.
6. Point the applications at Semaphore.

## Differences you can hit

- **Keys.** Every request needs a key. With no `authorizedKeys` the old relay was open. To stay open, publish a flag set
  with no `apiKeys`: see [public flags](../relay-proxy/bootstrap-config.md#public-flags).
- **Exporters and notifiers.** They belong to the whole relay: every exporter gets the events of every flag set. The old
  relay could set exporters and notifiers per flag set; Semaphore cannot. When teams must not receive each other's events, run one
  relay for each team.
- **Stores.** The relay reads from an S3 bucket, a directory, an HTTP server, Google Cloud Storage or Azure Blob Storage.
  The other retrievers (for example GitHub, GitLab, MongoDB, PostgreSQL and Redis) are not available in the relay yet.
  The Go module keeps all of them.
- **Flag file format.** `semaphore-cli publish` reads YAML and JSON flag files. A TOML flag file must be converted.
- **Changing flags.** A change reaches the relay only after `publish`. The relay does not watch a file on disk, and
  `SIGHUP` applies `auth.adminKeys` only.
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
- **Names.** A flag file is `flags/<name>.yaml`, `.yml` or `.json`, and a flag set has a `name`. Both match `^[a-z][a-z0-9-]{0,62}$`, and a name is used once in the whole published directory. `flags.goff.yaml` is refused: rename it `flags.yaml`.
- **Profiler.** The old relay started the pprof endpoints when `logLevel` was `debug`, even without `enablePprof`. Semaphore starts them only with `server.ops.pprof.enabled`.
- **Rules.** Some JsonLogic rules evaluate differently, see [JsonLogic behaviour changes](jsonlogic-3-11.md).
- **Providers.** A few provider behaviours are listed under the limits of [client compatibility](../relay-proxy/client-compatibility.md#limits).
