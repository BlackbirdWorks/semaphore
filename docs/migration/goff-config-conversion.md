# Converting a `GO Feature Flag` configuration (for agents)

This page is for a coding agent. The agent gets a `GO Feature Flag` relay proxy configuration and must produce a
working Semaphore configuration, and tell its user what could not be converted. Follow the steps in order. Do not
guess a key: if this page has no row for a field, report it as not converted.

- The Semaphore configuration is the [bootstrap file](../relay-proxy/bootstrap-config.md). Earlier notes called it
  configuration version 2. The `GO Feature Flag` format is its version 1 relay proxy configuration.
- A human overview of the same move is [Migrate from `GO Feature Flag`](from-go-feature-flag.md). This page does not
  repeat it.
- In this page "the old relay" is the `GO Feature Flag` relay proxy.

## Purpose and how to use this page

Inputs the agent needs:

- The old configuration file (YAML, JSON or TOML). It is `goff-proxy.yaml` by default and is searched in `./`,
  `/goff/` and `/etc/opt/goff/`.
- The environment variables of the old relay. They override the file. See [environment variables and command line](#environment-variables-and-command-line).
- The command line of the old relay. It has one flag: `--config`.
- The flag files, or the means to download them: a path, a bucket, a URL, a repository.
- The answers to the questions in [conversion procedure](#conversion-procedure) that the files cannot give (a region, a bucket
  for the new flag files).

Outputs the agent must produce:

- `bootstrap.yaml`: the Semaphore bootstrap file.
- The files the relay reads, in a bucket or a directory: `flags/` with the flag files and `flagsets/` with one flag
  set file for each flag set (see [flag sets from your buckets](../relay-proxy/flag-sources.md)).
- The list of manual steps (what the agent cannot do: create a bucket, set a variable, upload the files).
- The list of dropped settings (what has no equivalent).
- The report of [report template](#report-template).

What changes in shape, in one table:

| Old relay | Semaphore |
|---|---|
| One file with the retrievers, exporters, notifiers and keys | A bootstrap file (relay, connections, exporters, notifiers, admin keys) and flag set files (the flags and the keys of each flag set) in a bucket or a directory |
| The relay polls each retriever for the flag file | The relay polls the buckets named in `flagSets.sources`, finds the flag set files and serves them. Nobody runs a command to deploy flags: you write the files |
| Exporters, notifiers and polling per flag set | Exporters, notifiers and polling belong to the whole relay |
| The flag file is YAML, JSON or TOML | A flag file is YAML, JSON or TOML, and a flag set name matches `^[a-z][a-z0-9-]{0,62}$` |
| Roll back by restoring the old flag file or version | Put the old file back in the bucket (turn on S3 versioning to keep old versions): the relay picks it up at the next poll |

## Conversion procedure

Work through the steps in this order. Each step names the table that holds its rules.

1. **Collect the old configuration.**
   - Read the file. Apply the environment variables over it: a variable overrides the file. The rules are in
     [environment variables and command line](#environment-variables-and-command-line).
   - If the file has `envVariablePrefix`, read the variables with that prefix.
2. **Pick the form.** The old relay uses the first that applies:
   - `flagsets` is not empty: the **flag-sets form**. Ignore the top-level `retriever`, `retrievers`, `exporter`,
     `exporters`, `notifier`, `notifiers` and `authorizedKeys.evaluation`: the old relay ignores them too.
   - Else `studio.url` is set: not supported, see [table 4](#table-4-settings-that-load-flag-sets-remotely).
   - Else `flagSetRetriever.kind` is set: not supported as a live source, see
     [table 4](#table-4-settings-that-load-flag-sets-remotely).
   - Else the **single form**: the top-level `retriever` and `retrievers` make one flag set.
3. **Server.** Convert with [table 1](#table-1-the-relay-and-its-server).
4. **Flag sources.** For each retriever, find the flag file. An `s3`, `googleStorage`, `azureBlobStorage`, `http` or `file` retriever is read where it is; any other
   kind is downloaded to `flags/`. Convert with [table 5](#table-5-retrievers-the-flag-sources). The flag file content
   does not change, see [the flag file format](#the-flag-file-format).
5. **Where the files live.** Write `connections` and `flagSets` (`sources` and the polling keys). Choose the store as in
   [Where the files live](#where-the-files-live).
6. **Flag sets and keys.** Write one flag set file for each flag set. Use the rules of
   [Flag sets](#flag-sets) and [API keys](#api-keys).
7. **Admin keys.** Convert `authorizedKeys.admin` to `auth.adminKeys`, see [API keys](#api-keys).
8. **Exporters.** Convert with [table 6](#table-6-exporters).
9. **Notifiers.** Convert with [table 7](#table-7-notifiers).
10. **Telemetry and logging.** Convert with [table 2](#table-2-logging-telemetry-and-the-rest).
11. **The rest.** Convert every other field with [table 1](#table-1-the-relay-and-its-server),
    [table 2](#table-2-logging-telemetry-and-the-rest) and [table 3](#table-3-polling-and-flag-set-settings).
12. **Check the completeness.** Every field of the old file must be in the converted file, in the manual steps or in
    the dropped list. A field that is in none of them is a mistake.
13. **Validate** with [validation](#validation).
14. **Report** with [report template](#report-template).

Rules for every step:

- Write only keys that this page or the [schema reference](../reference/schema.md) names. The loader refuses an
  unknown key.
- A secret is never written inline. The loader refuses `endpointUrl: https://...` with `inline secret not allowed`.
  Write `{fromEnv: NAME}` and add `NAME` to the manual steps. `fromFile: PATH` and `fromEnvB64: NAME` also work.
- A duration is a string: `60s`, not `60000`.
- A value is converted, not only its key. See [Table 9](#table-9-value-conversions) and
  [Table 10](#table-10-kafka-settings-with-enumerated-values).
- A value with no counterpart is not written and not guessed. Leave the key out and report the old key and value.
- Names (connections, exporters, notifiers, listeners, flag sets, flag files) match `^[a-z][a-z0-9-]{0,62}$`. Use
  lower case and hyphens. The name `default` is reserved for connections, exporters, notifiers and listeners.
- Report each rename of a name that the user chose (a flag set `Web` becomes `web`).

### The flag file format

A flag file of the old relay loads unchanged. Evidence:

- The flag fields are the same: `variations`, `targeting`, `bucketingKey`, `defaultRule`, `experimentation`,
  `scheduledRollout`, `trackEvents`, `disable`, `version`, `metadata`.
- `semaphore-cli lint` accepted every YAML flag file in the old repository's examples and test data, and a JSON and
  two TOML files.
- The flag schema of Semaphore has one addition: the rule key `onError`, for segments. A file without it is valid.

What differs is where the relay finds the file:

| Old relay | Semaphore | What the agent does |
|---|---|---|
| Any file name, for example `flags.goff.yaml` | Any key with the extension `.yaml`, `.yml`, `.json` or `.toml`, named by a `key` entry of a flag set file | Keep the name, or copy the file to `flags/flags.yaml` |
| `fileFormat: toml` and `.toml` files | A TOML flag file is read as it is | Keep it. Report nothing |
| One file read from a URL, bucket, repository, ... | One flag file in the bucket or the directory of `flagSets.sources` | An `s3`, `googleStorage`, `azureBlobStorage`, `redis`, `http` or `file` location is read in place. For other kinds, download the file once and report that the relay no longer reads the old location |
| Several retrievers, a later one overrides an earlier one | `flags: [a, b]` of the flag set file: a later entry wins on a duplicate flag key | Keep the order |
| A flag set `name` | `name` of the flag set file, or its file name without the extension | Match `^[a-z][a-z0-9-]{0,62}$`; a flag set name is used once in all sources |

Keep flag files out of the prefix of `flagSets.sources`: every YAML or JSON file below it is read as a flag set file.

### Where the files live

The relay reads the flag set files and the flag files from `s3`, `googleStorage`, `azureBlobStorage`, `redis`, `http`, `github`, `gitlab`, `bitbucket` or `file` connections. Pick them with this rule:

| The old relay read flags from | Use | Keys |
|---|---|---|
| A `file` retriever | A `file` connection on the directory that holds the flag file (or a copy of it) | `connections.<name>.type: file`, `connections.<name>.path` |
| An `s3` retriever | An `s3` connection on the same bucket: the flag file is read in place | `connections.<name>.type: s3`, `connections.<name>.region`, `connections.<name>.bucket` |
| A `googleStorage` retriever | A `googleStorage` connection on the same bucket: the flag file is read in place | `connections.<name>.type: googleStorage`, `connections.<name>.bucket`, see [Google Cloud Storage](../relay-proxy/flag-sources-gcs.md) |
| An `azureBlobStorage` retriever | An `azureBlobStorage` connection on the same container: the flag file is read in place | `connections.<name>.type: azureBlobStorage`, `connections.<name>.accountName`, `connections.<name>.container`, see [Azure Blob Storage](../relay-proxy/flag-sources-azure.md) |
| A `redis` retriever | A `redis` connection on the same server: the keys are read in place. One flag for each key (the layout of GO Feature Flag) is a `flagFiles` entry of the connection, one flag set file for each key is a `key` or `prefix` of `flagSets.sources` | `connections.<name>.type: redis`, `connections.<name>.addresses`, `connections.<name>.flagFiles`, see [Redis](../relay-proxy/flag-sources-redis.md) |
| An `http` retriever | An `http` connection on the base URL: the flag file is read in place, by its path as `key`. A server cannot be listed: name each flag set file in `flagSets.sources[].key`. The key must end in `.yaml`, `.yml` or `.json` (the format is taken from the extension) and cannot carry a query string: a URL such as `/api/flags` or `/flags?env=prod` needs a URL with an extension. As in GO Feature Flag, a file that the server stops answering (404, 401, 403, 5xx) keeps its last flags | `connections.<name>.type: http`, `connections.<name>.url`, see [HTTP server](../relay-proxy/flag-sources-http.md) |
| A `github` retriever | A `github` connection on the same repository and branch: the flag file is read in place, by its path as `key`. A repository cannot be listed: name each flag set file in `flagSets.sources[].key`, and commit it to the repository. The key must end in `.yaml`, `.yml` or `.json` (`.toml` for a flag file). As in GO Feature Flag, a file that GitHub stops answering keeps its last flags | `connections.<name>.type: github`, `connections.<name>.repositorySlug`, `connections.<name>.branch`, see [GitHub](../relay-proxy/flag-sources-github.md) |
| A `gitlab` retriever | A `gitlab` connection on the same project and branch: the flag file is read in place, by its path as `key`. A project cannot be listed: name each flag set file in `flagSets.sources[].key`, and commit it to the project. The key must end in `.yaml`, `.yml` or `.json` (`.toml` for a flag file). As in GO Feature Flag, a file that GitLab stops answering keeps its last flags | `connections.<name>.type: gitlab`, `connections.<name>.repositorySlug`, `connections.<name>.branch`, see [GitLab](../relay-proxy/flag-sources-gitlab.md) |
| A `bitbucket` retriever | A `bitbucket` connection on the same repository and branch (Bitbucket Cloud): the flag file is read in place, by its path as `key`. A repository cannot be listed: name each flag set file in `flagSets.sources[].key`, and commit it to the repository. The key must end in `.yaml`, `.yml` or `.json` (`.toml` for a flag file). As in GO Feature Flag, a file that Bitbucket stops answering keeps its last flags | `connections.<name>.type: bitbucket`, `connections.<name>.repositorySlug`, `connections.<name>.branch`, see [Bitbucket](../relay-proxy/flag-sources-bitbucket.md) |
| Any other kind | Download the flag file to an `s3` bucket or a directory. Ask the user which | |

- `connections.<name>.region` is required for `s3`. The old relay had no such key: ask the user, or read `AWS_REGION`.
- AWS credentials stay on the default chain (`connections.<name>.credentials.type: chain`). Write nothing for them.
- Single form: write the `flags` section. Flag-sets form: write `flagSets.sources`, one entry with the connection and the
  `prefix` that holds the flag set files (`flagsets/`). Keep the flag files under another prefix (`flags/`).
- The old `pollingInterval` becomes `flagSets.pollInterval`, see [table 3](#table-3-polling-and-flag-set-settings).
- Add the manual step: create the bucket or directory, put the files in it, and give the relay `s3:ListBucket` and
  `s3:GetObject`.

### Flag sets

Write one flag set file for each flag set, in `flagsets/` of the source: `flagsets/<name>.yaml`.

**Single form** (no `flagsets`). Write the `flags` section of the bootstrap file: one flag set, `default`, with no flag set
file. Each retriever is an entry of `flags.sources` (a `key`, or a `prefix` for a directory of flag files), in the old
order, and `authorizedKeys.evaluation` and the deprecated top-level `apiKeys` are `flags.apiKeys`:

```yaml
flags:
  sources:
    - {connection: control, key: flags/flags.yaml}
  apiKeys: [web-key]
```

With no key the flag set is public, as the old relay was. The old single form as a flag set file `flagsets/main.yaml`
is also valid, with the table below:

| Old relay | Flag set file |
|---|---|
| `retriever` first, then `retrievers` in order | `flags`: one entry for each retriever, in that order |
| `authorizedKeys.evaluation` and the deprecated top-level `apiKeys` | `apiKeys`: both lists, without duplicates |
| No `authorizedKeys.evaluation` and no `apiKeys` | No `apiKeys`: the flag set is public, see [API keys](#api-keys) |
| (no name) | The file name `main.yaml`: the name is `main` |

**Flag-sets form** (`flagsets`). Write one flag set file for each old entry:

| Old relay (`flagsets[]`) | Flag set file |
|---|---|
| `name` | `name`, or the file name: lower case with hyphens. No name: `set-1`, `set-2`, ... |
| `apiKeys` | `apiKeys` |
| `retriever`, `retrievers` | `flags`, in order. Two flag sets that read the same location name the same flag file |
| `exporter`, `exporters`, `notifiers`, `notifier` | Moved to the relay: see [table 6](#table-6-exporters) and [table 7](#table-7-notifiers) |
| `pollingInterval`, `enablePollingJitter`, `evaluationContextEnrichment`, `environment`, ... | Moved to the relay: see [table 3](#table-3-polling-and-flag-set-settings) |

The flag set file, in YAML:

```yaml
apiKeys: [my-key]
flags:
  - key: flags/flags.yaml
```

A flag entry is `key` (a file of the same connection), `connection` with `key` (a file of another connection of the
bootstrap file) or `prefix` (every flag file below it). The full reference is in
[flag sets from your buckets](../relay-proxy/flag-sources.md#the-flag-set-file).

## Mapping tables

Status values:

| Status | Meaning |
|---|---|
| `same` | The same key, the same value |
| `renamed` | Another key or another unit or spelling, the same meaning |
| `restructured` | The setting moves to another place or another shape |
| `not supported` | Semaphore has no equivalent. Drop the field and report it |
| `not needed` | Nothing to write: the behaviour is built in, or the field is not used |

The first column names the field as the old relay reads it. A field of a flag set (`flagsets[]`) has the same name as
the top-level field, with the prefix `flagsets[].` (for example `flagsets[].pollingInterval`). A key in a list is
written with `[]` (`retrievers[].kind`). The singular `retriever`, `exporter` and `notifier` take the same keys as the
list entries.

### Table 1: the relay and its server

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `server.port` | `server.listeners[].address` | Listener `{name: api, address: ":<port>"}`. Default `1031` in both | restructured |
| `listen` | `server.listeners[].address` | Deprecated form of `server.port`. Same rule | restructured |
| `server.host` | `server.listeners[].address` | The address is `<host>:<port>`. Default host `0.0.0.0` is `:<port>` | restructured |
| `host` | `server.listeners[].address` | In the old relay this key is the Swagger host, not the bind host. See `swagger.host` | not supported |
| `server.monitoringPort` | `server.listeners[].address` | A second listener `{name: ops, address: ":<port>", role: ops}`. It serves `/info`, `/metrics` and the admin API, and the health and the probes too (the main port serves those always). Without it the first three are not served | restructured |
| `monitoringPort` | `server.listeners[].address` | Deprecated form of `server.monitoringPort`. Same rule | restructured |
| `server.mode` | | `http` is the default: write nothing | not needed |
| `server.mode: unixsocket` | `server.unixSocketPath` | Set the path. Drop `mode`. The path is absolute and at most 90 bytes. Write no `api` listener | restructured |
| `server.unixSocketPath` | `server.unixSocketPath` | Same key. `server.unixSocketMode` (default `0660`) is new | same |
| `server.mode: lambda` | | The AWS Lambda mode does not exist. Tell the user to run the relay as a process or a container | not supported |
| `startAsAwsLambda` | | Same as `server.mode: lambda` | not supported |
| `server.awsLambdaAdapter`, `awsLambdaAdapter` | | Lambda mode only | not supported |
| `server.awsApiGatewayBasePath`, `awsApiGatewayBasePath` | | Lambda mode only. Put the path prefix in the reverse proxy | not supported |
| `ofrepEventStream.baseUrl` | `server.ofrepEventStream.baseUrl` | Moved under `server` | renamed |
| `ofrepEventStream.inactivityDelaySec` | `server.ofrepEventStream.inactivityDelaySec` | Moved under `server` | renamed |
| `hideBanner` | `server.hideBanner` | Moved under `server` | renamed |
| `enablePprof` | `server.ops.pprof.enabled` | Needs an `ops` listener: add one if there is none. In the old relay `logLevel: debug` also turned the profiler on: if `logLevel` is `debug`, set it | renamed |
| `swagger.enabled`, `enableSwagger` | | The Swagger UI does not exist. The OpenAPI document is in the repository, see [endpoints](../relay-proxy/endpoints.md#openapi-documentation) | not supported |
| `swagger.host` | | Same | not supported |
| `disableVersionHeader` | | The version header is always sent | not supported |
| `disableFlagDetailsInStream` | | The change streams always carry the flag definitions | not supported |
| `version` | `version` | The old key held the build version and the loader overwrote it. Always write `version: 2` | not needed |
| `envVariablePrefix` | | The variables are the fixed `SEMAPHORE_*` ones, see [environment variables and command line](#environment-variables-and-command-line) | not supported |

### Table 2: logging, telemetry and the rest

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `logLevel` | `observability.logging.level` | Lower case. `dpanic`, `panic` and `fatal` become `error`. Default `info` in both | renamed |
| `logFormat` | `observability.logging.format` | `logfmt` becomes `text`; `json` stays. Lower case (the old relay accepted any case). Default `json` in both | renamed |
| `openTelemetryOtlpEndpoint` | `observability.tracing.otlpEndpoint` | `host:port` or an `http` or `https` URL, with no credentials | renamed |
| `otel.exporter.otlp.endpoint` | `observability.tracing.otlpEndpoint` | Use it when `openTelemetryOtlpEndpoint` is not set. The variable `OTEL_EXPORTER_OTLP_ENDPOINT` also starts tracing | renamed |
| `otel.service.name` | `observability.tracing.serviceName` | Default `semaphore` | renamed |
| `otel.traces.sampler` | `observability.tracing.sampler` | The default differs: old `""` (always sample), new `parentbased_always_on` (a request whose parent is not sampled is not sampled). To sample those too, write `sampler: always_on`. A ratio sampler reads `OTEL_TRACES_SAMPLER_ARG` | renamed |
| `otel.exporter.otlp.protocol` | | Set the variable `OTEL_EXPORTER_OTLP_PROTOCOL` on the process | not supported |
| `otel.sdk.disabled` | | No key. Remove the endpoint to turn tracing off, or set `OTEL_TRACES_EXPORTER=none` to turn it off explicitly (`OTEL_SDK_DISABLED=true` turns off every signal) | not supported |
| `otel.resource.attributes` | | No key. Report it | not supported |
| `jaeger.sampler.manager.host.port` | | The remote Jaeger sampler (`jaeger_remote`) does not exist. Pick a sampler of `observability.tracing` | not supported |
| `jaeger.sampler.refresh.interval` | | Same | not supported |
| `jaeger.sampler.max.operations` | | Same | not supported |
| `enableBulkMetricFlagNames` | `observability.metrics.perFlagLabels` | Same meaning: a flag name label on the bulk metric | renamed |
| `evaluationContextEnrichment`, `flagsets[].evaluationContextEnrichment` | `evaluation.contextEnrichment` | A map of attributes merged into every evaluation context. It wins over a request attribute of the same name, as before | renamed |
| `environment`, `flagsets[].environment` | `evaluation.environment` | Added to the enrichment under the key `env` | renamed |
| `exporterCleanQueueInterval` | | An exporter holds at most `maxEventInMemory` events and `overflowPolicy` says what a full queue does. Report it | not supported |

### Table 3: polling and flag-set settings

These fields exist at the top level and in every `flagsets[]` entry. Semaphore has one value for the whole relay, and a flag set file has no polling interval, exporter, notifier or enrichment of its own. If
several flag sets give different values, use the smallest `pollInterval`, use the enrichment only when all are equal,
and report the difference.

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `pollingInterval`, `flagsets[].pollingInterval` | `flagSets.pollInterval` | Milliseconds to a duration: `30000` is `30s`. Default `60000` and `60s`. Minimum `1s`. A negative value (polling off) has no equivalent | renamed |
| `enablePollingJitter`, `flagsets[].enablePollingJitter` | `flagSets.jitter` | The default differs: old `false` (none), new `0.1` (10%, always on). Write nothing. Write `jitter: 0` only if the user needs exact polling times, and report the difference | renamed |
| `startWithRetrieverError`, `flagsets[].startWithRetrieverError` | | A source that was never read keeps the relay not ready and ends the start at `startTimeout`, see [behaviour differences](#behaviour-differences) | not needed |
| `disableNotifierOnInit`, `flagsets[].disableNotifierOnInit` | | No key. A new flag set announces all its flags as added to the notifiers at the first generation, as with the old default `false`. Report it when the old value is `true` | not supported |
| `persistentFlagConfigurationFile`, `flagsets[].persistentFlagConfigurationFile` | none; `cacheDir` is an optional cache | The relay keeps no flag data on disk and does not need a cache directory. The file itself is not read | restructured |
| `fileFormat`, `flagsets[].fileFormat` | | The format comes from the file extension (`.yaml`, `.yml`, `.json`, `.toml`) | not needed |
| `evaluationContextEnrichment` | `evaluation.contextEnrichment` | See table 2 | renamed |
| `environment` | `evaluation.environment` | See table 2 | renamed |

### Table 4: settings that load flag sets remotely

The old relay can load the `flagsets` list from a URL or a retriever. Semaphore reads flag set files from its sources
only. Read the remote document once, then convert its `flagsets` to flag set files as in the flag-sets form, and report
that the relay no longer follows the remote document: a change is a change of a flag set file.

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `studio.url` | | Fetch the document once. The rest of the file still converts | not supported |
| `studio.headers` | | Used for the fetch only | not supported |
| `studio.pollingInterval` | | The relay does not poll it | not supported |
| `studio.cacheFile` | | No equivalent | not supported |
| `flagSetRetriever.kind` | | Fetch the document once with the retriever of that kind | not supported |
| `flagSetRetriever.pollingInterval` | | The relay does not poll it | not supported |
| `flagSetRetriever.cacheFile` | | No equivalent | not supported |
| `flagSetRetriever` (all retriever keys: `bucket`, `item`, `prefix`, ...) | | Same keys as [table 5](#table-5-retrievers-the-flag-sources). Use them for the fetch | not supported |
| `flagsets`, `flagsets[].name`, `flagsets[].apiKeys` | `name`, `apiKeys` of a flag set file | One file for each flag set, see [Flag sets](#flag-sets) | restructured |

### Table 5: retrievers (the flag sources)

The relay no longer reads a retriever. It reads flag set files from `s3`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `redis`, `http`, `github`, `gitlab`, `bitbucket` and `file`
connections (and flag files from `mongodb` and `postgresql` connections), and the flag files they name. A retriever of one of these kinds is read in place; for any other kind it tells the agent where to
download the flag file once. The keys are the same in `retriever`, `retrievers[]`, `flagsets[].retriever`
and `flagsets[].retrievers[]`.

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `retriever`, `retrievers` | `flags` of a flag set file | Each retriever is one `key` entry, or one `prefix` entry in folder mode. List them in order | restructured |
| `retrievers[].kind` | `connections.<name>.type` | `s3`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `redis`, `http`, `github`, `gitlab`, `bitbucket` and `file` can be the type of a connection of `flagSets.sources`, see [Where the files live](#where-the-files-live). Any kind is a place to download from | restructured |
| `retrievers[].kind: configmap` | `connections.<name>.type: kubernetesConfigMap` | One connection for each ConfigMap, see [Kubernetes ConfigMap](../relay-proxy/flag-sources-kubernetes-configmap.md) | restructured |
| `retrievers[].kind: redis` | `connections.<name>.type: redis` | One connection for each server, see [Redis](../relay-proxy/flag-sources-redis.md) | restructured |
| `retrievers[].kind: redis` | `connections.<name>.type: redis` | One connection for each server, see [Redis](../relay-proxy/flag-sources-redis.md) | restructured |
| `retrievers[].kind: mongodb` | `connections.<name>.type: mongodb` | One connection for each database, and one `key` for each collection, see [MongoDB](../relay-proxy/flag-sources-mongodb.md). The collection is a flag file: name it in `flags`, or as a flag file of a flag set file, never in `flagSets.sources` | restructured |
| `retrievers[].kind: redis` | `connections.<name>.type: redis` | One connection for each server, see [Redis](../relay-proxy/flag-sources-redis.md) | restructured |
| `retrievers[].kind: postgresql` | `connections.<name>.type: postgresql` | One connection for each database, and one `key` for each table, see [PostgreSQL](../relay-proxy/flag-sources-postgresql.md). The table is a flag file: name it in `flags`, or as a flag file of a flag set file, never in `flagSets.sources` | restructured |
| `retrievers[].bucket` | `connections.<name>.bucket` | `s3` and `googleStorage`: the bucket of the connection | restructured |
| `retrievers[].item` | `key` of a `flags` entry | `s3`: the object, read in place | restructured |
| `retrievers[].object` | `key` of a `flags` entry | `googleStorage` and `azureBlobStorage`: the object, read in place | restructured |
| `retrievers[].path` | `key` of a `flags` entry | `file`: the file, below the directory of the `file` connection. `github`, `gitlab` and `bitbucket`: the path in the repository, read in place. The flag set file gets a key of its own in `flagSets.sources[]`, committed to the same repository. Other git kinds: the path in the repository, for the download | restructured |
| `retrievers[].prefix` | `prefix` of a `flags` entry | Folder mode of `s3`: every flag file below the prefix, in key order | restructured |
| `retrievers[].pattern`, `retrievers[].recursive` | | A `prefix` entry always reads every flag file below the prefix. Move files that must not be read to another prefix, and report it | not supported |
| `retrievers[].url` | `connections.<name>.url` and `key` | `http`: the base URL is the connection (https, or http for a loopback host or with `allowCleartext`; no user, query or fragment) and the rest of the path is the `key` of a `flags` entry, or of `flagSets.sources[]` for a flag set file. A server cannot be listed, so there is no `prefix` | restructured |
| `retrievers[].method`, `retrievers[].body` | | The relay only polls a file with `GET` and a conditional request (`If-None-Match`, or `If-Modified-Since` when the server sends only `Last-Modified`). A `POST` retriever cannot be read: put the file where a `GET` returns it | not needed |
| `retrievers[].headers` | `connections.<name>.headers` | `http`: each value is a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never written to a log or a trace. A header the relay sets itself (`If-None-Match`, `Host`, ...) is refused | restructured |
| `retrievers[].timeout` | `connections.<name>.timeouts.request` | `http`, `github`, `gitlab` and `bitbucket`: a duration string (`10s`), not milliseconds. GO Feature Flag defaults to 10 seconds, here the default is `30s` (`timeouts.connect` and `timeouts.responseHeader` bound the dial and the headers) | renamed |
| `retrievers[].caCertPath` | `connections.<name>.tls.caBundleFile` | `http` store only | renamed |
| `retrievers[].clientCertPath` | | An `http` connection has no client certificate. Use `s3` or `file`, or an `http` server that accepts a header token | not supported |
| `retrievers[].clientKeyPath` | | Same | not supported |
| `retrievers[].accountName` | `connections.<name>.accountName` | `azureBlobStorage` connection | same |
| `retrievers[].accountKey` | `connections.<name>.accountKey` | A secret: `{fromEnv: NAME}` or `{fromFile: PATH}`. Without it the default Azure credential chain is used, as in GO Feature Flag. A connection string and a shared access signature are not settings, in either relay | restructured |
| `retrievers[].container` | `connections.<name>.container` | `azureBlobStorage` connection | same |
| `retrievers[].serviceURL` | `connections.<name>.endpoint` | `azureBlobStorage`: the address of the blob service, default `https://<accountName>.blob.core.windows.net`. `https`, or `http` for a loopback host, which needs `accountKey` | renamed |
| `retrievers[].options` (the Google client options, such as the credentials file) | `connections.<name>.credentialsJson` | `googleStorage`: a secret, `{fromFile: PATH}` or `{fromEnv: NAME}`. Without it the application default credentials are used, as in GO Feature Flag. The key file must be a service account key and its `token_uri` must be a Google host: GO Feature Flag accepts any Google client option, here other credential kinds work through the application default credentials | restructured |
| `retrievers[].repositorySlug` | `connections.<name>.repositorySlug` | `github` and `bitbucket`: `owner/repo` or `workspace/repo`, the same text. `gitlab`: `group/project`, or `group/subgroup/project`, written as in GitLab (not URL encoded), or the numeric project ID, in quotes. Other git kinds: download only | same |
| `retrievers[].branch` | `connections.<name>.branch` | `github`, `gitlab` and `bitbucket`: default `main`, as in GO Feature Flag. A tag or a commit works too | same |
| `retrievers[].githubToken` | `connections.<name>.githubToken` | `github`: a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never the token itself. A fine-grained token with read access to Contents is enough | restructured |
| `retrievers[].token` | `connections.<name>.gitlabToken` | `gitlab`: a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never the token itself. A token with the `read_repository` scope is enough, GitLab documents this scope for reading repository files (check in GitLab which role the token needs on the project); GitLab accepts a project, group or personal access token. Other git kinds: use for the download. Never copy a token to the new file | restructured |
| `retrievers[].token` (kind `bitbucket`) | `connections.<name>.bitbucketToken` | `bitbucket`: a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never the token itself. It is sent as a Bearer token, as in GO Feature Flag: use a repository or workspace access token with read access. An app password needs Basic authentication, which neither relay sends | restructured |
| `retrievers[].githubAppId`, `retrievers[].githubInstallationId` | | The relay does not sign a GitHub App token. Create the installation token outside the relay and give it as `githubToken`, or use a personal access token | not supported |
| `retrievers[].githubAppPrivateKey`, `retrievers[].githubAppPrivateKeyFile` | | Same: the private key is not read by the relay | not supported |
| `retrievers[].baseUrl` | `connections.<name>.endpoint` | `github` on GitHub Enterprise Server: the API address, `https://host/api/v3`; default `https://api.github.com`. `gitlab` on a self-managed GitLab: the address of the instance, `https://host` or `https://host/gitlab` (without `/api/v4`); default `https://gitlab.com`. `bitbucket`: the address of the API without `/2.0`, default `https://api.bitbucket.org` (Bitbucket Server and Data Center have another API and are not supported). Other git kinds: download only | renamed |
| `retrievers[].namespace` | `connections.<name>.namespace` | `configmap`: the namespace of the ConfigMap. Required, as in `GO Feature Flag` | renamed |
| `retrievers[].configmap` | `connections.<name>.configMap` | `configmap`: the name of the ConfigMap. Required, as in `GO Feature Flag` | renamed |
| `retrievers[].key` | `key` of a `flags` entry or of a `flagSets.sources` entry | `configmap`: the data key. It needs a readable extension (`flags.yaml`, `.yml`, `.json`; `.toml` for a flag file only): the relay takes the format from it, there is no `fileFormat`. Rename a key such as `flags` in the ConfigMap | restructured |
| (none: `GO Feature Flag` reads the cluster with `rest.InClusterConfig`) | `connections.<name>.endpoint`, `tokenFile`, `tls` | `configmap`: a pod needs none of them. They are for a relay outside the cluster | not needed |
| `retrievers[].uri` (kind `postgresql`) | `connections.<name>.uri` | `postgresql`: a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never written inline: the URI holds the password. Required, as in `GO Feature Flag` | restructured |
| `retrievers[].table` | `key` of a `flags` entry | `postgresql`: `<table>.json`, or `<schema>.<table>.json`. Required, as in `GO Feature Flag`. The table stays as it is: one row for each flag | restructured |
| `retrievers[].columns.flag_name`, `retrievers[].columns.config`, `retrievers[].columns.flagset` | `connections.<name>.columns.flagName`, `columns.config`, `columns.flagset` | `postgresql`: the names of the columns, as in `GO Feature Flag` (defaults `flag_name`, `config`, `flagset`). Any name PostgreSQL takes in quotes, at most 63 bytes | renamed |
| the flag set of the relay (`flagsets[].name`, with a `postgresql` retriever) | `key` of a `flags` entry: `<table>/<flagset>.json` | `postgresql`: `GO Feature Flag` reads the rows of the flag set of the relay, and every row for the default flag set. Here no flag set name is implied: `<table>.json` reads every row, `<table>/<flagset>.json` the rows of that `flagset` value (also `default`) | restructured |
| `retrievers[].uri` (kind `mongodb`) | `connections.<name>.uri` | `mongodb`: a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never written inline: the URI holds the password. Required, as in `GO Feature Flag` | restructured |
| `retrievers[].database` | `connections.<name>.database` | `mongodb`: the database. Required, as in `GO Feature Flag` | renamed |
| `retrievers[].collection` | `key` of a `flags` entry | `mongodb`: `<collection>.json`. Required, as in `GO Feature Flag`. The documents stay as they are (`flag` is the name of the flag, the other fields are the definition); `_id` is left out | restructured |
| `retrievers[].redisPrefix` | `connections.<name>.flagFiles[].prefix` | `redis`: one flag for each key under the prefix, as in `GO Feature Flag`. `flagFiles[].key` is the name (ends in `.json`) that a `key` of a `flags` entry reads the flag file by, see [Redis](../relay-proxy/flag-sources-redis.md). The prefix is literal here, and no key under it is an empty flag file | restructured |
| `retrievers[].redisOptions.addr` | `connections.<name>.addresses` | `redis`: a list of `host:port`; several are a cluster | renamed |
| `retrievers[].redisOptions.username`, `redisOptions.password` | `connections.<name>.username`, `password` | `redis`: the password is a secret, `{fromEnv: NAME}` or `{fromFile: PATH}`, never the password itself | renamed |
| `retrievers[].redisOptions.db` | `connections.<name>.db` | `redis`: the database number; not for a cluster | same |
| `retrievers[].redisOptions.tlsEnabled` | `connections.<name>.tls.enable` | `redis`: `tls.caBundleFile` and `tls.serverName` are new | restructured |
| `redisOptions.maxRetries` | `connections.<name>.maxRetries` | `redis`: `-1` turns the retries off, as in go-redis | same |
| `redisOptions.dialTimeout`, `redisOptions.readTimeout`, `redisOptions.writeTimeout` | `connections.<name>.timeouts.connect`, `timeouts.read`, `timeouts.write` | `redis`: durations (`2s`) of 1s or more, not milliseconds | renamed |
| `redisOptions.poolSize` | `connections.<name>.poolSize` | `redis` | same |
| `redisOptions.contextTimeoutEnabled` | | The relay always takes the deadline of the read | not needed |
| `redisOptions.network`, `redisOptions.protocol`, `redisOptions.clientName` | | `redis`: TCP only, and the protocol and the name of the client are the defaults of go-redis | not supported |
| `redisOptions.minRetryBackoff`, `redisOptions.maxRetryBackoff` | | `redis`: the backoff of go-redis is kept | not supported |
| `redisOptions.poolFIFO`, `redisOptions.poolTimeout`, `redisOptions.minIdleConns`, `redisOptions.maxIdleConns`, `redisOptions.connMaxIdleTime`, `redisOptions.connMaxLifetime` | | `redis`: the pool settings of go-redis are kept | not supported |
| `redisOptions.disableIdentity`, `redisOptions.disableIndentity`, `redisOptions.identitySuffix` | | `redis`: the client identifies itself with the defaults of go-redis | not supported |

Tell the user for every retriever of another kind than the ones that are read in place (see [Where the files live](#where-the-files-live)): the relay no longer reads the old location.
Propose a pipeline that copies the flag file to the bucket when the source changes.

### Table 6: exporters

An exporter list becomes a map: `exporters.<name>`. Give each exporter a name that matches `^[a-z][a-z0-9-]{0,62}$`,
for example `events-s3`. Every exporter receives the events of every flag set. A flag set with its own exporter in the
old file has no equivalent: write the exporter once, report that it now receives all events.

An exporter of kind `s3`, `kinesis` or `sqs` names a `connection` of the same type. Add that connection:

| Exporter kind | Connection | Keys |
|---|---|---|
| `s3` | `type: s3` | `connections.<name>.region` (ask the user), `connections.<name>.bucket` (the old `bucket`) |
| `kinesis` | `type: kinesis` | `connections.<name>.region` (ask the user) |
| `sqs` | `type: sqs` | `connections.<name>.region` (ask the user) |

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `exporter`, `exporters` | `exporters` | A list becomes a map of named entries | restructured |
| `exporters[].kind` | `exporters.<name>.kind` | Same values: `file`, `webhook`, `log`, `s3`, `kinesis`, `googleStorage`, `sqs`, `kafka`, `pubsub`, `bigquery`, `azureBlobStorage`, `opentelemetry` | same |
| `exporters[].flushInterval` | `exporters.<name>.flushInterval` | Milliseconds to a duration: `10000` is `10s`. Default `60000` and `60s` | renamed |
| `exporters[].maxEventInMemory` | `exporters.<name>.maxEventInMemory` | Same. Default `100000` in both | same |
| `exporters[].format` | `exporters.<name>.format` | Lower case: `JSON` is `json`, `CSV` is `csv`, `Parquet` is `parquet`. `kinesis`, `sqs` and `kafka` always write JSON | renamed |
| `exporters[].filename` | `exporters.<name>.filename` | Same template. Same default | same |
| `exporters[].csvTemplate` | `exporters.<name>.csvTemplate` | Same template | same |
| `exporters[].parquetCompressionCodec` | `exporters.<name>.parquetCompressionCodec` | Same. Default `SNAPPY` | same |
| `exporters[].logFormat` | `exporters.<name>.logFormat` | Same template | same |
| `exporters[].meta` | `exporters.<name>.meta` | Same | same |
| `exporters[].eventType` | `exporters.<name>.eventType` | Same values: `feature`, `tracking` | same |
| `exporters[].outputDir` | `exporters.<name>.outputDir` | Same. Required for `file` | same |
| `exporters[].bucket` | `connections.<name>.bucket` or `exporters.<name>.bucket` | `s3`: on the connection. `googleStorage`: on the exporter | restructured |
| `exporters[].path` | `exporters.<name>.path` | Same | same |
| `exporters[].endpointUrl` | `exporters.<name>.endpointUrl` | A secret: `{fromEnv: NAME}`. `webhook` only | restructured |
| `exporters[].secret` | `exporters.<name>.secret` | A secret: `{fromEnv: NAME}`. `webhook` only | restructured |
| `exporters[].headers` | `exporters.<name>.headers` | A map of header name to one secret value: `{fromEnv: NAME}`. A header with several values has no equivalent | restructured |
| `exporters[].queueUrl` | `exporters.<name>.queueUrl` | Same key, `sqs`. Needs the `connection` | same |
| `exporters[].streamArn` | `exporters.<name>.streamArn` | Same key, `kinesis` | same |
| `exporters[].streamName` | `exporters.<name>.streamName` | Same key, `kinesis` | same |
| `exporters[].projectID` | `exporters.<name>.projectId` | Case change. `pubsub`, `bigquery` | renamed |
| `exporters[].datasetID` | `exporters.<name>.datasetId` | Case change. `bigquery` | renamed |
| `exporters[].tableName` | `exporters.<name>.tableName` | Same. `bigquery` | same |
| `exporters[].autoMigrate` | `exporters.<name>.autoMigrate` | Same. `bigquery` | same |
| `exporters[].topic` | `exporters.<name>.topic` | Same. `pubsub` | same |
| `exporters[].googleCredentials` | `exporters.<name>.googleCredentials` | A secret: `{fromEnv: NAME}` or `{fromFile: PATH}` | restructured |
| `exporters[].accountName` | `exporters.<name>.accountName` | Same. `azureBlobStorage` | same |
| `exporters[].accountKey` | `exporters.<name>.accountKey` | A secret: `{fromEnv: NAME}` | restructured |
| `exporters[].container` | `exporters.<name>.container` | Same. `azureBlobStorage` | same |
| `exporters[].tracerName` | `exporters.<name>.tracerName` | Same. `opentelemetry` | same |
| `exporters[].kafka` | `exporters.<name>.kafka` | The Kafka settings object. Convert its keys with the next rows | same |
| `exporters[].kafka.topic` | `exporters.<name>.kafka.topic` | Same | same |
| `exporters[].kafka.addresses` | `exporters.<name>.kafka.addresses` | A list of `host:port`. A comma-separated string becomes a list | same |
| `exporters[].kafka.config` | `exporters.<name>.kafka.*` | The Sarama settings. Lower-case the first letter of each path part and lower-case an all-capitals part: `Producer.Compression` is `kafka.producer.compression`, `Net.SASL.Enable` is `kafka.net.sasl.enable`. An all-capitals suffix `ID` becomes `Id`: `ClientID` is `kafka.clientId`, `RackID` is `kafka.rackId`, `SCRAMAuthzID` is `kafka.net.sasl.scramAuthzId`. Keep a key only if it is in [the Kafka settings](../relay-proxy/bootstrap-config.md#exporters-name-kafka). Convert the values with [Table 10](#table-10-kafka-settings-with-enumerated-values). Passwords are secret references | restructured |

New keys with no old field: `exporters.<name>.overflowPolicy`, `exporters.<name>.blockTimeout`,
`exporters.<name>.maxBytes`, `exporters.<name>.drainTimeout` and `exporters.<name>.retry.*`. Write none of them unless
the user asks. See [events and notifiers](../concepts/events-and-notifiers.md).

### Table 7: notifiers

A notifier list becomes a map: `notifiers.<name>`. Every notifier receives the changes of every flag set.

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `notifier`, `notifiers` | `notifiers` | A list becomes a map of named entries. `notifier` is the old spelling of `notifiers` | restructured |
| `notifiers[].kind` | `notifiers.<name>.kind` | Same values: `slack`, `microsoftteams`, `discord`, `webhook` | same |
| `notifiers[].webhookUrl` | `notifiers.<name>.webhookUrl` | A secret: `{fromEnv: NAME}`. `slack`, `microsoftteams`, `discord` | restructured |
| `notifiers[].slackWebhookUrl` | `notifiers.<name>.webhookUrl` | Deprecated name. The key `slackWebhookUrl` is refused. A secret: `{fromEnv: NAME}` | renamed |
| `notifiers[].endpointUrl` | `notifiers.<name>.endpointUrl` | A secret: `{fromEnv: NAME}`. `webhook` only | restructured |
| `notifiers[].secret` | `notifiers.<name>.secret` | A secret: `{fromEnv: NAME}`. `webhook` only | restructured |
| `notifiers[].headers` | `notifiers.<name>.headers` | A map of header name to one secret value. A header with several values has no equivalent | restructured |
| `notifiers[].meta` | `notifiers.<name>.meta` | Same | same |

### Table 8: keys

| `GO Feature Flag` key | Semaphore key | Transform | Status |
|---|---|---|---|
| `authorizedKeys.evaluation` | `flagSets[].apiKeys` | The keys of the flag set. See [API keys](#api-keys) | restructured |
| `apiKeys` | `flagSets[].apiKeys` | Deprecated form of `authorizedKeys.evaluation` | restructured |
| `authorizedKeys.admin` | `auth.adminKeys` | A list of plain strings | renamed |
| `flagsets[].apiKeys` | `flagSets[].apiKeys` | The keys of that flag set | restructured |
| `flagsets[].name` | `flagSets[].name` | Lower case with hyphens | renamed |

### Table 9: value conversions

The key may be the same and still need a new value. Check every value against this table.

| Setting | Old value | Semaphore value |
|---|---|---|
| Milliseconds: `pollingInterval`, `exporters[].flushInterval`, `retrievers[].timeout`, `studio.pollingInterval` | An integer of milliseconds (`30000`) | A duration string (`30s`). Drop the setting where table 3, 4 or 5 says so |
| Kafka durations (`Net.DialTimeout`, `Producer.Flush.Frequency`, ...) | A string (`5s`) or an integer of nanoseconds (`5000000000`) | A duration string: `5s`. Divide a number by 1,000,000,000 for seconds |
| `exporterCleanQueueInterval` | A duration (`2m`) | Not written: the setting is dropped |
| Booleans, for example `hideBanner`, `enablePprof`, `autoMigrate`, `kafka.config.Net.SASL.Enable` | `true`, or the text `"true"` (an environment variable is always text) | The YAML boolean `true` or `false`. The loader refuses `"true"` |
| Integers, for example `server.port` | A number, or digits as text | A YAML integer. In an address write digits only: `":1031"` |
| `logLevel` | Any case. `dpanic`, `panic`, `fatal` allowed | Lower case `debug`, `info`, `warn`, `error`. `dpanic`, `panic` and `fatal` become `error` |
| `logFormat` | `json` or `logfmt`, any case | `json` or `text` |
| `exporters[].format` | `JSON`, `CSV`, `Parquet` (the spelling of the old documentation) | `json`, `csv`, `parquet` |
| `exporters[].parquetCompressionCodec` | `SNAPPY`, `GZIP`, ... (upper case) | The same text |
| `exporters[].eventType`, `exporters[].kind`, `notifiers[].kind` | `feature`, `tracking`, and the kind names | The same text |
| `otel.traces.sampler` | The OpenTelemetry names, or `jaeger_remote` | `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio`. Any other value (`jaeger_remote`) has no counterpart |
| `exporters[].headers`, `notifiers[].headers` | A list of values for each name | One value for each name, as `{fromEnv: NAME}` |
| `exporters[].kafka.addresses` | A list, or one text with commas | A list of `host:port` |
| `evaluationContextEnrichment` values | Any YAML value, a timestamp included | A string, number, boolean, list or map. Quote a timestamp: `"2026-01-01T00:00:00Z"` |

### Table 10: Kafka settings with enumerated values

The old relay decodes `kafka.config` into a Sarama configuration. It accepts a number for an enumerated setting and,
for the compression only, a lower-case name. Semaphore accepts the names below as strings and refuses a number. The key
is the Sarama path, case does not matter in the old file.

| Old key | Old value | Semaphore key and value |
|---|---|---|
| `Producer.Compression` | `0` or `none`, `1` or `gzip`, `2` or `snappy`, `3` or `lz4`, `4` or `zstd`. Upper case (`GZIP`) is refused | `kafka.producer.compression`: `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `Producer.RequiredAcks` | `0`, `1`, `-1` (a name is refused) | `kafka.producer.requiredAcks`: `0` is `none`, `1` is `local`, `-1` is `all` |
| `Net.SASL.GSSAPI.AuthType` | `1`, `2` (a name is refused) | `kafka.net.sasl.gssapi.authType`: `1` is `user`, `2` is `keytab` |
| `Net.SASL.Mechanism` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `GSSAPI` or `OAUTHBEARER` | `kafka.net.sasl.mechanism`: the same text. `OAUTHBEARER` has no counterpart |
| `Net.SASL.Version` | `0` or `1` | `kafka.net.sasl.version`: the same integer |
| `Producer.CompressionLevel` | An integer. `-1000` is the Sarama default | `kafka.producer.compressionLevel`: the same integer. Leave it out for `-1000` |
| `Version` | The old decoder refuses a text, so a file cannot set it | Write nothing. Optional new key `kafka.version`, for example `3.6.0` |
| `Producer.Partitioner` | A function: a file cannot set it | Write nothing. Optional new key `kafka.producer.partitioner`: `hash`, `random`, `roundrobin` |
| Any other enumerated setting (consumer, balance strategy, and so on) | | Not available: report it |

A Kafka setting that is not in [the Kafka settings](../relay-proxy/bootstrap-config.md#exporters-name-kafka) is not
converted: report the old key and value.

## API keys

Plain string keys work as they are. Copy them unchanged. Semaphore has no hashed key form, so there is nothing to
hash.

| Old relay | Semaphore |
|---|---|
| `authorizedKeys.evaluation` (single form) | `apiKeys` of the one flag set file |
| `flagsets[].apiKeys` | `apiKeys` of the matching flag set file |
| `authorizedKeys.evaluation` together with `flagsets` | Drop it. In the old relay a key there passed authentication but matched no flag set |
| `authorizedKeys.admin` | `auth.adminKeys`: plain strings, or `{fromEnv: NAME}`, `{fromEnvB64: NAME}`, `{fromFile: PATH}` (all optional) |
| `X-API-Key` or `Authorization` header | The same two headers |

Rules:

- A key is in one flag set only. Two flag sets with the same key is an error in both relays.
- An admin key and a flag-set key must differ. If they are equal, both stop working: see
  [admin key equal to a flag-set key](../relay-proxy/probes.md#admin-key-equal-to-a-flag-set-key).
- An admin key opens the admin endpoints only. The old relay also accepted an admin key on the evaluation endpoints:
  tell the user to give such a client a flag-set key.
- A flag set with no `apiKeys` is a public flag set. In the old relay the equivalent is a file with no
  `authorizedKeys.evaluation`, no `apiKeys` and no `flagsets`: every request is accepted, whatever its key. Convert it
  to one flag set file with no `apiKeys`. Admin keys alone do not close the old relay, and do not close this flag set.
- Public flag sets differ from the old open mode:
  - A request with a wrong key gets `401`: it never falls back to the public flags.
  - All flag sets without keys share one namespace: a flag key must not be in two of them.
  - A caller without a key cannot reach the flags of a flag set that has keys.
- The `flagsets` form of the old relay requires keys on every flag set, so it has no public flag set.

Report each key moved, each key dropped and each public flag set. Never print a key in the report: print its count.

## Environment variables and command line

### Old relay

- Rule: the variable is the option path in upper case, with `_` between the parts. `logLevel` is `LOGLEVEL`.
  `server.port` is `SERVER_PORT`.
- A list of strings takes a comma-separated value: `AUTHORIZEDKEYS_EVALUATION=a,b`.
- A list of objects takes an index: `RETRIEVERS_0_KIND=s3`, `EXPORTERS_0_KIND=webhook`, `NOTIFIERS_0_KIND=slack`,
  `FLAGSETS_0_NAME=web`, `FLAGSETS_0_RETRIEVERS_0_KIND=file`.
- `envVariablePrefix` puts a prefix before every name.
- `OTEL_RESOURCE_ATTRIBUTES` fills `otel.resource.attributes`.
- A variable overrides the file. The command line flag `--config` names the file.

### Semaphore

- The variables are fixed and start with `SEMAPHORE_`. Every other `SEMAPHORE_*` variable is ignored.
- Precedence: command-line flag, then variable, then file.
- The flags are `--config`, `--log-level`, `--log-format`, `--listen`, `--ops-listen` and
  `--cache-dir`. `--help` and `--version` also exist.

### Mapping

| Old relay | Semaphore | Note |
|---|---|---|
| `--config=FILE` | `--config FILE` or `SEMAPHORE_CONFIG` | There is no default file and no search path. The format is YAML (JSON is YAML). Convert a TOML file |
| `LOGLEVEL` | `SEMAPHORE_LOG_LEVEL` (`--log-level`) | Values `debug`, `info`, `warn`, `error` |
| `LOGFORMAT` | `SEMAPHORE_LOG_FORMAT` (`--log-format`) | `logfmt` is `text` |
| `SERVER_PORT`, `SERVER_HOST`, `LISTEN` | `SEMAPHORE_LISTEN` (`--listen`) | One value `host:port`, for example `:8080`. It creates the `api` listener if there is none |
| `SERVER_MONITORINGPORT`, `MONITORINGPORT` | `SEMAPHORE_OPS_LISTEN` (`--ops-listen`) | One value `host:port`. It creates an `ops` listener if there is none |
| `POLLINGINTERVAL` | none | Write `flagSets.pollInterval` in the file |
| `PERSISTENTFLAGCONFIGURATIONFILE` | `SEMAPHORE_CACHE_DIR` (`--cache-dir`) | A directory, not a file |
| `RETRIEVERS_<i>_*`, `RETRIEVER_*` | none | Flags are flag files under the sources, see [conversion procedure](#conversion-procedure) |
| `EXPORTERS_<i>_*`, `NOTIFIERS_<i>_*`, `FLAGSETS_<i>_*`, `AUTHORIZEDKEYS_*` and every other option | none | Write the setting in the file. Read secrets with `{fromEnv: NAME}`, where `NAME` is any variable you choose |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`, `OTEL_SERVICE_NAME` | the same variables | The OpenTelemetry SDK reads them. A variable that is set wins over `observability.tracing` |
| `JAEGER_*` | none | The remote Jaeger sampler does not exist |
| `AWS_*` | the same variables | `credentials.type: chain` (the default) uses the AWS SDK chain. The region is not read from the environment: write `connections.<name>.region` |
| (none) | `SEMAPHORE_SHUTDOWN_DRAIN_DELAY`, `SEMAPHORE_SHUTDOWN_TIMEOUT` | `server.shutdown.drainDelay` (`0s`), `server.shutdown.timeout` (`15s`) |

An old deployment set most options through variables. For each such variable, find its option with the rule above, then
use the tables of [mapping tables](#mapping-tables) as if the option were in the file.

### Container deployments

| Old relay | Semaphore |
|---|---|
| Image `gofeatureflag/go-feature-flag` | Image `ghcr.io/blackbirdworks/semaphore` (tags `:v<version>`, `:latest`, `-bookworm`, `-trixie`, `-fips`) |
| Config mounted at `/goff/goff-proxy.yaml` and found by default | Mount the file anywhere and pass `--config=PATH`, or set `SEMAPHORE_CONFIG` |
| Port `1031` | Port `1031`, the same |
| Monitoring port from `server.monitoringPort` | An `ops` listener. Without one, `/info`, `/metrics` and the admin API are not served (the old relay served some on the main port); `/health` and the probes are on the main port |
| Flag file in the image or a volume | None. Flags come from the sources: mount the directory (a `file` connection) or give the relay access to the bucket |
| `/health` as the probe | `/livez`, `/readyz` and `/startupz`; `/health` also exists. Use `/readyz` for readiness, see [probes](../relay-proxy/probes.md) |
| Image user | Non-root user `65532`. The relay needs no writable path for flag data. An optional `cacheDir` must be writable by it |
| Entry point `/go-feature-flag` | Entry point `/usr/local/bin/semaphore` |

## Worked examples

Each example shows the old file and the files it becomes. The names that the agent had to choose are written in
italics in the comments. The values of the examples are not real: the bucket names, hosts and keys are placeholders.

The tree of every source directory is:

```text
<bucket or directory>/
  flags/<name>.yaml         one file for each flag source
  flagsets/<name>.yaml      one flag set file for each flag set
```

After each example, the agent runs the commands of [validation](#validation).

### Example A: a file retriever and one key

The old file is the minimal one of the old documentation, with one evaluation key.

<!-- example: a/before/goff-proxy.yaml -->
```yaml
# goff-proxy.yaml
retrievers:
  - kind: file
    path: /goff/flags.goff.yaml
authorizedKeys:
  evaluation:
    - my-key
```

Steps taken:

- Form: single. One flag set `main` with the key `my-key`.
- Copy `/goff/flags.goff.yaml` to `/var/lib/semaphore/control/flags/flags.yaml`, unchanged.
- The retriever is `file`, so the connection is a `file` connection on the directory `/var/lib/semaphore/control`.

<!-- example: a/after/bootstrap.yaml -->
```yaml
# bootstrap.yaml
version: 2
connections:
  control: {type: file, path: /var/lib/semaphore/control}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
```

<!-- example: a/after/flagsets/main.yaml -->
```yaml
# /var/lib/semaphore/control/flagsets/main.yaml
apiKeys: [my-key]
flags:
  - key: flags/flags.yaml
```

Manual steps: create `/var/lib/semaphore/control/flags` and `/var/lib/semaphore/control/flagsets` and write the two
files. A later change of either file reaches the relay at its next poll (default `60s`).

### Example B: S3, polling, a webhook exporter and a Slack notifier

<!-- example: b/before/goff-proxy.yaml -->
```yaml
# goff-proxy.yaml
server:
  port: 1031
  monitoringPort: 1032
logLevel: warn
pollingInterval: 30000
enablePollingJitter: true
persistentFlagConfigurationFile: /goff/persist/flags.yaml
retrievers:
  - kind: s3
    bucket: acme-flags
    item: flags/flags.goff.yaml
exporters:
  - kind: webhook
    endpointUrl: https://events.acme.example/goff
    secret: <signing-secret>
    flushInterval: 10000
    maxEventInMemory: 5000
    headers:
      X-Team:
        - flags
notifiers:
  - kind: slack
    webhookUrl: https://hooks.slack.com/services/<webhook-path>
authorizedKeys:
  evaluation:
    - web-key
    - mobile-key
  admin:
    - admin-key
```

Steps taken:

- Server: `port` and `monitoringPort` become an `api` and an `ops` listener.
- The retriever is `s3`: the relay reads `flags/flags.goff.yaml` in `acme-flags` in place, with no copy. The new flag
  set file goes in the same bucket, under `flagsets/` (the user gave the region `eu-west-1`).
- `pollingInterval: 30000` is `30s`. `enablePollingJitter: true` is the default `jitter`: nothing to write.
- `persistentFlagConfigurationFile` is dropped: the relay keeps no flag data on disk.
- The webhook URL, its secret and the header value become variables.
- The two evaluation keys go to the flag set. The admin key goes to `auth.adminKeys`.

<!-- example: b/after/bootstrap.yaml -->
```yaml
# bootstrap.yaml
version: 2
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: ":1032", role: ops}
observability:
  logging: {level: warn}
connections:
  control: {type: s3, region: eu-west-1, bucket: acme-flags}
flagSets:
  pollInterval: 30s
  sources:
    - {connection: control, prefix: flagsets/}
exporters:
  events-webhook:
    kind: webhook
    endpointUrl: {fromEnv: EVENTS_WEBHOOK_URL}
    secret: {fromEnv: EVENTS_WEBHOOK_SECRET}
    headers:
      X-Team: {fromEnv: EVENTS_WEBHOOK_TEAM}
    flushInterval: 10s
    maxEventInMemory: 5000
notifiers:
  team-slack:
    kind: slack
    webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}
auth:
  adminKeys: [admin-key]
```

<!-- example: b/after/flagsets/main.yaml -->
```yaml
# s3://acme-flags/flagsets/main.yaml
apiKeys: [web-key, mobile-key]
flags:
  - key: flags/flags.goff.yaml
```

Manual steps: upload `flagsets/main.yaml` to `acme-flags`, and give the relay `s3:ListBucket` and `s3:GetObject` on
that bucket; set `EVENTS_WEBHOOK_URL`
(`https://events.acme.example/goff`), `EVENTS_WEBHOOK_SECRET`, `EVENTS_WEBHOOK_TEAM` (`flags`) and
`SLACK_WEBHOOK_URL`; make `/var/lib/semaphore/state` writable.

### Example C: several flag sets, each with its keys, retrievers and exporters

<!-- example: c/before/goff-proxy.yaml -->
```yaml
# goff-proxy.yaml
server:
  port: 1031
authorizedKeys:
  admin:
    - admin-key
flagsets:
  - name: Web
    apiKeys:
      - web-key
    retrievers:
      - kind: s3
        bucket: acme-flags
        item: shared/flags.goff.yaml
      - kind: s3
        bucket: acme-flags
        item: web/flags.goff.yaml
    exporters:
      - kind: s3
        bucket: acme-web-events
        path: web/
        format: parquet
  - name: mobile
    apiKeys:
      - mobile-key
      - mobile-beta-key
    retrievers:
      - kind: s3
        bucket: acme-flags
        item: shared/flags.goff.yaml
      - kind: file
        path: /goff/mobile.goff.yaml
    exporters:
      - kind: googleStorage
        bucket: acme-mobile-events
```

Steps taken:

- Form: flag sets. The name `Web` becomes `web`.
- The `s3` flag files are read in place: `shared/flags.goff.yaml` (read by both flag sets, so named twice) and
  `web/flags.goff.yaml`. The `file` retriever of `mobile` is copied to `flags/mobile.yaml` in the bucket.
- The flag set files keep the retriever order: the later file wins on a duplicate flag key.
- Each exporter moves to the relay. The `s3` exporter needs a connection for `acme-web-events`.
- Report: both exporters now receive the events of both flag sets.

<!-- example: c/after/bootstrap.yaml -->
```yaml
# bootstrap.yaml
version: 2
connections:
  control: {type: s3, region: eu-west-1, bucket: acme-flags}
  web-events: {type: s3, region: eu-west-1, bucket: acme-web-events}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
exporters:
  web-events-s3:
    kind: s3
    connection: web-events
    path: web/
    format: parquet
  mobile-events-gcs:
    kind: googleStorage
    bucket: acme-mobile-events
auth:
  adminKeys: [admin-key]
```

<!-- example: c/after/flagsets/web.yaml -->
```yaml
# s3://acme-flags/flagsets/web.yaml
apiKeys: [web-key]
flags:
  - key: shared/flags.goff.yaml
  - key: web/flags.goff.yaml
```

<!-- example: c/after/flagsets/mobile.yaml -->
```yaml
# s3://acme-flags/flagsets/mobile.yaml
apiKeys: [mobile-key, mobile-beta-key]
flags:
  - key: shared/flags.goff.yaml
  - key: flags/mobile.yaml
```

Manual steps: copy `/goff/mobile.goff.yaml` to `s3://acme-flags/flags/mobile.yaml`; upload the two flag set files to
`flagsets/`. The flag files stay outside `flagsets/`.

### Example D: Kafka, OpenTelemetry and logging

<!-- example: d/before/goff-proxy.yaml -->
```yaml
# goff-proxy.yaml
logLevel: debug
logFormat: logfmt
hideBanner: true
enablePprof: true
server:
  port: 1031
  monitoringPort: 1032
openTelemetryOtlpEndpoint: otel-collector:4317
otel:
  service:
    name: acme-flags
  traces:
    sampler: parentbased_traceidratio
retrievers:
  - kind: file
    path: /goff/flags.goff.yaml
exporters:
  - kind: kafka
    kafka:
      topic: goff-events
      addresses:
        - kafka-1:9092
        - kafka-2:9092
    flushInterval: 5000
    maxEventInMemory: 5000
authorizedKeys:
  evaluation:
    - app-key
```

Steps taken:

- `logFormat: logfmt` becomes `text`. `enablePprof` needs the `ops` listener that `monitoringPort` creates.
- Tracing: the endpoint and the service name move under `observability.tracing`. The ratio of the sampler comes from
  the variable `OTEL_TRACES_SAMPLER_ARG`: add it to the manual steps.
- The Kafka settings keep their keys and move under the exporter name.

<!-- example: d/after/bootstrap.yaml -->
```yaml
# bootstrap.yaml
version: 2
server:
  hideBanner: true
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: ":1032", role: ops}
  ops:
    pprof: {enabled: true}
observability:
  logging: {level: debug, format: text}
  tracing:
    otlpEndpoint: "otel-collector:4317"
    serviceName: acme-flags
    sampler: parentbased_traceidratio
connections:
  control: {type: file, path: /var/lib/semaphore/control}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
exporters:
  events-kafka:
    kind: kafka
    flushInterval: 5s
    maxEventInMemory: 5000
    kafka:
      topic: goff-events
      addresses: ["kafka-1:9092", "kafka-2:9092"]
```

<!-- example: d/after/flagsets/main.yaml -->
```yaml
# /var/lib/semaphore/control/flagsets/main.yaml
apiKeys: [app-key]
flags:
  - key: flags/flags.yaml
```

Manual steps: set `OTEL_TRACES_SAMPLER_ARG` (for example `0.1`); the relay needs a reachable Kafka cluster to start
the exporter.

### Example E: a file with settings that cannot be converted

<!-- example: e/before/goff-proxy.yaml -->
```yaml
# goff-proxy.yaml
server:
  port: 1031
logLevel: info
pollingInterval: 120000
startWithRetrieverError: true
disableNotifierOnInit: true
exporterCleanQueueInterval: 2m
disableVersionHeader: true
envVariablePrefix: GOFF_
fileFormat: toml
swagger:
  enabled: true
  host: flags.acme.example
jaeger:
  sampler:
    refresh:
      interval: 30s
otel:
  traces:
    sampler: jaeger_remote
retrievers:
  - kind: github
    repositorySlug: acme/flag-config
    branch: main
    path: flags/flags.toml
    githubToken: <github-token>
exporters:
  - kind: file
    outputDir: /goff/events
    format: csv
    flushInterval: 10000
notifiers:
  - kind: slack
    slackWebhookUrl: https://hooks.slack.com/services/<webhook-path>
authorizedKeys:
  evaluation:
    - web-key
```

The output:

<!-- example: e/after/bootstrap.yaml -->
```yaml
# bootstrap.yaml
version: 2
server:
  listeners:
    - {name: api, address: ":1031"}
observability:
  logging: {level: info}
connections:
  repo:
    type: github
    repositorySlug: acme/flag-config
    branch: main
    githubToken: {fromEnv: GITHUB_TOKEN}
flagSets:
  pollInterval: 120s
  sources:
    - {connection: repo, key: flagsets/main.yaml}
exporters:
  events-file:
    kind: file
    outputDir: /goff/events
    format: csv
    flushInterval: 10s
notifiers:
  team-slack:
    kind: slack
    webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}
```

<!-- example: e/after/flagsets/main.yaml -->
```yaml
# flagsets/main.yaml, committed to acme/flag-config on main
apiKeys: [web-key]
flags:
  - key: flags/flags.toml
```

The flag file `flags/flags.toml` stays where it is in the repository (a TOML flag file is read as it is): the agent runs
`semaphore-cli lint` on a copy of it. The report it gives the user:

```text
Converted
- server.port -> server.listeners (api, :1031)
- logLevel -> observability.logging.level
- pollingInterval 120000 -> flagSets.pollInterval 120s
- retrievers (github) -> github connection repo (acme/flag-config, main), flag set file flagsets/main.yaml (1 key), flag file flags/flags.toml
- exporters[0] (file) -> exporters.events-file
- notifiers[0] (slack) -> notifiers.team-slack (URL read from SLACK_WEBHOOK_URL)
- authorizedKeys.evaluation (1 key) -> apiKeys of flagsets/main.yaml

Renamed or restructured
- slackWebhookUrl -> webhookUrl
- githubToken -> connections.repo.githubToken (read from GITHUB_TOKEN)

Dropped (no equivalent)
- startWithRetrieverError: a source that was never read keeps the relay not ready and ends the start at `startTimeout`
- disableNotifierOnInit: no key; the first generation notifies Slack
- exporterCleanQueueInterval: an exporter queue is bounded by maxEventInMemory
- disableVersionHeader: the version header is always sent
- envVariablePrefix: the variables are fixed (SEMAPHORE_*)
- swagger.enabled, swagger.host: there is no Swagger UI
- jaeger.sampler.refresh.interval, otel.traces.sampler jaeger_remote: no remote sampler; tracing was not
  configured (no endpoint), so nothing was written

Manual steps
- Commit flagsets/main.yaml to acme/flag-config on main
- Set GITHUB_TOKEN to a fine-grained token with read access to Contents (the old file held the token in clear text: do not copy it)
- Set SLACK_WEBHOOK_URL
```

## Behaviour differences

Only what the code does today.

- **Endpoints kept.** `/v1/feature/{key}/eval`, `/v1/allflags`, `/v1/data/collector`, `/v1/flag/change`,
  `/v1/flag/configuration`, `/ofrep/v1/evaluate/flags`, `/ofrep/v1/evaluate/flags/{key}`,
  `/openfeature/v0/manifest`, `/admin/v1/retriever/refresh`, `/health`, `/info`, `/metrics`, and the change streams
  `/stream/v1/ws/flag/change` and `/stream/v1/sse/flag/change`. See [endpoints](../relay-proxy/endpoints.md).
- **Endpoints dropped.** The Swagger UI.
- **Endpoints added.** `/livez`, `/readyz`, `/startupz` and `/admin/v1/flags/validate`.
- **Retriever refresh.** `POST /admin/v1/retriever/refresh` looks at the sources now. It does not read the old flag
  location.
- **Start with an unreachable store.**
  - The old relay stopped unless `startWithRetrieverError` was `true`.
  - `/readyz` answers `503` (`waiting-for-flag-sets`, or `flag-source-unread` after a failed first read) until every source has been read once; each flag set is served as soon as its own source has loaded. A source that was never read when `startTimeout` (one minute) passes ends the start: the relay exits with status 1. A source restored from `cacheDir` counts as read.
  - With `cacheDir`, a restart serves the last good generation at once.
  - See [probes](../relay-proxy/probes.md).
- **Reload.** The old relay watched its file and the retrievers. Semaphore looks at the sources every
  `flagSets.pollInterval` and applies a change of a flag set file or a flag file in place. A change of the
  bootstrap file needs a restart, except `auth.adminKeys` and `flagSets`, which `SIGHUP` reloads. See [live reload](../concepts/live-reload.md).
- **Keys.** Every request needs a key unless a flag set is public, see [API keys](#api-keys).
- **Exporters and notifiers.** They belong to the whole relay.
- **Limits.**
  - `server.collector.maxEvents` (default `20000`) and `server.collector.maxBodySize` (default `16MiB`): a larger
    request to `/v1/data/collector` gets `413` and nothing of it is queued.
  - `server.validateFlags.*` limit the body of `/admin/v1/flags/validate`.
  - `server.streams.maxConnections` (default `10000`) limits open change streams. See [stream limits](../relay-proxy/stream-limits.md).
- **Responses.** The evaluation answers are the same. `X-GOFEATUREFLAG-VERSION` and `X-SEMAPHORE-VERSION` are both
  sent, and `gofeatureflag_cacheable` next to `semaphore_cacheable`, see
  [rename to Semaphore](rename-to-semaphore.md).
- **Metrics.** The prefix is `semaphore_`. `observability.metrics.legacyNames: true` keeps `gofeatureflag_`, see
  [metric renames](metric-renames.md).
- **Rules.** Some JsonLogic rules evaluate differently, see [JsonLogic behaviour changes](jsonlogic-3-11.md).

## Validation

Run these commands in order. Stop at the first failure and fix its cause.

```shell
semaphore-cli config validate bootstrap.yaml
semaphore-cli config print --effective bootstrap.yaml
semaphore-cli lint flags/flags.yaml
```

- `config validate` prints `bootstrap.yaml: valid` and exits 0. An error prints the file, the key path and the line,
  and exits 2. It checks the shape of a secret reference, not that the variable is set.
- Run `lint` on every flag file. Use `-f json` for a JSON file.
- `lint` runs on the local copy of the flag file, before it goes in the bucket.

Start the relay with the variables of the manual steps set:

```shell
semaphore --config bootstrap.yaml --ops-listen :1032
curl -s http://localhost:1032/readyz
```

A healthy start logs these lines (JSON, shortened):

```text
"msg":"Starting semaphore relay proxy ...","address":":1031"
"msg":"runtime reload","outcome":"applied","code":"applied","generation":1
```

`/readyz` answers `{"state":"serving","ready":true}`. Adapt the address to the converted file: `/readyz` is served by the main listener, so the file needs no `ops` listener for it (`--ops-listen` adds one for `/info`, `/metrics` and the admin API). It works with `server.unixSocketPath` too: the ops listener stays on TCP. To move a listener without editing the file, set `SEMAPHORE_LISTEN`, but not with `server.unixSocketPath`.

An exporter that cannot start (for example a Kafka cluster that is not reachable) does not stop the relay: `/readyz`
and `/info` report it, and the other exporters keep running.

Check one evaluation with a key of a flag set:

```shell
curl -s -X POST http://localhost:1031/ofrep/v1/evaluate/flags/<flag-key> \
  -H 'X-API-Key: <key>' -H 'Content-Type: application/json' -d '{"context":{"targetingKey":"user-1"}}'
```

A wrong key answers `401`.

Final checklist for the agent:

- [ ] Every field of the old file is converted, in the manual steps or in the dropped list.
- [ ] `version: 2` is the first key and `config validate` says `valid`.
- [ ] No secret is written inline. Each `fromEnv` name is in the manual steps.
- [ ] Every flag file passes `semaphore-cli lint`.
- [ ] Flag set names match `^[a-z][a-z0-9-]{0,62}$` and no name is repeated. No flag file is under a source prefix.
- [ ] Every key of the old file is in a flag set or in `auth.adminKeys`, and no key is in two places.
- [ ] A public flag set exists only if the old relay was open.
- [ ] The relay starts and `/readyz` answers `200`.
- [ ] The report lists what was dropped and what the user must do.

## Report template

Give the user this block, filled in. Print counts of keys, not keys.

```text
GO Feature Flag configuration conversion

Converted
- <old key> -> <new key>

Renamed or restructured
- <what changed and why>

Dropped (no equivalent)
- <old key>: <what the user loses and what to do instead>

Behaviour changes to expect
- <for example: every exporter now receives the events of every flag set>

Manual steps
- <command, variable, bucket, permission or pipeline>

Files written
- bootstrap.yaml
- flags/<name>.yaml
- flagsets/<name>.yaml

Validation
- config validate: <result>
- start and /readyz: <result>
```
