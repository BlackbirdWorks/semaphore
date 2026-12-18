# Documentation

Plain-Markdown documentation for the relay proxy and the Go engine.

## Start here
- [Relay proxy: getting started](relay-proxy/getting-started.md)
- [Core concepts](concepts/architecture.md)

## Relay proxy
- [Overview](relay-proxy/README.md)
- [Installation](relay-proxy/install.md)
- [Getting started](relay-proxy/getting-started.md) and [with a directory](relay-proxy/getting-started-file-store.md) (no emulator)
- [Bootstrap file](relay-proxy/bootstrap-config.md) (the configuration of the relay: connections, flag sets, API keys, exporters)
- [Client settings of a connection](relay-proxy/connection-client-settings.md) (the `client` section: pool and transport options of a connection)
- [Flag sets from your buckets](relay-proxy/flag-sources.md) (the relay finds flag set files in S3 or a directory and serves them; several buckets, rate limit, rollback), from [Google Cloud Storage](relay-proxy/flag-sources-gcs.md), from [Azure Blob Storage](relay-proxy/flag-sources-azure.md), from [an HTTP server](relay-proxy/flag-sources-http.md) from [a GitHub repository](relay-proxy/flag-sources-github.md) from [a GitLab project](relay-proxy/flag-sources-gitlab.md) from [a Bitbucket repository](relay-proxy/flag-sources-bitbucket.md) from [a Kubernetes ConfigMap](relay-proxy/flag-sources-kubernetes-configmap.md) from [MongoDB](relay-proxy/flag-sources-mongodb.md) from [PostgreSQL](relay-proxy/flag-sources-postgresql.md) and from [DynamoDB](relay-proxy/flag-sources-dynamodb.md)
- [Schema reference](reference/schema.md) (generated: bootstrap file and segments documents)
- [Relay core](relay-proxy/relay-core.md) (how the relay starts, reloads in place and shuts down)
- [Runbook](relay-proxy/runbook.md) (store outage, invalid flag set file, rejected change, `pendingRestart`, key rotation, rollback)
- [Security](relay-proxy/security.md) (admin keys, API keys, what is never logged, cache directory, TLS)
- [Probes and observability](relay-proxy/probes.md) (`/livez`, `/readyz`, `/startupz`, the `/info` config section and the metrics)
- [Observability](relay-proxy/observability.md) and [profiling](relay-proxy/profiling.md)
- [API endpoints](relay-proxy/endpoints.md)
- [Change stream limits](relay-proxy/stream-limits.md) (cap of open streams, reconnect jitter, key in a header)
- [Event accelerator](relay-proxy/event-accelerator.md) (look at the bucket as soon as S3 says something changed)
- [Client compatibility](relay-proxy/client-compatibility.md) (OpenFeature and OFREP provider test coverage)
- [Performance](performance.md) (what to expect: throughput, latency and thousands of flag sets, and the limits)
- [Advanced usage](relay-proxy/advanced-usage.md) (manual refresh, flag validation, FIPS)

## Concepts
- [Architecture](concepts/architecture.md)
- [Flag evaluation](concepts/flag-evaluation.md)
- [Evaluation context](concepts/evaluation-context.md)
- [Flag sets](concepts/flagset.md) (definition, API keys and what a key gets)
- [Live reload](concepts/live-reload.md) (what a reload keeps, flag-set states, what needs a restart)
- [Connections](concepts/connections.md)
- [Events and notifiers](concepts/events-and-notifiers.md)
- [How the relay picks up changes](concepts/picking-up-changes.md) (poll settings, failures, cache directory, metrics)
- [Directory as flag source](concepts/directory-flag-source.md)
- [Retrievers](concepts/retriever.md), [exporters](concepts/exporter.md), [notifiers](concepts/notifier.md)

## Configure flags
- [Flag format](configure-flags/create-flags.md)
- [Targeting rules](configure-flags/target-with-flags.md)
- [Segments](configure-flags/segments.md), [Segments - static](configure-flags/segments-static.md), [Segments - dynamic](configure-flags/segments-dynamic.md), [Inline lists or dynamic segments](configure-flags/segments-choosing.md) ([Redis](configure-flags/segments-redis.md), [Valkey](configure-flags/segments-valkey.md), [MongoDB](configure-flags/segments-mongodb.md))
- [Rollout strategies](configure-flags/rollout-strategies/README.md): [percentage](configure-flags/rollout-strategies/percentage.md), [progressive](configure-flags/rollout-strategies/progressive.md), [scheduled](configure-flags/rollout-strategies/scheduled.md), [experimentation](configure-flags/rollout-strategies/experimentation.md)
- [Custom bucketing](configure-flags/custom-bucketing.md)

## Integrations
- [Store your flags (retrievers)](integrations/retrievers/README.md)
- [Export evaluation data (exporters)](integrations/exporters/README.md)
- [Notify flag changes (notifiers)](integrations/notifiers/README.md)

## Using it from applications
- [OpenFeature SDKs with OFREP](openfeature/ofrep.md)
- SDK pages: [Go](openfeature/sdk-go.md), [Java](openfeature/sdk-java.md), [.NET](openfeature/sdk-dotnet.md), [JavaScript server](openfeature/sdk-javascript.md), [JavaScript web](openfeature/sdk-javascript-web.md), [Python](openfeature/sdk-python.md)
- [Caching flag results in an SDK](openfeature/client-caching.md) (the cacheable marker, `ETag`, the change stream and polling)
- [Flag usage tracking](tracking/flag-usage-tracking.md) and [tracking API](tracking/tracking-api.md)

## Go module
- [Getting started](go-module/getting-started.md)
- [Configuration](go-module/configuration.md)
- [Store flags](go-module/store_file.md), [target a user](go-module/target_user.md), [collect data](go-module/data_collection.md), [notifiers](go-module/notifier.md)
- [Flag and segments files (Go package `flagspec`)](go-module/flagspec.md) (the flag file and segments file types and checks of the Go package)
- [Segment stores](go-module/segment-stores.md) (Redis and Valkey segment providers, for embedding the engine)

## Migration
- [Migrate from GO Feature Flag](migration/from-go-feature-flag.md)
- [Converting a GO Feature Flag configuration (for agents)](migration/goff-config-conversion.md)
- [Rename to Semaphore (old names that are still accepted)](migration/rename-to-semaphore.md)
- [Prometheus metric renames](migration/metric-renames.md)
- [Removal of `ffuser` and the `user` request field](migration/remove-ffuser.md)
- [Removal of the package-level singleton client](migration/remove-singleton.md)
- [JsonLogic behaviour changes (`jsonlogic` v3.11.0)](migration/jsonlogic-3-11.md)
- [JSON handling (`encoding/json/v2`)](migration/json-v2.md)

## Tooling
- [Command line](tooling/cli.md): [evaluate](tooling/evaluate.md), [lint](tooling/linter.md), [generate](tooling/generate.md), [config](tooling/config.md), [segment](tooling/segment.md)
- [Auto-complete (JSON schema)](tooling/autocomplete.md)

## Contributing
- [Contributing / internals](dev/README.md) (for people who work on Semaphore itself: releasing, PGO, test fleet, performance harness)
