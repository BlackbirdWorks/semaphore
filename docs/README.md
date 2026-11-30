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
- [Flag sets from your buckets](relay-proxy/flag-sources.md) (the direct way: the relay finds flag set files in S3 and serves them, no publish step)
- [Two ways to run](relay-proxy/direct-or-published.md) (direct flag sources or a published manifest)
- [Schema reference](reference/schema.md) (generated: bootstrap file, manifest, flag-set and segments documents)
- [Relay core](relay-proxy/relay-core.md) (how the relay starts, reloads in place and shuts down)
- [Runbook](relay-proxy/runbook.md) (store outage, bad object, rejected generation, `pendingRestart`, key rotation, rollback)
- [Security](relay-proxy/security.md) (admin keys, API keys, what is never logged, cache directory, TLS)
- [Probes and observability](relay-proxy/probes.md) (`/livez`, `/readyz`, `/startupz`, the `/info` config section and the metrics)
- [Observability](relay-proxy/observability.md) and [profiling](relay-proxy/profiling.md)
- [API endpoints](relay-proxy/endpoints.md)
- [Change stream limits](relay-proxy/stream-limits.md) (cap of open streams, reconnect jitter, key in a header)
- [Event accelerator](relay-proxy/event-accelerator.md) (poll the manifest as soon as S3 says it changed)
- [Client compatibility](relay-proxy/client-compatibility.md) (OpenFeature and OFREP provider test coverage)
- [Performance](performance.md) (what to expect: throughput, latency and thousands of flag sets, and the limits)
- [Advanced usage](relay-proxy/advanced-usage.md) (manual refresh, flag validation, FIPS)

## Concepts
- [Architecture](concepts/architecture.md)
- [Flag evaluation](concepts/flag-evaluation.md)
- [Evaluation context](concepts/evaluation-context.md)
- [Flag sets](concepts/flagset.md) (definition, API keys and what a key gets)
- [Live reload](concepts/live-reload.md) (what a reload keeps, flag-set states, what needs a restart)
- [Manifest and document model](concepts/manifest-and-documents.md)
- [Connections](concepts/connections.md)
- [Events and notifiers](concepts/events-and-notifiers.md)
- [Control-plane polling](concepts/control-plane-polling.md) (poll settings, request budget, failures, cache directory)
- [Control-plane file store](concepts/control-plane-file-store.md)
- [Control-plane HTTP store](concepts/control-plane-http-store.md)
- [Control-plane Google Cloud Storage and Azure Blob Storage stores](concepts/control-plane-cloud-stores.md)
- [Manifest signing](relay-proxy/manifest-signing.md) (ed25519 signature of the manifest, verified by the relay)
- [Retrievers](concepts/retriever.md), [exporters](concepts/exporter.md), [notifiers](concepts/notifier.md)

## Configure flags
- [Flag format](configure-flags/create-flags.md)
- [Targeting rules](configure-flags/target-with-flags.md)
- [Segments](configure-flags/segments.md), [Segments - static](configure-flags/segments-static.md), [Segments - dynamic](configure-flags/segments-dynamic.md), [Inline lists or dynamic segments](configure-flags/segments-choosing.md) ([Redis](configure-flags/segments-redis.md), [Valkey](configure-flags/segments-valkey.md))
- [Rollout strategies](configure-flags/rollout-strategies/README.md): [percentage](configure-flags/rollout-strategies/percentage.md), [progressive](configure-flags/rollout-strategies/progressive.md), [scheduled](configure-flags/rollout-strategies/scheduled.md), [experimentation](configure-flags/rollout-strategies/experimentation.md)
- [Custom bucketing](configure-flags/custom-bucketing.md)

## Integrations
- [Store your flags (retrievers)](integrations/retrievers/README.md)
- [Export evaluation data (exporters)](integrations/exporters/README.md)
- [Notify flag changes (notifiers)](integrations/notifiers/README.md)

## Using it from applications
- [OpenFeature SDKs with OFREP](openfeature/ofrep.md)
- [Caching flag results in an SDK](openfeature/client-caching.md) (the cacheable marker, `ETag`, the change stream and polling)
- [Flag usage tracking](tracking/flag-usage-tracking.md) and [tracking API](tracking/tracking-api.md)

## Go module
- [Getting started](go-module/getting-started.md)
- [Configuration](go-module/configuration.md)
- [Store flags](go-module/store_file.md), [target a user](go-module/target_user.md), [collect data](go-module/data_collection.md), [notifiers](go-module/notifier.md)
- [Control plane document format](go-module/controlplane.md) (manifest, flag-set documents and flag objects for publishers)
- [Segment stores](go-module/segment-stores.md) (Redis and Valkey segment providers, for embedding the engine)
- [Document versions and compatibility](go-module/document-versioning.md)
- [Publish to S3 (`s3publish`)](go-module/s3publish.md) (upload protocol: objects first, manifest last, conditional writes)

## Migration
- [Migrate from GO Feature Flag](migration/from-go-feature-flag.md)
- [Converting a GO Feature Flag configuration (for agents)](migration/goff-config-conversion.md)
- [Rename to Semaphore (old names that are still accepted)](migration/rename-to-semaphore.md)
- [Prometheus metric renames](migration/metric-renames.md)
- [Removal of `ffuser` and the `user` request field](migration/remove-ffuser.md)
- [Removal of the package-level singleton client](migration/remove-singleton.md)
- [JsonLogic behaviour changes (`jsonlogic` v3.11.0)](migration/jsonlogic-3-11.md)

## Tooling
- [Command line](tooling/cli.md): [evaluate](tooling/evaluate.md), [lint](tooling/linter.md), [generate](tooling/generate.md), [publish](tooling/publish.md), [config](tooling/config.md), [segment](tooling/segment.md)
- [Auto-complete (JSON schema)](tooling/autocomplete.md)

## Contributing
- [Contributing / internals](dev/README.md) (for people who work on Semaphore itself: releasing, PGO, test fleet, performance harness)
