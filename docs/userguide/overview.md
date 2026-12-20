# Semaphore user guide

Semaphore is a self-hosted feature flag service. You keep flag files in a bucket, a directory or a repository. The
relay proxy reads them and answers flag evaluations over HTTP. Your applications talk to it with the standard
OpenFeature SDKs and see a change within seconds. Nothing restarts.

Three terms you will meet:

- A flag set is a named group of flags that the relay serves together, optionally with its own API keys.
- OFREP is the OpenFeature Remote Evaluation Protocol, the HTTP API that the OpenFeature SDKs use to evaluate flags.
- The ops port is an optional second listener for metrics and admin calls; the main port serves clients. Health probes are on both ports.

## Relay proxy

Run and operate the service.

- [Getting started](relay-proxy/getting-started.md): a directory of flag files, no Docker.
- [Getting started with S3](relay-proxy/getting-started-s3.md): the same with a bucket.
- [Flags in S3, audiences in Valkey](relay-proxy/s3-and-valkey.md): the production setup, with segments and the metrics to watch.
- [Full example](relay-proxy/full-example.md): a runnable setup with a flag file, a client and every command.
- [Install](relay-proxy/install.md): archives, images and building from source.
- [Bootstrap file](relay-proxy/bootstrap-config.md): the one configuration file.
- [Flag sources](relay-proxy/flag-sources.md): every place the relay can read flag files from.
- [Endpoints](relay-proxy/endpoints.md): what the main port and the ops port serve.
- [Probes and metrics](relay-proxy/probes-and-metrics.md): health checks, `/info` and Prometheus.
- [Tracing](relay-proxy/tracing.md): OpenTelemetry traces.
- [Security](relay-proxy/security.md): API keys, admin keys and TLS.
- [Run, reload and stop](relay-proxy/run-reload-stop.md): start, `SIGHUP` and shutdown.
- [Public flag sets](relay-proxy/public-flag-sets.md): serve flags without an API key.
- [Troubleshooting](relay-proxy/troubleshooting.md): symptom, cause and fix.

## Configure flags

- [Flag format](configure-flags/create-flags.md): the files that hold your flags.
- [Targeting rules](configure-flags/target-with-flags.md): who gets which variation.
- [Rollouts](configure-flags/rollouts.md): percentages, schedules and experiments.
- [Segments](configure-flags/segments.md), [static segments](configure-flags/segments-static.md) and
  [dynamic segments](configure-flags/segments-dynamic.md).
- [Custom bucketing](configure-flags/custom-bucketing.md): choose what a rollout groups users by.

## Integrations

- [Flag sources](integrations/retrievers/README.md): where the relay reads flag files from.
- [Exporters](integrations/exporters/README.md): send evaluation events and usage counts away.
- [Notifiers](integrations/notifiers/README.md): tell a chat or a webhook when flags change.

## OpenFeature, tracking and usage

- [OFREP](openfeature/ofrep.md): evaluate flags from any OpenFeature SDK.
- [Caching in an SDK](openfeature/client-caching.md): when a client may keep an answer.
- [Flag usage tracking](tracking/flag-usage-tracking.md), the [tracking API](tracking/tracking-api.md) and
  [reading usage](tracking/reading-usage.md).

## Go module, tooling and migration

- Go module: [getting started](go-module/getting-started.md), [configuration](go-module/configuration.md),
  [targeting](go-module/targeting.md), [flag files in Go](go-module/flagspec.md) and
  [segment stores](go-module/segment-stores.md).
- Command line: [overview](tooling/cli.md), [evaluate](tooling/evaluate.md), [lint](tooling/lint.md),
  [config](tooling/config.md), [segment](tooling/segment.md) and [generate a manifest](tooling/generate.md).
- [Migrate from GO Feature Flag](migration/from-go-feature-flag.md).

## Reference

- [Schema reference](reference/schema.md): every key of the bootstrap file and the flag files.
- [Runbook](reference/runbook.md)
- [Probes](reference/probes.md)
- [Observability](reference/observability.md)
- [Stream limits](reference/stream-limits.md)
- [Event accelerator](reference/event-accelerator.md)
- [Connection client settings](reference/connection-client-settings.md)
- [Live reload](reference/live-reload.md)
- [Picking up changes](reference/picking-up-changes.md)
- [Directory as flag source](reference/directory-flag-source.md)
- [MinIO as a flag source](reference/minio-retriever.md)
- [MinIO as an export target](reference/minio-exporter.md)
- [Client compatibility](reference/client-compatibility.md)
- [Performance](reference/performance.md)
- [Metric renames](reference/metric-renames.md)
- [Names kept from GO Feature Flag](reference/rename-to-semaphore.md)
- [Client caching in detail](reference/client-caching-details.md)
- [Custom flag source ports](reference/custom-retriever-ports.md)
- [Custom exporter ports](reference/custom-exporter-ports.md)
- [Bootstrap file keys and reload](reference/bootstrap-keys.md)
- [Choosing a segment store](reference/segments-choosing.md)
- [Segment store setup and outages](reference/segments-store-setup.md)
- [Segments in Redis](reference/segments-redis.md)
- [Segments in Valkey](reference/segments-valkey.md)
- [Segments in MongoDB](reference/segments-mongodb.md)
- [Static segments: formats](reference/segments-static-formats.md)
