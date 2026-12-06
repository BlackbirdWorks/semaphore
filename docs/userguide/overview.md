# Semaphore user guide

Semaphore is a self-hosted feature flag service. You keep flag files in a bucket, a directory or a repository. The
relay proxy reads them and answers flag evaluations over HTTP. Your applications talk to it with the standard
OpenFeature SDKs and see a change within seconds. Nothing restarts.

Two terms you will meet:

- A flag set is a named group of flags that the relay serves together, optionally with its own API keys.
- OFREP is the OpenFeature Remote Evaluation Protocol, the HTTP API that the OpenFeature SDKs use to evaluate flags.

## Relay proxy

Run and operate the service.

- [Getting started](relay-proxy/getting-started.md): a directory of flag files, no Docker.
- [Getting started with S3](relay-proxy/getting-started-s3.md): the same with a bucket.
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

## Coming in the next parts of this guide

Writing flags, targeting and rollouts, segments, integrations (flag sources, exporters and notifiers), OpenFeature
and tracking, the Go module, the command line tools and migration.
