# Relay Proxy

The **relay proxy** is the stateless HTTP backend for Semaphore. It reads flag sets from flag set files in S3, Google Cloud Storage, Azure Blob Storage, an HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository, a Kubernetes ConfigMap, a MongoDB collection, a PostgreSQL table, a DynamoDB table, a Redis server or a directory, keeps them in memory, and serves evaluations to any [OpenFeature](https://openfeature.dev) SDK using [OFREP](../openfeature/ofrep.md).

## Key traits

- **Stateless and lightweight**: single Go binary with no database required.
- **Always up to date**: polls the flag set files and applies a change after one poll, without a restart.
- **Drop-in OpenFeature backend**: use standard OpenFeature SDKs in any language without custom providers.

> [!NOTE]
> If you only need flag evaluation inside a Go service, you can embed the [Go module](../go-module/getting-started.md) directly instead of running the relay proxy.

## Next steps

- [Getting started](getting-started.md) — run the relay proxy locally in a few minutes.
- [Installation](install.md) — Docker images, release binaries, and FIPS 140-3 builds.
- [Flag sets from your buckets](flag-sources.md) — how the relay finds and serves your flag set files.
- [Bootstrap file reference](bootstrap-config.md) — connections, flag set sources, listeners, exporters and notifiers.
