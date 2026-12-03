# Architecture

## Overview

Semaphore has two ways to run:

- **Relay proxy**: a stateless HTTP server used by applications via [OpenFeature SDKs](https://openfeature.dev) and [OFREP](../openfeature/ofrep.md).
- **Go module**: embed the evaluation engine directly inside a Go service with no separate proxy process.

Both share the exact same evaluation engine.

```mermaid
flowchart LR
    you["You\n(flag files and flag set files)"] --> store["Flag source\n(S3, Google Cloud Storage or Azure bucket, HTTP server, GitHub repository, GitLab project, Bitbucket repository, Kubernetes ConfigMap, MongoDB collection, PostgreSQL table, Redis server or directory)"]
    store -->|"poll"| proxy["Semaphore Relay Proxy\n(In-Memory Cache + Rules Engine)"]
    apps["Applications\n(OpenFeature SDK + OFREP)"] <-->|"HTTP / OFREP"| proxy
    proxy --> exporters["Exporters\n(Feature + Tracking Events)"]
    exporters --> sinks["Analytics & Storage\n(S3, Kafka, OTel, Webhook)"]
    proxy --> notifiers["Notifiers\n(On Flag Change)"]
    notifiers --> alerts["Alerts\n(Slack, Discord, Teams, Webhook)"]
```

## Components

### OpenFeature SDKs and OFREP

Applications use standard [OpenFeature](https://openfeature.dev) SDKs with an [OFREP](../openfeature/ofrep.md) (OpenFeature Remote Evaluation Protocol) provider talking to the relay proxy over HTTP. Semaphore does not ship language-specific providers.

### Relay Proxy

- Single stateless Go binary with no database dependency.
- Polls flag set files in an S3, Google Cloud Storage or Azure Blob Storage bucket, an HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository, a Kubernetes ConfigMap, a MongoDB collection, a PostgreSQL table, a Redis server or a directory, loads the flag sets into memory, and swaps them in place when a file changes.
- See the [Relay Proxy docs](../relay-proxy/README.md) to get started.

### Core pipelines

- **[Flag sources](picking-up-changes.md)**: the buckets the relay polls for flag set files. In the Go module, [retrievers](retriever.md) fetch flag definitions from files, object storage, Git, Kubernetes, or databases.
- **[Notifiers](notifier.md)**: alert external systems (Slack, Discord, Microsoft Teams, webhooks) when flag definitions change.
- **[Exporters](exporter.md)**: send flag evaluation and tracking events to analytics or monitoring sinks.
