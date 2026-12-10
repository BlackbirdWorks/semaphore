---
layout: home

hero:
  name: Semaphore
  text: Self-hosted feature flags, built for speed.
  tagline: A lightweight feature flag relay proxy and embeddable Go engine with native OpenFeature OFREP support.
  actions:
    - theme: brand
      text: Get Started
      link: /relay-proxy/getting-started
    - theme: alt
      text: Documentation Index
      link: /overview
    - theme: alt
      text: View on GitHub
      link: https://github.com/BlackbirdWorks/semaphore

features:
  - icon: 🔌
    title: OpenFeature & OFREP Native
    details: Use standard OpenFeature SDKs in any language over HTTP using the OpenFeature Remote Evaluation Protocol (OFREP).
  - icon: ⚡
    title: Stateless Relay Proxy
    details: Single Go binary or container image with zero database dependencies, hot reloading, Flag Sets, and FIPS 140-3 builds.
  - icon: 🗄️
    title: Store Flags Anywhere
    details: Put YAML, JSON, or TOML flag files in S3, Google Cloud Storage, Azure Blob Storage, an HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository, a Kubernetes ConfigMap, a MongoDB collection, a PostgreSQL table, a DynamoDB table, a Redis server or a directory for the relay proxy; the Go module reads many more sources.
  - icon: 🎯
    title: Rich Rollout Strategies
    details: Target users with query rules, consistent percentage splits, progressive ramps, scheduled rollouts, experimentation windows, and custom bucketing keys.
  - icon: 📡
    title: Export & Notify
    details: Stream evaluation events to S3, Kinesis, Kafka, Pub/Sub, BigQuery, OpenTelemetry, or webhooks, and alert Slack, Discord, or Teams on changes.
  - icon: 🧩
    title: Embeddable Go Engine
    details: Embed the core evaluation engine directly inside Go services with no network hop when you do not need a separate proxy.
---

## Quick Start

Build and run the relay proxy locally on the example file store, or pull the container image from `ghcr.io/blackbirdworks/semaphore`:

```shell
task build-relayproxy        # binary: out/bin/semaphore
cd internal/relay/testdata/dockerhub-example   # a bootstrap file and a file store with flags
../../../../out/bin/semaphore --config bootstrap.yaml
```

Note: in these pages `<your-api-key>` stands for your own API key. Choose a string for the `apiKeys` of your flag set and send that same string in requests.

Evaluate a flag through OFREP from another terminal (the example flag set has the API key `<your-api-key>`):

```shell
curl -s http://localhost:1031/ofrep/v1/evaluate/flags/flag-only-for-admin -X POST \
  -H 'Content-Type: application/json' -H 'X-API-Key: <your-api-key>' \
  --data-raw '{"context": {"targetingKey": "user-123", "admin": true}}'
```

Put your flags and flag set files in an S3, Google Cloud Storage or Azure Blob Storage bucket, an HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository, a Kubernetes ConfigMap, a MongoDB collection, a PostgreSQL table, a DynamoDB table, a Redis server or a directory and the relay serves them: see [Getting started](relay-proxy/getting-started.md) (or [without an emulator](relay-proxy/getting-started-file-store.md)). To roll back, put the old file back.
