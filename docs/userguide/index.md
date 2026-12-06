---
layout: home

hero:
  name: Semaphore
  text: Feature flags you run yourself
  tagline: Keep flag files in a bucket or a directory. The relay serves them to any OpenFeature SDK.
  actions:
    - theme: brand
      text: Get started
      link: /relay-proxy/getting-started
    - theme: alt
      text: Guide overview
      link: ./overview

features:
  - title: Files, not a database
    details: Write flags as YAML, JSON or TOML. Change a file and the relay serves the change within seconds.
  - title: Standard clients
    details: Use any OpenFeature SDK with OFREP. No vendor library is needed in your application.
    link: /openfeature/ofrep
    linkText: OFREP and SDKs
  - title: Many places to read from
    details: S3, a directory, GitHub, GitLab, Redis, MongoDB, PostgreSQL and more.
  - title: Easy to operate
    details: One bootstrap file, health probes, Prometheus metrics and OpenTelemetry traces.
---
