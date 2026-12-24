# Developer documentation

For people who work on Semaphore itself. Users of the relay or of the Go module do not need these pages: start at the
[documentation index](../userguide/overview.md).

- [Architecture](architecture.md) (the layers, the import rules the tests enforce, where a new adapter goes)
- [The change source and the flag data](change-source.md) (the port between a store and the flag data, events, claim rules, dates, the object store port)
- [Ports and capabilities](ports-and-capabilities.md) (optional behaviour is part of a port, wrappers forward it, the check that keeps it so)
- [Logging](logging.md) (the logger comes from the context; the `component` values)
- [Telemetry](telemetry.md) (instrumented clients, how to add one, the OpenTelemetry export)
- [Releasing](releasing.md) (cut, verify and roll back a release; what a release publishes)
- [PGO](pgo.md) (profile-guided optimisation of the relay: how the profile is produced, reviewed and used)
- [Fleet test](fleet-test.md) (a seeded fleet of flag sets evaluated in parallel through one relay, with a change in the middle)
- [Scale test](scale.md) (thousands of flag sets reloaded in place: how to run the full size)
- [Performance](performance.md) (the soak harness, the benchmarks of the hot paths and how to run them, the figures, object and array value encoding)
- [Segment stores: internals](segment-stores.md) (cache, coalescing, breaker, lifecycle, library retries, cluster notes, how to add a store kind)
- [Segment data contract](segment-data-contract.md) (format `1` keys, types, ID normalization, limits, metadata fields, usage keys, evolution rules, replay vectors)
- [Segments: engine internals](segments-engine.md) (how a rule is evaluated against a provider, the provider contract, static segments in the relay)
- [Documents and engine statistics](documents-and-engine.md) (wire rules of the `flagspec` document package, conformance vectors, query cache statistics)
- [Relay internals](relay-internals.md) (details removed from user pages: event accounting, OFREP answer memory, stream revocation, percentage buckets, the WebSocket broadcast)
