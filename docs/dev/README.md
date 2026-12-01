# Developer documentation

For people who work on Semaphore itself. Users of the relay or of the Go module do not need these pages: start at the
[documentation index](../README.md).

- [Ports and capabilities](architecture.md) (the change source port and the flag data, the claim rules; optional behaviour is part of a port, wrappers forward it, the check that keeps it so)
- [Releasing](releasing.md) (cut, verify and roll back a release; what a release publishes)
- [PGO](pgo.md) (profile-guided optimisation of the relay: how the profile is produced, reviewed and used)
- [Fleet test](fleet-test.md) (a seeded fleet of flag sets evaluated in parallel through one relay, with a change in the middle)
- [Scale test](scale.md) (thousands of flag sets reloaded in place: how to run the full size)
- [Performance](performance.md) (the soak harness, the benchmarks of the hot paths and how to run them, the allocation guard, the figures, object and array value encoding)
- [Segment stores: internals](segment-stores.md) (cache, coalescing, breaker, lifecycle, library retries, cluster notes)
- [Segments: engine internals](segments-engine.md) (how a rule is evaluated against a provider, the provider contract, static segments in the relay)
- [Documents and engine statistics](documents-and-engine.md) (wire rules of the `controlplane` document package, conformance vectors, query cache statistics)
- [Relay internals](relay-internals.md) (details removed from user pages: event accounting, OFREP answer memory, stream revocation, percentage buckets)
