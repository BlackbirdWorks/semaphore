# Developer documentation

For people who work on Semaphore itself. Users of the relay or of the Go module do not need these pages: start at the
[documentation index](../README.md).

- [Releasing](releasing.md) (cut, verify and roll back a release; what a release publishes)
- [PGO](pgo.md) (profile-guided optimisation of the relay: how the profile is produced, reviewed and used)
- [Fleet test](fleet-test.md) (a seeded fleet of flag sets evaluated in parallel through one relay, with a reload)
- [Scale test](scale.md) (thousands of flag sets reloaded in place: how to run the full size)
- [Performance harness](performance.md) (the soak harness, object and array value encoding)
- [Segment stores: internals](segment-stores.md) (cache, coalescing, breaker, lifecycle, library retries, cluster notes)
