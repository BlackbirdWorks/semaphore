# Performance: the soak harness

For developers. The user page is [Performance](../performance.md). The numbers below come from the harness.

On a commodity 4-core machine, one relay proxy answers about 60,000 single-flag evaluations per second over HTTP/1.1
with a median latency around 0.1 ms. A bulk request that returns 48 flags answers about 20,000 times per second, which
is about 950,000 flag evaluations per second. The numbers come from the soak harness in `internal/loadtest`, with the
client and the server on the same machine. Treat them as a comparison between modes, not as a capacity promise.

Repeat one measurement with:

```shell
go run ./internal/loadtest/cmd/soak -target relay -endpoint ofrep-bulk -protocol h2c \
  -workers 64 -exporter discard -duration 40s -interval 5s -warmup 2
```

## Object and array values

Object and array variation values are encoded once, when the flags are loaded, so a bulk answer of large objects (about
2 KiB each) costs roughly 40% less time.

- A stored value takes its encoded size plus about 250 bytes: 1,000 flags with two 2 KiB object variations hold about
  4.5 MiB. The gauge `semaphore_config_encoded_bytes` reports the bytes of the running generation.
- A value larger than 64 KiB is not stored, and once the stored values of one flags object reach 16 MiB the others are
  not stored. They are encoded by the request instead. A flag with `scheduledRollout` is never stored.
- The relay needs the default JSON implementation of Go 1.27. Building with `GOEXPERIMENT=nojsonv2` is not supported.

## Conditional requests

A request that holds the tag of the flag change or configuration answer is answered `304` without building the body, so
the cost does not depend on the number of flags. A bulk request that holds a tag the relay remembers is answered without
an evaluation, see [ETag on the bulk evaluation](../openfeature/ofrep.md#etag-on-the-bulk-evaluation).
