# Performance

What to expect from one relay on a commodity 4-core machine. Treat the numbers as a comparison between modes, not as a
capacity promise: client and server ran on the same machine.

| | Result |
|---|---|
| Single-flag evaluation over HTTP/1.1 | about 60,000 per second, median latency about 0.1 ms |
| Bulk evaluation of 48 flags | about 20,000 requests per second (about 950,000 flag evaluations per second) |
| Fleet of 5000 flag sets x 100 flags, cold start | 0.47 s |
| Swap a generation that changes every flag set | 0.32 s |
| Change of one flags object | 3.2 ms |

## What to do with it

- **Use bulk when a client needs most flags for a context** (page load, app startup, cache refresh). Use the single-flag
  endpoint when you need one or two flags.
- **Size clients by latency.** More concurrent workers than CPUs adds latency, not throughput.
- **Leave `server.enableH2C` off for speed.** On a fast local link HTTP/2 was slower than HTTP/1.1 keep-alive. Enable
  it when clients or proxies already speak h2c and you want fewer connections.
- **Send the `ETag` back.** A request that holds the tag of the flag change or configuration answer is answered `304`;
  see [ETag on the bulk evaluation](../openfeature/ofrep.md#etag-on-the-bulk-evaluation).

## Limits

- The fleet of 5000 flag sets x 100 flags takes about 197 MB of memory at a cold start, and about 175 MB while a generation that changes every flag set is swapped in.
- Only single evaluations record exporter events; a bulk request does not.
- `h2` (HTTP/2 over TLS) was not measured, see [TLS and HTTP/2](../relay-proxy/bootstrap-config.md#tls-and-http-2).
- A stored object or array value takes its encoded size plus about 250 bytes. The gauge `semaphore_config_encoded_bytes`
  reports the bytes of the running generation.
- A value larger than 64 KiB is not stored, and once the stored values of one flags object reach 16 MiB the others are
  not stored. They are encoded by the request instead. A flag with `scheduledRollout` is never stored.
- The relay uses `encoding/json/v2`, the default JSON implementation of Go 1.27. Building with `GOEXPERIMENT=nojsonv2` is not supported.
- A cold start with a [cache directory](../relay-proxy/flag-sources.md#cache-directory) fetches no object. Without it, the relay
  fetches every object once.
