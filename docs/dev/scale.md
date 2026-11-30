# Scale: the test and how to run it

For developers. The user page is [Performance](../performance.md).

The relay targets thousands of flag sets, each with dozens to a hundred flags, reloaded in place and atomically. The
suite proves it at 5000 flag sets x 100 flags (500,000 flags).

What to expect on a commodity 4-core machine at that size:

| | Time | Memory |
|---|---|---|
| Cold start (build the whole fleet) | 0.47 s | 197 MB |
| Swap a generation that changes every flag set | 0.32 s | 175 MB |
| Change one flags object (ten flag sets) | 3.2 ms | 1.3 MB |

- A change of one flags object rebuilds only the flag sets that list it: the cost follows the change, not the fleet.
- A reader that evaluates during a swap never gets a failed evaluation or a mix of two generations.
- A restart with a current [state directory](../concepts/control-plane-polling.md) fetches no object. Without a current
  state directory, the relay fetches every object once. See [Reload in place](../relay-proxy/relay-core.md#reload-in-place).

Run the full size with the `bench` build tag:

```shell
go test -race -tags=bench -run TestScale ./cmd/relayproxy/flagruntime ./cmd/relayproxy/controlsource
```

During reloads, `BenchmarkScaleReadersDuringSwaps` reports the p99 evaluation latency and fails on any failed
evaluation. It does not compare that latency with the latency outside a reload.
