# Fleet test

For developers. The user page is [Performance](../performance.md).

An end-to-end test that runs one relay proxy on a generated fleet: many flag sets, each with many flags of every shape
that matters for cost. It evaluates every flag set in parallel, publishes a reload in the middle of the run, and checks
every result against what the generator predicts. The code is in `internal/fleet`.

## Run it

```shell
# small size, every store kind and exporter without a container (part of `go test ./...`)
go test -race -run 'TestFleet_|TestE2E_FleetEvents_' -v ./internal/fleet

# small size with the S3 store and the S3 exporter (needs Docker)
go test -race -tags=docker -run 'TestE2E_Fleet' -v ./internal/fleet

# full size
SEMAPHORE_FLEET_SIZE=full go test -run 'TestFleet_|TestE2E_FleetEvents_' -v -timeout 60m ./internal/fleet
```

`SEMAPHORE_FLEET_SIZE` is `small` (default) or `full`.

| Size | Flag sets | Flags per set | Contexts per set | Runs |
|---|---|---|---|---|
| `small` | 6 | 26 | 8 | by default, in the pull request tests |
| `full` | 300 | 100 | 8 | every week in the `PGO and fleet run` workflow, and when asked |

## What it checks

- Every result (variant, value, reason, error code) is exact. After the reload only the new generation answers, and a
  bulk response never mixes two generations.
- A key of one flag set never reaches the flags of another: the answer is `404` `FLAG_NOT_FOUND`.
- Every store kind runs the same scenario: `file`, `http`, `googleStorage`, `azureBlobStorage` and `s3` (Docker).
- The event tests send a known set of events through the `file`, `webhook`, `log` and `s3` exporters and check that the
  sink got each one exactly once, and that `handed` equals `exported` with no failed flush and no drop.
- No goroutine is left after the relay stops.

The change stream and `/v1/flag/configuration` are not covered yet. The workflow `.github/workflows/pgo.yml` runs the
full size every Monday and produces the PGO profile from the same fleet, see [PGO](pgo.md).
