# Fleet test

For developers. The user page is [Performance](../performance.md).

An end-to-end test that runs one relay proxy on a generated fleet: many flag sets, each with many flags of every shape
that matters for cost. It evaluates every flag set in parallel, changes the flag set files in the middle of the run, and checks
every result against what the generator predicts. The code is in `internal/fleet`.

## Run it

```shell
# small size, the stores and the exporters that need no container (part of `go test ./...`)
go test -race -run 'TestFleet_|TestE2E_FleetEvents_' -v ./internal/fleet

# small size with the S3 source and the S3, SQS and Kinesis exporters (needs Docker)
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

- Every result (variant, value, reason, error code) is exact. After the change in the files only the new generation answers, and a
  bulk response never mixes two generations.
- A key of one flag set never reaches the flags of another: the answer is `404` `FLAG_NOT_FOUND`.
- The fleet is written as flag files and flag set files in a directory (`file` store) or a bucket (`s3` store, Docker), and the relay polls them. Both run the same scenario.
- The event tests send a known set of events through the `file`, `webhook`, `log`, `kafka`, `pubsub`, `s3`, `sqs` and
  `kinesis` exporters and check that the sink got each one exactly once, and that `handed` equals `exported` with no
  failed flush and no drop. See [Event sinks](#event-sinks) for what each sink is.
- The failing-exporter test: one webhook exporter answers 500, or closes the connection, for a while and then recovers,
  next to two healthy exporters. See [A failing exporter](#a-failing-exporter).
- During the change, a change stream client of three flag sets that the reload changes gets no event before it and one
  `refetchEvaluation` event after it, whose id is the version of the new configuration. `/v1/flag/configuration`
  answers the first generation with an `ETag` and `304` for it, and the second with a new `ETag` and `304` for that one.
- No goroutine is left after the relay stops.

## Event sinks

| Exporter | Sink | Needs Docker |
|---|---|---|
| `file`, `log`, `webhook` | a directory, a log buffer, a local HTTP server | no |
| `kafka` | a mock broker of the Kafka client library behind a TCP proxy that keeps the produce requests (no Kafka emulator is in the repository) | no |
| `pubsub` | the in-memory Pub/Sub server of the client library, found through `PUBSUB_EMULATOR_HOST` | no |
| `s3`, `sqs`, `kinesis` | the gopherstack emulator | yes |

- A message that a queue delivers twice is told apart by its identifier (SQS message id, Pub/Sub message id, Kinesis
  sequence number) from one that the relay sent twice. The Kinesis API cannot tell a retried `PutRecords` from an event
  sent twice, so an event is counted once there and the status of the relay (every event handed was exported once)
  vouches for the relay.
- The emulator keeps only the newest 10000 records of a Kinesis shard and stops an iterator after 10000 records, and the
  exporter writes every event to one shard (gopherstack issue 2565). The test reads the stream while the relay writes,
  with a new iterator each time. At the full size the stream still gives back only a part of the 120000 events: the test
  checks that what it holds was sent, and the accounting of the relay stays exact.
- The SQS exporter sends one message for each event. At the full size the relay hands it events faster than the emulator
  takes them, so the driver waits while 10000 events are queued: past 50000 queued events the exporter drops, as a slow
  exporter does.

## A failing exporter

The test runs four rows: the endpoint answers 500 or closes the connection, with the queue below its limit or with a
queue limit of 100 events that the outage passes. The clock of the manager of the failing exporter is a step clock that
the test moves, and nothing sleeps.

- Before the outage everything is delivered. During it, the healthy exporters are handed every event, drop nothing and
  flush every full batch of 64 events.
- The failing exporter keeps its events and tries once: the pause that follows a failed flush ends only when the test
  moves the clock. Below its limit it drops nothing. At the limit it drops exactly what is over it, and the count is the
  same in its status and in `/metrics` (`semaphore_exporter_dropped_events_total` with the reason `overflow`).
- The heap of the process grows by no more than the room of the traffic and of the events that the exporter keeps.
- Every evaluation request is answered during the outage.
- After the recovery the next events flush what was kept. At the end handed is exported plus dropped, and the events
  missing at its endpoint are exactly the drops. A few events that arrive while the queue is still full, before the first
  flush of the recovery makes room, are dropped too.

## Times and memory

Measured with the race detector on a commodity 4-core Linux machine, on the full size (300 flag sets of 100 flags):

| Test | Run time | Peak memory |
|---|---|---|
| `TestFleet_FileStore` (with the stream and configuration checks) | about 3.5 minutes | 1.4 GB |
| the Kafka exporter, the Pub/Sub exporter | about 1.5 minutes each | 1.9 GB (both in one run) |
| the SQS exporter | about 2.5 minutes | 1.4 GB |
| the Kinesis exporter | about 1.5 minutes | 1.5 GB |
| the failing exporter (four rows) | about 7 minutes | 1.2 GB |

A full-size run of an event test sends 120000 events (two contexts of each flag set, two passes).

The workflow `.github/workflows/pgo.yml` runs the full size with `-race` every Monday, then runs the same tests again
without `-race` to produce the PGO profile (one CPU profile per test group, merged), see [PGO](pgo.md).
