# Fleet test

An end-to-end test that runs one relay proxy on a generated fleet: many flag sets, each with many flags of every shape that matters for cost.

- It evaluates every flag set in parallel, publishes a reload in the middle of the run, and checks every result against what the generator predicts.
- It is the first part of [issue #84](https://github.com/BlackbirdWorks/semaphore/issues/84).

The code is in `internal/fleet` (the generator and the tests). The relay is the in-process one of `internal/loadtest/relay`,
started on a bootstrap file with `StartDocument`; the content is published with `controlplane/s3publish`, on a directory
(`controlplane/filepublish`) or on a bucket of the S3 emulator.

## What is generated

From a seed and a size, the generator produces:

- the version 2 bootstrap file (a `file` or an `s3` connection, and the control plane that reads the manifest);
- the flag-set document, the flag file of each set, and the manifest that lists them;
- a list of evaluation contexts for each flag set (every plan and every country appears);
- the result that each (flag, context) must give, in the first generation and in the reload.

The same seed, size and instant give the same bytes. The instant is `clock.Now`, which the test pins in `TestMain`.
The flag sets have plain string API keys; the first set has a key shaped like a UUID. No key uses the hashed entry form.

Every flag comes from one of 13 templates, with boolean, string, number or object values:

| Template | What it tests |
|---|---|
| `static` | one variation for everyone |
| `rule` | a targeting rule with a query on `plan`; the default rule for the others |
| `rule-order` | two rules that can both match: the first one wins |
| `percent-all` | a percentage rollout at 100% |
| `percent-split`, `rule-split` | a 50/50 percentage rollout, alone or behind a rule |
| `progressive-before`, `-inside`, `-after` | a progressive rollout that has not started, is running, or has ended |
| `scheduled-applied`, `scheduled-pending` | a scheduled rollout with a step in the past, or only in the future |
| `experiment-in`, `experiment-out` | an experimentation window around the instant, or over |

## How the expected results are derived

The engine is never run to get an expectation. Each result follows from how the flag and the context were built:

- A rule is built on a value of a context of the set, so a context of that plan expects the variation of the rule, and
  the others expect the next rule or the default rule. Two rules on two attributes cover the order of the rules.
- The time shapes are placed relative to the pinned instant: a progressive rollout before its window serves its initial
  variation, after it its end variation; a scheduled step in the past is applied and one in the future is not; an
  experimentation window that is over serves the default of the caller (reason `DISABLED`, variant `SdkDefault`).
- A percentage split is exact too.
  - The documented bucketing is FNV-1a 32 bit of the flag key followed by the targeting key, modulo the sum of the weights times 1000. The variations go in reverse name order, each as wide as its weight.
  - It is computed by the generator with the standard library, never by the engine.
  - A table of golden values, taken once from the engine, pins that function.
  - A progressive rollout inside its window is exact the same way: the instant is a quarter of the way, so the end variation goes to the keys whose bucket is below 25%.
- The reason is part of the expectation: `STATIC`, `DEFAULT` (the default rule of a flag with rules), `SPLIT`,
  `TARGETING_MATCH`, `TARGETING_MATCH_SPLIT` or `DISABLED`. The OFREP endpoints report `STATIC` for `DEFAULT` and `SPLIT`
  for `TARGETING_MATCH_SPLIT`.

The reload is a second generation of the same fleet in which every third flag whose shape shows a change is changed: a
static flag serves its next variation, a rule serves another variation, a 100% rollout moves to the other variation,
the first scheduled step serves another variation. Its expectations are generated the same way.

## What the test checks

The scenario (`runFleet`, run by one test per store kind, see below) does the following:

1. Publishes generation 1 with the real publisher and starts the relay on it; it waits for the relay's own signals (the
   first generation applied, `/readyz`).
2. Starts 8 workers. A worker takes some flag sets and, for each set, each context: one OFREP bulk request, then for each
   flag one OFREP single request and one `/v1/feature/{key}/eval` request, with the API key of its own flag set.
3. After about half a pass it publishes generation 2 and refreshes the relay, which answers the generation it serves.
   The workers do one more full pass that starts after that.
4. Checks every result: the variant, the value, the reason and the error code, each exactly.
   - A result is compared with the expectation of the generations that may have served it:
     - before the reload was published: only generation 1
     - after the refresh returned: only generation 2
     - in between: either one, never anything else
   - A bulk response must have exactly the flags of its set, each once, and all of them from one generation (some flags old and some new in one response fails).
   - After the reload every flag is checked against generation 2, so the changed flags are seen in their new state and the others unchanged.
   - The number of results that differ between the generations and were served after the reload must reach the number the generator predicts.
5. Asks, for each flag set, for a flag of another set with its own key: the answer must be 404 `FLAG_NOT_FOUND`. The flag
   keys carry the name of the set, so a bulk response with a flag of another set fails.
6. Fails on any request that did not return 200 and on any result that differs.
7. Stops the relay and checks that no goroutine is left, compared with the count before the run.

There is no sleep and no wall-clock assertion: the run waits on the relay's own signals and on the count of requests.

## Store kinds

Every store kind runs the same scenario and the same assertions (`runFleet`). The publisher writes to a directory or a
bucket; for the kinds that have no publisher of their own, the test copies the files that it wrote to the store.

| Store kind | Test | How the content reaches it | Needs Docker |
|---|---|---|---|
| `file` | `TestFleet_FileStore` | the publisher writes the directory that the relay reads | no |
| `http` | `TestFleet_HTTPStore` | the publisher writes a directory; a test server serves it with ETags and 304 | no |
| `googleStorage` | `TestFleet_GCSStore` | the files are copied to `testhelpers/cloudfake` (the JSON API) | no |
| `azureBlobStorage` | `TestFleet_AzureStore` | the files are copied to `testhelpers/cloudfake` (the Blob service, shared key) | no |
| `s3` | `TestE2E_FleetS3Store` | the publisher writes to a bucket of the S3 emulator | yes |

- The copy to the fakes runs after each publish and puts only the files that changed (the objects are content-addressed).
- The fakes are the ones that `internal/manifestreader` tests use: there is no second fake.

## Event accounting

The tests `TestE2E_FleetEvents_*` run the fleet with `trackEvents: true` on every flag and two exporters: the exporter
under test for the feature events, and a file exporter for the tracking events. Both flush by count (64 events), so
there are many flushes during the run.

| Exporter | Test | Needs Docker |
|---|---|---|
| `file` | `TestE2E_FleetEvents_FileExporter` | no |
| `webhook` | `TestE2E_FleetEvents_WebhookExporter` | no |
| `log` | `TestE2E_FleetEvents_LogExporter` | no |
| `s3` | `TestE2E_FleetEvents_S3Exporter` | yes (S3 emulator) |

What is sent, with a known count:

- Every worker makes two passes. In each pass, every flag is evaluated for every context on `/v1/feature/{key}/eval`, with a
  user key that names the pass, so every event is unique. One tracking event is sent for each context, with the key.
- The reload is published and refreshed during the first pass, so the events cross a generation swap.
- A caller without a key sends 2 feature events for the public flag set (accepted), 3 feature events for a flag that is not
  public and 4 tracking events (refused: `not_public`).
- The relay is stopped (the drain), then its counters and the sinks are read.

What is asserted:

- The sink received exactly the list of events that were sent: each one once, none lost, none twice.
- `accepted` is the number of evaluations, tracking events and public events; `dropped` is the 7 refused events, all with
  reason `not_public`, and nothing else; `accepted + dropped` is everything that was offered.
- `ingestedContentCount` of the collector answers is the number of events that were accepted.
- For each exporter: `handed` equals `exported` equals the expected count; no failed flush, no drop, nothing queued, state
  `stopped`.
- No goroutine is left after the stop.
- The reload is published while the workers keep sending: the test counts the evaluations sent before the publish and
  after the refresh, requires some in between, and holds the last evaluation of each worker until the refresh returns, so
  some traffic is also served by the new generation.
- The S3 exporter test uses a single flush (every event stays in memory until the drain) because of [#235](https://github.com/BlackbirdWorks/semaphore/issues/235): the S3
  exporter names an object by the second of its flush, so two flushes of one second write the same object and the first
  one is lost.

Not covered: the other exporters (Kinesis, SQS, Kafka, Pub/Sub, BigQuery, Redshift, Google Cloud Storage and Azure Blob
exporters, OpenTelemetry); the evaluation events of the OFREP endpoints; a failing exporter.

At the full size the events test evaluates 2 contexts of each flag set (120,000 evaluations in the two passes).

## Memory

`TestFleet_Memory` starts the relay on the fleet and reads the live heap after a forced collection at checkpoints.

- It is not parallel: the heap is the one of the process, so nothing else may run in it.
- The size of one generation is the heap after the relay served the first one, minus the heap before the relay started
  (the generator and the documents of the test are in both).
- The reference is taken after 2 swaps, which bring caches and pools to their steady state. Then the test swaps 22 times
  (6 at the full size, each one is slower), with a bulk request for every flag set after each swap, and checks that the
  peak after any swap is at most the reference plus 25% of one generation.
- A retired generation that is not released adds about its whole size at each swap (3.0 MB at `small`, 61.9 MB at `full`,
  against a bound of 0.76 MB and 15.5 MB), so it breaks the bound at the first swap. Checked by holding every retired
  runtime in a test build: the test fails.
- The generator of the test stays live to the end (`runtime.KeepAlive`), so the reference and the last check count the same
  objects. After the swaps, 2,000 more bulk requests must not raise the heap above the same bound.
- No assertion on time.

Measured (the `small` and `full` sizes, without `-race`):

| Size | Flag sets | Flags | One generation (relay) | Per flag set | Per flag | Heap growth after the swaps |
|---|---|---|---|---|---|---|
| `small` | 6 | 156 | 3.0 MB | 509 KB | 19.6 KB | 12 KB |
| `full` | 300 | 30,000 | 61.9 MB | 206 KB | 2.06 KB | 113 KB |

- At the `small` size the figure is mostly the fixed part of the relay (server, metrics, readers): read the per-flag
  numbers of the `full` size.
- At the `full` size the heap right after a refresh is about 10 MB higher than after the first evaluation request that
  follows (105.0 MB and 97.3 MB, the same at every swap). It does not grow with the number of swaps and is not seen at
  `small`.

## Sizes and run time

| Size | Flag sets | Flags per set | Flags | Contexts per set | Requests | Runs |
|---|---|---|---|---|---|---|
| `small` | 6 | 26 | 156 | 8 | about 2,600 per pass | by default, in the pull request tests |
| `full` | 300 | 100 | 30,000 | 8 | about 480,000 per pass | every week in the `PGO and fleet run` workflow (`SEMAPHORE_FLEET_SIZE=full`), and when asked |

Measured on a commodity 4-core / 8-thread Linux machine, without `-race` unless noted:

| Test | `small` | `full` |
|---|---|---|
| file store | under 1 s | about 40 s (about 195 s with `-race`) |
| HTTP, Google Cloud Storage, Azure Blob stores | about 1 s each | about 50 s each |
| events, one exporter | about 1 s | about 15 s |
| memory | about 2 s (7 s with `-race`) | about 37 s |
| S3 store or S3 exporter, on the emulator | about 1 s once the emulator runs (starting it takes a few seconds more) | not measured |

With `-race` at the full size the events test with the file exporter takes about 100 s. The other full-size tests were run without `-race` only.

The times were measured with a load average under 7; read them as an order of magnitude. The relay is given 5 minutes to
apply the first generation (the default of the harness is 15 s, too short for the full size with `-race`).

## Run it locally

```shell
# small size, every store kind and exporter without a container (part of `go test ./...`)
go test -race -run 'TestFleet_|TestE2E_FleetEvents_' -v ./internal/fleet

# small size with the S3 store and the S3 exporter (needs Docker)
go test -race -tags=docker -run 'TestE2E_Fleet' -v ./internal/fleet

# full size
SEMAPHORE_FLEET_SIZE=full go test -run 'TestFleet_|TestE2E_FleetEvents_' -v -timeout 60m ./internal/fleet
```

`SEMAPHORE_FLEET_SIZE` is `small` (default) or `full`. The generator tests (`go test ./internal/fleet`) run every time;
only the full size is behind the variable.

## Scheduled run

The workflow `.github/workflows/pgo.yml` (every Monday, and by hand with `workflow_dispatch`) runs the full size on:

- the file store, the other stores, the event accounting and the memory test
- with Docker, the S3 emulator

All of it runs with `-race`. A failure fails the job, which shows as a failed scheduled run of the workflow. The same workflow produces the PGO profile from the same fleet: see [PGO](pgo.md).

## Not in this test yet

The change stream and `/v1/flag/configuration`, and the exporters that are listed above as not covered.
