# Fleet test

An end-to-end test that runs one relay proxy on a generated fleet: many flag sets, each with many flags of every shape
that matters for cost. It evaluates every flag set in parallel, publishes a reload in the middle of the run, and checks
every result against what the generator predicts. It is the first part of [issue #84](https://github.com/BlackbirdWorks/semaphore/issues/84).

The code is in `internal/fleet` (the generator and the test). The relay is the in-process one of `internal/loadtest/relay`,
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
- A percentage split is exact too. The documented bucketing (FNV-1a 32 bit of the flag key followed by the targeting
  key, modulo the sum of the weights times 1000; the variations in reverse name order, each as wide as its weight)
  is computed by the generator with the standard library, never by the engine. A table of golden values, taken once
  from the engine, pins that function. A progressive rollout inside its window is exact the same way: the instant is a
  quarter of the way, so the end variation goes to the keys whose bucket is below 25%.
- The reason is part of the expectation: `STATIC`, `DEFAULT` (the default rule of a flag with rules), `SPLIT`,
  `TARGETING_MATCH`, `TARGETING_MATCH_SPLIT` or `DISABLED`. The OFREP endpoints report `STATIC` for `DEFAULT` and `SPLIT`
  for `TARGETING_MATCH_SPLIT`.

The reload is a second generation of the same fleet in which every third flag whose shape shows a change is changed: a
static flag serves its next variation, a rule serves another variation, a 100% rollout moves to the other variation,
the first scheduled step serves another variation. Its expectations are generated the same way.

## What the test checks

The test (`TestFleet_FileStore`, and `TestE2E_FleetS3Store` under the `docker` tag) does the following:

1. Publishes generation 1 with the real publisher and starts the relay on it; it waits for the relay's own signals (the
   first generation applied, `/readyz`).
2. Starts 8 workers. A worker takes some flag sets and, for each set, each context: one OFREP bulk request, then for each
   flag one OFREP single request and one `/v1/feature/{key}/eval` request, with the API key of its own flag set.
3. After about half a pass it publishes generation 2 and refreshes the relay, which answers the generation it serves.
   The workers do one more full pass that starts after that.
4. Checks every result: the variant, the value, the reason and the error code, each exactly. A result is compared with the
   expectation of the generations that may have served it: before the reload was published only generation 1; after the
   refresh returned only generation 2; in between either one, never anything else. A bulk response must have exactly the
   flags of its set, each once, and all of them from one generation (some flags old and some new in one response fails).
   After the reload every flag is checked against generation 2, so the changed flags are seen in their new state and the
   others unchanged; the number of results that differ between the generations and were served after the reload must reach
   the number the generator predicts.
5. Asks, for each flag set, for a flag of another set with its own key: the answer must be 404 `FLAG_NOT_FOUND`. The flag
   keys carry the name of the set, so a bulk response with a flag of another set fails.
6. Fails on any request that did not return 200 and on any result that differs.
7. Stops the relay and checks that no goroutine is left, compared with the count before the run.

There is no sleep and no wall-clock assertion: the run waits on the relay's own signals and on the count of requests.

## Sizes and run time

| Size | Flag sets | Flags per set | Flags | Contexts per set | Requests | Runs |
|---|---|---|---|---|---|---|
| `small` | 6 | 26 | 156 | 8 | about 2,600 per pass | by default, in the pull request tests |
| `full` | 300 | 100 | 30,000 | 8 | about 480,000 per pass | every week in the `PGO and fleet run` workflow (`SEMAPHORE_FLEET_SIZE=full`), and when asked |

Measured on a commodity 4-core / 8-thread Linux machine, the file store test:

| Size | Without `-race` | With `-race` |
|---|---|---|
| `small` | under 1 s | under 2 s |
| `full` | about 40 s | about 195 s |

The S3 test of the `small` size, on the emulator, with `-race`: about 1 s once the emulator runs (starting it takes a few
seconds more). The times were measured with a load average under 3 at the start; read them as an order of magnitude. The relay is
given 5 minutes to apply the first generation (the default of the harness is 15 s, too short for the full size with
`-race`).

## Run it locally

```shell
# small size, file store (the default; part of `go test ./...`)
go test -race -run 'TestFleet_FileStore' -v ./internal/fleet

# small size, S3 emulator (needs Docker)
go test -race -tags=docker -run 'TestE2E_FleetS3Store' -v ./internal/fleet

# full size, file store
SEMAPHORE_FLEET_SIZE=full go test -run 'TestFleet_FileStore' -v -timeout 30m ./internal/fleet
```

`SEMAPHORE_FLEET_SIZE` is `small` (default) or `full`. The generator tests (`go test ./internal/fleet`) run every time;
only the full size is behind the variable.

## Scheduled run

The workflow `.github/workflows/pgo.yml` (every Monday, and by hand with `workflow_dispatch`) runs the full size on the
file store and, with Docker, on the S3 emulator, both with `-race`. A failure fails the job, which shows as a failed
scheduled run of the workflow. The same workflow produces the PGO profile from the same fleet: see [PGO](pgo.md).

## Not in this test yet

The other retriever stores and the exporters, the change stream and `/v1/flag/configuration`, event accounting and memory
bounds are not part of this test.
