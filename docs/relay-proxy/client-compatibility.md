# Client compatibility

The relay proxy is tested with the unmodified official clients: the OFREP providers and the GO Feature Flag providers
of the OpenFeature SDKs. The suites are in `openfeature/provider_tests/` (`task provider-tests` runs them all). Each suite
asserts exact values: value, variant, reason, error code and flag metadata, not only that a call succeeded.

Every package and SDK of a suite is pinned to one release in its manifest (`go.mod`, `package.json` and its lock file,
`pom.xml`, `.csproj` and `packages.lock.json`, `requirements.in` and the hash pinned `requirements.txt`). A test checks the
table below against these manifests and against the scenario files, so the page cannot drift from them.

## Clients

<!-- compatibility-table:start -->
| Client | Package and version | SDK | Evaluation, errors, metadata | Bulk and `ETag` | Change notification | Tracking |
| --- | --- | --- | --- | --- | --- | --- |
| Go, OFREP | `github.com/open-feature/go-sdk-contrib/providers/ofrep` 0.1.7 | `go-sdk` 1.20.0 | all 36 scenarios (single evaluation): value, variant, reason, error code and flag metadata of every one | one flag per call: no bulk request, no `ETag`, no change stream | not applicable: one flag per call: no bulk request, no `ETag`, no change stream | none: OFREP has no tracking endpoint |
| JavaScript server, OFREP | `@openfeature/ofrep-provider` 0.2.5 | `@openfeature/server-sdk` 1.23.0 | all 36 scenarios (single evaluation): value, variant, reason, error code and flag metadata of every one | one flag per call: no bulk request, no `ETag`, no change stream | not applicable: one flag per call: no bulk request, no `ETag`, no change stream | none: OFREP has no tracking endpoint |
| JavaScript web, OFREP | `@openfeature/ofrep-web-provider` 0.4.3 | `@openfeature/web-sdk` 1.10.0 | all 36 scenarios (one context change each): value, variant, reason, error code and flag metadata | the provider's own bulk evaluation, `ETag` and `If-None-Match`; all 14 sequences, 70 of 83 steps (the 13 others send a request this provider cannot send, see `ofrep-scenarios/README.md`) | `ConfigurationChanged` after a published change, through the change stream the bulk answer advertises | none: OFREP has no tracking endpoint |
| Java, OFREP | `dev.openfeature.contrib.providers:ofrep` 0.0.2 | `dev.openfeature:sdk` 1.23.0 | all 36 scenarios (single evaluation): value, variant, reason, error code and flag metadata of every one, except the 4 scenarios where the provider answers differently (`ofrep-scenarios/provider-answers.json`) | one flag per call: no bulk request, no `ETag`, no change stream | not applicable: one flag per call: no bulk request, no `ETag`, no change stream | none: OFREP has no tracking endpoint |
| .NET, OFREP | `OpenFeature.Providers.Ofrep` 0.1.7 | `OpenFeature` 2.14.1 | all 36 scenarios (single evaluation): value, variant, reason, error code and flag metadata of every one, except the 3 scenarios where the provider answers differently (`ofrep-scenarios/provider-answers.json`) | one flag per call: no bulk request, no `ETag`, no change stream | not applicable: one flag per call: no bulk request, no `ETag`, no change stream | none: OFREP has no tracking endpoint |
| Python, OFREP | `openfeature-provider-ofrep` 0.3.0 | `openfeature-sdk` 0.10.0 | all 36 scenarios (single evaluation): value, variant, reason, error code and flag metadata of every one | one flag per call: no bulk request, no `ETag`, no change stream | not applicable: one flag per call: no bulk request, no `ETag`, no change stream | none: OFREP has no tracking endpoint |
| Go, GO Feature Flag | `github.com/open-feature/go-sdk-contrib/providers/go-feature-flag` 1.1.3 | `go-sdk` 1.20.0 | bool, string, int, float and object: match, disabled, not found, type mismatch; error codes; API key; tracking event, evaluation event and bulk configuration (in process evaluation) with exact fields and values; flag change | in process evaluation from the bulk configuration (`/v1/flag/configuration`) | polling: `ProviderConfigChange` after a published change, then the new value | `Track`: the event reaches an exporter of event type `tracking` |
| JavaScript, GO Feature Flag | `@openfeature/go-feature-flag-provider` 2.2.0 | `@openfeature/server-sdk` 1.23.0 | bool, string, int, float and object: match, disabled, not found, type mismatch; error codes; API key; tracking event, evaluation event and bulk configuration (in process evaluation) with exact fields and values; flag change | in process evaluation from the bulk configuration | polling: `ConfigurationChanged` naming the changed flag, then the new value | `track`: the event reaches an exporter of event type `tracking` |
| JavaScript web, GO Feature Flag | `@openfeature/go-feature-flag-web-provider` 0.2.11 | `@openfeature/web-sdk` 1.10.0 | every flag of the context from the bulk answer: value, variant, reason, error code; tracking event | `POST /v1/allflags`: all the flags of the context in one call | WebSocket and server sent events: `ConfigurationChanged` naming the changed flag, then the new value | `track`: the event reaches an exporter of event type `tracking` |
| Java, GO Feature Flag | `dev.openfeature.contrib.providers:go-feature-flag` 2.0.2 | `dev.openfeature:sdk` 1.23.0 | bool, string, int, float and object: match, disabled, not found, type mismatch; error codes; API key; tracking event, evaluation event and bulk configuration (in process evaluation) with exact fields and values; flag change | in process evaluation from the bulk configuration | polling: configuration changed event naming the changed flag, then the new value | `track`: the event reaches an exporter of event type `tracking` |
| .NET, GO Feature Flag (earlier package) | `OpenFeature.Contrib.GOFeatureFlag` 0.2.1 | `OpenFeature` 2.14.1 | bool, string, int, float and object: match, disabled, not found, type mismatch; error codes; API key | none: the package has no in process evaluation | none: the package has no change detection | none: the package has no tracking |
| .NET, GO Feature Flag | `OpenFeature.Providers.GOFeatureFlag` 1.4.0 | `OpenFeature` 2.14.1 | tracking event, evaluation event and bulk configuration (in process evaluation) with exact fields and values; flag change | in process evaluation from the bulk configuration | polling: configuration changed event (it names no flag), then the new value | `Track`: the event reaches an exporter of event type `tracking` |
<!-- compatibility-table:end -->

## What the suites run

- The OFREP provider suites evaluate every scenario of `ofrep-scenarios/scenarios.json` against a relay they start themselves from the built binary (on a free port, from `ofrep-scenarios/flags.yaml`).
  - The web provider also runs the sequences of `ofrep-scenarios/sequences.json`.
  - The other providers have no bulk, `ETag` or change stream feature, so they run none (see the [scenarios README](https://github.com/BlackbirdWorks/semaphore/blob/main/openfeature/provider_tests/ofrep-scenarios/README.md)).
- The GO Feature Flag provider suites run against two relays for the evaluation:
  - `bootstrap.yaml` with `evaluation.contextEnrichment`
  - `bootstrap-authenticated.yaml` for the API key checks

  They run against a third one (`bootstrap-extras.yaml`) for what needs an exporter the test can read and a store the test can change:
  - the tracking event (`eventType: tracking` exporter)
  - the evaluation event
  - the evaluation in process from the bulk configuration
  - the flag change after a published generation

  All of them set `evaluation.disableSemaphoreMetadata: true`, so the response metadata is what the providers assert.
- The direct HTTP suite (`ofrep-conformance`) checks every operation, status code and header of the OFREP
  specification pinned to one version (OpenAPI `0.4.0`, SHA-256 pinned), and every sequence step.

## What the tests found

- Tracking events sent to `POST /v1/data/collector` reached no exporter. An exporter of event type `tracking` now gets them,
  and an exporter of event type `feature` still gets the evaluation events only. A caller without an API key (the public flag set)
  cannot send tracking events: they are refused and counted as not public.
- A flag that does not set `trackEvents` tracks its events, and the flag configuration left the field out. The .NET
  provider reads the field as a plain boolean and never sent the evaluation events of such a flag. The configuration
  now carries the effective value.

## Provider answers that differ from the scenarios

Two OFREP providers have defects in their latest releases. The relay answers as the OFREP document says and as upstream GO Feature Flag does, and the other providers read the same answers as the scenarios expect.

- In all seven cases the value the application gets is correct (the code default). Only the error code or the reason differs.
- The suites pin the exact answer of the provider (`ofrep-scenarios/provider-answers.json`, with the place in the provider source), so a provider release that fixes one makes the suite fail until the entry is removed.

- Java (`ofrep` 0.0.2), disabled flag: the answer has no value to use (the document: `codeDefaultFlag`) and `Resolver.java` turns it
  into `FLAG_NOT_FOUND`. The application gets the default value with the error code `FLAG_NOT_FOUND` and the reason `ERROR`, not the reason `DISABLED`.
- Java (`ofrep` 0.0.2), the three targeting key errors: every `400` is `INVALID_CONTEXT` and the `errorCode` of the body is
  not read. The application gets the default value with `INVALID_CONTEXT` instead of `TARGETING_KEY_MISSING`.
- .NET (`OpenFeature.Providers.Ofrep` 0.1.7), the three targeting key errors: the application gets the default value and the
  right error code `TARGETING_KEY_MISSING`, with no reason instead of `ERROR` (the reason is read from the error body, which has none).

The GO Feature Flag providers send what they send: the Go, Java and .NET providers do not put the numeric `value` of a
tracking event in `trackingEventDetails`, and the Go provider leaves the targeting key out of `evaluationContext`; the relay
hands the event to the exporter as it got it.
