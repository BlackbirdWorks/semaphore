# OFREP scenarios

Language neutral description of what the relay answers, shared by every suite that checks it.

| File | Content |
| --- | --- |
| `flags.yaml` | The flags every scenario evaluates. A suite serves this file as its only flag source, to the API key `authorized_token`. |
| `scenarios.json` | One flag and one evaluation context per entry, with the expected single and bulk answer (fields in the `description` of the file). |
| `sequences.json` | Flag documents, evaluation contexts and sequences of steps that need time: a store that changes, relays that follow it, a change stream. |
| `js/harness.js` | The JavaScript helper of the provider suites: starts the real relay binary on a free port, writes the store, reads these files. |

Each entry has a `source` (`spec`, `provider`, `relay`) and a `basis` that says where the expectation comes from.

## Who runs them

| Suite | Provider | Runs |
| --- | --- | --- |
| `ofrep-conformance` (Go, in process relay) | none, raw HTTP | every scenario (single and bulk), every sequence, every step |
| `go-integration-tests` (`TestOFREPProviderScenarios`) | OFREP provider for Go | every scenario, single evaluation |
| `ofrep-js-server` | `@openfeature/ofrep-provider` | every scenario, single evaluation |
| `ofrep-js-web` | `@openfeature/ofrep-web-provider` | every scenario (bulk evaluation, one context change per scenario) and the sequences one provider can express |

The provider suites start the relay binary (`task build-relayproxy` writes `out/bin/semaphore`; `RELAY_BIN` overrides the path). Run them with `task provider-tests`.

## What a provider sees

A suite asserts what the OpenFeature SDK surfaces, not the wire fields. The mapping used by the three suites:

- An error answer (`errorCode`): the default value, reason `ERROR`, the error code.
- An answer with no `value` (a disabled flag): the default value, the `variant` and `reason` of the answer.
- Any other answer: the value, variant and reason of the answer.
- Flag metadata: the boolean, string and number entries (the SDK drops objects, arrays and `null`).
- A bulk item the response does not have (`"bulk": "omitted"`): `FLAG_NOT_FOUND` with reason `ERROR`.
- The bulk item of a flag has the same value, variant, reason, error code and metadata as its single answer (the conformance suite checks it for every scenario).

Every default value differs from the expected value, so a value that came from the default fails the assertion.

## Step types of `sequences.json`

A runner reads the `documents` (name to flag YAML), the `contexts` (name to evaluation context) and, per sequence, `store` (the flag sets of the first generation), `relays` (default: one relay `a`, polling every second; `poll`, `stream` to advertise its own change stream, `adminKeys`) and the `steps`.

| Step | Meaning | Raw HTTP runner | Provider runner (`ofrep-js-web`) |
| --- | --- | --- | --- |
| `publish` | Write the next generation of the store: flag sets (`name`, `document`, `keys`; no key is the public flag set). The relays follow within their poll interval. | Write the store. | Same, then the provider is expected to see it. |
| `request` | Bulk evaluation (or the single evaluation of `single`) on relay `relay`, with the key `key` as `X-API-Key` (empty: none) and the context `context`. `ifNoneMatch` and `query` add the header and the query parameters, `$name` is a saved variable, `save` keeps the response tag, `eventually` repeats until the expectation holds. | Send it, assert the `expect` fields. | Assert `values`, `reasons`, `noValue`, `absent`, `flagMetadata`, `metadata` and `errorCode` on the provider bound to (relay, key, context), waiting for it. With `eventually` on a provider that held the old answer, a `ConfigurationChanged` event naming the flags is asserted too. `401` and `403` expect the provider to fail its initialization. `304` expects a conditional request of the provider answered `304` with the same tag. `ifNoneMatch` and `query` are what the provider sets itself, so they are not sent. |
| `connect` | Open the change stream the bulk answer of the relay advertises, as `stream`. | Open it. | The provider opens it itself. |
| `event` | The next `refetchEvaluation` event of the stream, saved with its `etag` and `lastModified`. | Read it. | The provider refetches with `flagConfigEtag`, `flagConfigLastModified` and `If-None-Match`, is answered `200` with a new tag, and emits `ConfigurationChanged`. |

`expect` fields: `status`, `etag` (`present`, `same:<name>`, `differs:<name>`), `emptyBody`, `values`, `absent`, `noValue`, `reasons`, `errorCode`, `eventStreams`, `metadata`, `flagMetadata`.

After a sequence, the provider runner also asserts for every provider that it sent no `If-None-Match` on its first request and always the tag of its last full answer afterwards, that a `304` carries that tag and a `200` a different one, and that it emitted exactly the events the sequence expected.

A sequence with two relays (one that notifies, one held behind) is the deployment behind a load balancer: the provider runner starts a small reverse proxy (`startBalancer` in `js/harness.js`) that sends the change stream path to the relay that notifies and everything else to the replica, both relays advertise the proxy as the stream address, and the provider talks to the proxy only. The step `relay` that is not the notifier is the proxy.
