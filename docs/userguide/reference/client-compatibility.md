# Client compatibility

Use the official OpenFeature providers: the OFREP providers and the GO Feature Flag providers. Point them at the relay
base URL. The GO Feature Flag providers need `server.inProcessEvaluation: true`, see
[endpoints](../relay-proxy/endpoints.md). Pass an [API key](../relay-proxy/bootstrap-config.md) in the `X-API-Key` header if the flag set has one.

```js
import { OpenFeature } from '@openfeature/server-sdk';
import { OFREPProvider } from '@openfeature/ofrep-provider';

await OpenFeature.setProviderAndWait(
  new OFREPProvider({ baseUrl: 'http://localhost:1031', headers: [['X-API-Key', 'my-key']] }),
);
const value = await OpenFeature.getClient().getBooleanValue('my-flag', false, { targetingKey: 'user-1' });
```

## Clients

Every client of this table is tested against the relay at the version shown.

<!-- compatibility-table:start -->
| Client | Package and version | SDK | Evaluation, errors, metadata | Bulk and `ETag` | Change notification | Tracking |
| --- | --- | --- | --- | --- | --- | --- |
| Go, OFREP | `github.com/open-feature/go-sdk-contrib/providers/ofrep` 0.1.7 | `go-sdk` 1.20.1 | all 36 scenarios: value, variant, reason, error code and flag metadata | none: one flag per call | none | none: OFREP has no tracking endpoint |
| JavaScript server, OFREP | `@openfeature/ofrep-provider` 0.2.5 | `@openfeature/server-sdk` 1.23.0 | all 36 scenarios: value, variant, reason, error code and flag metadata | none: one flag per call | none | none: OFREP has no tracking endpoint |
| JavaScript web, OFREP | `@openfeature/ofrep-web-provider` 0.4.3 | `@openfeature/web-sdk` 1.10.0 | all 36 scenarios: value, variant, reason, error code and flag metadata | bulk evaluation and `ETag`: all 14 sequences, 70 of 83 steps (the others send a request this provider cannot send) | `ConfigurationChanged` after a change in a flag file, through the change stream | none: OFREP has no tracking endpoint |
| Java, OFREP | `dev.openfeature.contrib.providers:ofrep` 0.0.2 | `dev.openfeature:sdk` 1.23.0 | all 36 scenarios: value, variant, reason, error code and flag metadata, except 4 where the provider answers differently (see the limits below) | none: one flag per call | none | none: OFREP has no tracking endpoint |
| .NET, OFREP | `OpenFeature.Providers.Ofrep` 0.1.7 | `OpenFeature` 2.14.2 | all 36 scenarios: value, variant, reason, error code and flag metadata | none: one flag per call | none | none: OFREP has no tracking endpoint |
| Python, OFREP | `openfeature-provider-ofrep` 0.3.0 | `openfeature-sdk` 0.11.0 | all 36 scenarios: value, variant, reason, error code and flag metadata | none: one flag per call | none | none: OFREP has no tracking endpoint |
| Go, GO Feature Flag | `github.com/open-feature/go-sdk-contrib/providers/go-feature-flag` 1.3.0 | `go-sdk` 1.20.1 | bool, string, int, float and object; error codes; API key; tracking and evaluation events; in process evaluation; flag change | in process evaluation from the bulk configuration (`/v1/flag/configuration`) | polling: `ProviderConfigChange` after a published change, then the new value | `Track`: the event reaches an exporter of event type `tracking` |
| JavaScript, GO Feature Flag | `@openfeature/go-feature-flag-provider` 2.3.1 | `@openfeature/server-sdk` 1.23.0 | bool, string, int, float and object; error codes; API key; tracking and evaluation events; in process evaluation; flag change | in process evaluation from the bulk configuration | polling: `ConfigurationChanged` naming the changed flag, then the new value | `track`: the event reaches an exporter of event type `tracking` |
| JavaScript web, GO Feature Flag | `@openfeature/go-feature-flag-web-provider` 0.2.11 | `@openfeature/web-sdk` 1.10.0 | every flag of the context from the bulk answer: value, variant, reason, error code; tracking event | `POST /v1/allflags`: all the flags of the context in one call | WebSocket and server sent events: `ConfigurationChanged` naming the changed flag, then the new value | `track`: the event reaches an exporter of event type `tracking` |
| Java, GO Feature Flag | `dev.openfeature.contrib.providers:go-feature-flag` 2.3.0 | `dev.openfeature:sdk` 1.23.0 | bool, string, int, float and object; error codes; API key; tracking and evaluation events; in process evaluation; flag change | in process evaluation from the bulk configuration | polling: configuration changed event naming the changed flag, then the new value | `track`: the event reaches an exporter of event type `tracking` |
| .NET, GO Feature Flag (earlier package) | `OpenFeature.Contrib.GOFeatureFlag` 0.2.1 | `OpenFeature` 2.14.2 | bool, string, int, float and object; error codes; API key | none | none | none |
| .NET, GO Feature Flag | `OpenFeature.Providers.GOFeatureFlag` 1.5.0 | `OpenFeature` 2.14.2 | tracking and evaluation events; in process evaluation; flag change | in process evaluation from the bulk configuration | polling: configuration changed event (it names no flag) | `Track`: the event reaches an exporter of event type `tracking` |
<!-- compatibility-table:end -->

Change notification over a stream works only when the bootstrap file turns a stream on. Both are off by default:

```yaml
server:
  streams: {sse: {enabled: true, publicUrl: "https://flags.example.com"}, websocket: {enabled: true}}
```

The OFREP web provider follows the SSE stream that `sse.publicUrl` advertises. The GO Feature Flag web provider uses
the WebSocket unless told otherwise, and with `pollingIntervalMs` unset it gets no change without it.

## Limits

- OFREP has no tracking endpoint: to send tracking events use a GO Feature Flag provider, see [tracking](../tracking/tracking-api.md).
- The Go, Java and .NET GO Feature Flag providers do not put the numeric `value` of a tracking event in `trackingEventDetails`. The relay stores the event as it got it.
- The Go GO Feature Flag provider leaves the targeting key out of `evaluationContext`.
- JavaScript, Java and .NET GO Feature Flag providers in process: a number above 2147483647 in the evaluation context does not compare as in the relay. A rule that compares it answers the default variation.
- GO Feature Flag web provider `0.2.11`, disabled flag: the application gets the default value with the error code `TYPE_MISMATCH`.
- Java OFREP provider `0.0.2`, disabled flag: the application gets the default value with the error code `FLAG_NOT_FOUND` and the reason `ERROR`, not the reason `DISABLED`.
- Java OFREP provider `0.0.2`, a missing targeting key: the application gets `INVALID_CONTEXT` instead of `TARGETING_KEY_MISSING`.
- Java GO Feature Flag provider `2.3.0` with remote evaluation, disabled flag: as the Java OFREP provider, `FLAG_NOT_FOUND` with the reason `ERROR`.
- Java GO Feature Flag provider `2.3.0` and .NET GO Feature Flag provider `1.5.0` with remote evaluation: an integer flag above 2147483647 answers the default value with an error.
- .NET OFREP provider `0.1.7` and .NET GO Feature Flag provider `1.5.0` with remote evaluation, a value of another type than asked for: the error code is `PARSE_ERROR`, not `TYPE_MISMATCH`.
- Go GO Feature Flag provider `1.3.0` with in-process evaluation: a semantic version with a pre-release part is not greater than or equal to itself (`version ge 10.0.0-10` does not match `10.0.0-10`); the relay and the other clients match it.
- GO Feature Flag web provider `0.2.11`: a change published while its change stream is down is not fetched when the stream reconnects before the provider has reported itself stale, which can take until it gives up on the stream (about 100 seconds).

The tests are in [`openfeature/provider_tests/`](https://github.com/BlackbirdWorks/semaphore/tree/main/openfeature/provider_tests); `task provider-tests` runs them (it needs Docker).

- Every client runs in a driver image of [BlackbirdWorks/ofrep-providers](https://github.com/BlackbirdWorks/ofrep-providers), pinned by release and digest in `openfeature/provider_tests/compose.yaml`.
- A Go test of this repository changes the flags and asks each SDK what it answers.
