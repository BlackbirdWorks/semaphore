# OpenFeature Remote Evaluation Protocol (OFREP)

## Overview

Applications integrate with Semaphore through standard [OpenFeature](https://openfeature.dev) SDKs and generic OpenFeature Remote Evaluation Protocol (OFREP) providers. This repository does not ship language-specific providers.

## What is OFREP?

OFREP is a vendor-neutral API specification that lets OpenFeature SDKs evaluate flags against any compatible backend without custom providers or vendor lock-in. See the [OpenFeature protocol repository](https://github.com/open-feature/protocol/) for the full specification.

## Use OFREP with Semaphore

Run the [relay proxy](../relay-proxy/README.md) in your infrastructure. It exposes these OFREP endpoints:

| Endpoint | Usage |
|---|---|
| `POST /ofrep/v1/evaluate/flags/{key}` | Evaluate a single flag (server-side SDKs). |
| `POST /ofrep/v1/evaluate/flags` | Bulk-evaluate all flags (client-side SDKs). |

- See the [endpoints reference](../relay-proxy/endpoints.md) and `cmd/relayproxy/api/testdata/fixtures/openapi.json` for full request and response schemas.
- Point your language's OFREP provider at the relay proxy base URL (for example, `http://localhost:1031`).
- If [API keys](../relay-proxy/bootstrap-config.md) are configured, pass the key via `X-API-Key` or `Authorization: Bearer <key>`.
- The relay proxy does not implement `GET /ofrep/v1/configuration`: the pinned specification (below) does not define it.
- Request bodies are limited to 1 MiB (`400` with `INVALID_CONTEXT`).
- Every `400` body has `"reason": "ERROR"` next to `errorCode` and `errorDetails`, for example `{"key":"my-flag","errorCode":"TARGETING_KEY_MISSING","errorDetails":"...","reason":"ERROR"}`. The `404` body has no `reason`.
- `If-None-Match` on the bulk endpoint takes one tag, a comma separated list of tags (weak or strong), or `*`.
  - A match gives `304` without a body.
  - See [ETag](#etag-on-the-bulk-evaluation).
- An admin key is not linked to a flag set: it gets `403` on the OFREP endpoints.
- Set `server.ofrepEventStream` to advertise the flag change stream in the `eventStreams` field of the bulk response.

### ETag on the bulk evaluation

The `ETag` is a hash of the response body, so it follows what the client receives. `If-None-Match` with the tag of the
last answer gives `304` and no body.

- A published change to a flag the request evaluates gives a new tag. A change that does not alter the result for the
  request (a rule that only matches another user, a flag outside the requested `flagList`, another flag set, a new
  generation with the same content) keeps the tag, so the client keeps its cache.
- A tag of one context never validates a context whose result differs.
- The relay remembers the last 8192 answers, so a revalidation of a remembered request evaluates no flag. Flags with a
  scheduled rollout, an experimentation, a progressive rollout or a dynamic segment are evaluated on every request.

### Configuration parameters

The bulk operation accepts `flagConfigEtag` and `flagConfigLastModified` (query). A provider sends them only on a
re-fetch that a change notification triggered, with the values of the notification (`etag`, `lastModified`).

- `flagConfigEtag` takes precedence; the date decides only when no `etag` is sent.
- If the request names a configuration the replica has not loaded, the replica checks its control plane at once and
  answers with what it has afterwards. The wait is bounded to 2 seconds, and the answer is never an error.
- A replica starts at most one such check per second, however many requests carry a value it does not know, see
  [control-plane polling](../concepts/control-plane-polling.md#client-triggered-rounds).
- A value that is not a unix time or an ISO 8601 date-time is ignored.
- `If-None-Match` still decides `304` after the check: a provider that sends its previous tag with the parameters gets
  the new body (`200`) from a replica that was behind.

### Change stream loop

With `server.ofrepEventStream` set, the bulk response has `eventStreams: [{"type": "sse", "url": ..., "inactivityDelaySec": ...}]`. The entry uses the `url` form (the document allows `url` or `endpoint`): browsers cannot send headers to an `EventSource`, so the URL carries the API key of the request. Treat it as secret.

1. The provider evaluates in bulk and connects to the `url`.
2. A change is published. Every relay that serves the flag set sends `{"type": "refetchEvaluation", "etag": "...", "lastModified": 1771622898}`.
3. The provider evaluates in bulk again with `flagConfigEtag`, `flagConfigLastModified` and its last `ETag` in `If-None-Match`.
4. It receives the new values (`200`) or `304` when the change does not touch its result.

**The stream URL is a secret.** It carries the API key in its query string, because a browser `EventSource` cannot send
headers. This is what the OFREP protocol leaves to the server, and the key stays in the advertised `url` for every client.

- A client that can set headers should remove `apiKey` from the `url` before it connects, and send the key in `X-API-Key`
  or as a bearer token. Only then is the key in no URL.
- A browser `EventSource` cannot do that: it must connect to the `url` as advertised, so the key is in the URL it uses.

- The relay masks `apiKey` in its access logs and records it in no trace attribute and no metric label (tests pin the
  logs and the spans).
- Keep it out of the logs of any proxy or load balancer in front of the relay.
- Mind that the browser can expose it through history or a `Referer` header.
- Use keys that grant flag evaluation only (never an admin key).

### Flag sets

A key reaches the flags of its flag set only, for a single and a bulk evaluation:

- A flag that exists in another flag set is `404` `FLAG_NOT_FOUND` (single) or absent from the bulk response; a flag of the same name in two flag sets returns the value of each set's own flag.
- Flags published without an API key (the public flag set) are served to requests without a key only, and a keyed request never sees them.
- An unknown key is `401`, and so is a missing key unless the relay publishes a public (keyless) flag set: then a request without a key is served that set. An admin key is `403`.

### JavaScript SDK examples

Server side (Node.js, `npm install @openfeature/server-sdk @openfeature/ofrep-provider`):

```javascript
import { OpenFeature } from '@openfeature/server-sdk';
import { OFREPProvider } from '@openfeature/ofrep-provider';

await OpenFeature.setProviderAndWait(
  new OFREPProvider({
    baseUrl: 'http://localhost:1031',
    headers: [['X-API-Key', 'my-api-key']], // only if API keys are configured
  })
);
const client = OpenFeature.getClient();
const enabled = await client.getBooleanValue('my-flag', false, { targetingKey: 'user-123' });
```

Browser (`npm install @openfeature/web-sdk @openfeature/ofrep-web-provider`) uses the bulk endpoint and `OpenFeature.setContext(...)`:

```javascript
import { OpenFeature } from '@openfeature/web-sdk';
import { OFREPWebProvider } from '@openfeature/ofrep-web-provider';

await OpenFeature.setContext({ targetingKey: 'user-123' });
await OpenFeature.setProviderAndWait(new OFREPWebProvider({ baseUrl: 'http://localhost:1031' }));
const enabled = OpenFeature.getClient().getBooleanValue('my-flag', false);
```

For other languages, use the official OFREP provider in the [OpenFeature ecosystem](https://openfeature.dev/ecosystem). The OFREP providers for Go, JavaScript (server and web), Java, .NET and Python are tested against the relay, with the versions listed in [client compatibility](../relay-proxy/client-compatibility.md).

### curl example

```shell
curl 'http://localhost:1031/ofrep/v1/evaluate/flags/my-flag' -X POST \
  -H 'Content-Type: application/json' \
  --data-raw '{"context": {"targetingKey": "user-123"}}'
```

## Specification version

The relay proxy follows the OFREP OpenAPI document version `0.4.0`. A conformance suite (`task ofrep-conformance`)
starts real relays and checks every response against it.

- The relay has no rate limit, so it never answers `429`. It answers `500` only for a fault of its own.
- The pinned document types an object flag value as `object` and has no array type. The relay returns a JSON array as is
  when a variation is a list. Every official OFREP provider accepts it.
- The relay sends no response-level `metadata`. Flag `metadata` holds the entries of the flag that are booleans, strings
  and numbers; an entry that holds an object, a list or null is not sent.

### Warm-up

Before a flag set has loaded its flags, a single evaluation answers `404` with `FLAG_NOT_FOUND`, and a bulk evaluation answers `200` with no flags: the document defines no `503` for these operations.

## Evaluation context

The OFREP context maps directly to the OpenFeature evaluation context. See [evaluation context](../concepts/evaluation-context.md) for reserved keys understood by the relay proxy (such as `semaphore`, and its legacy name `gofeatureflag`).

## Not available through OFREP

- **In-process evaluation**: Language-specific in-process providers are not supported; only the Go module evaluates flags in-process.
- **Flag usage events**: The relay proxy generates flag-usage events at evaluation time; see [flag usage tracking](../tracking/flag-usage-tracking.md).
