# Use Semaphore from an OpenFeature SDK

OFREP, the OpenFeature Remote Evaluation Protocol, is the HTTP API that OpenFeature SDK providers use to ask a server
for flag values. The relay proxy speaks it, so a standard OFREP provider needs only two settings. A flag set is a named
group of flags the relay serves together, with its own API keys (see [flag sources](../relay-proxy/flag-sources.md)).

| Setting | Value |
|---|---|
| Base URL | the address of the relay's client API, for example `http://localhost:1031` (the `api` listener, see [endpoints](../relay-proxy/endpoints.md)) |
| API key | the key of the flag set, sent in the `X-API-Key` header (`Authorization: Bearer <key>` also works) |

A flag set without API keys is public and needs no key: see [public flag sets](../relay-proxy/public-flag-sets.md).

## From an SDK

JavaScript, server side (`npm install @openfeature/server-sdk @openfeature/ofrep-provider`):

```javascript
import { OpenFeature } from '@openfeature/server-sdk';
import { OFREPProvider } from '@openfeature/ofrep-provider';

await OpenFeature.setProviderAndWait(
  new OFREPProvider({
    baseUrl: 'http://localhost:1031',
    headers: [['X-API-Key', 'shop-key-1']], // only when the flag set has API keys
  }),
);
const enabled = await OpenFeature.getClient().getBooleanValue('new-checkout', false, { targetingKey: 'user-123' });
```

Python (`pip install openfeature-sdk openfeature-provider-ofrep`):

```python
from openfeature import api
from openfeature.contrib.provider.ofrep import OFREPProvider
from openfeature.evaluation_context import EvaluationContext

api.set_provider(OFREPProvider("http://localhost:1031", headers_factory=lambda: {"X-API-Key": "shop-key-1"}))
client = api.get_client()
enabled = client.get_boolean_value("new-checkout", False, EvaluationContext(targeting_key="user-123"))
```

For other languages use the OFREP provider listed in the [OpenFeature ecosystem](https://openfeature.dev/ecosystem).
The browser provider (`@openfeature/ofrep-web-provider`) uses the bulk call below and the change stream, see
[client caching](client-caching.md).

## With curl

The examples use a relay whose flag set `shop` has the key `shop-key-1` and two flags, `new-checkout` (`true`) and
`banner-text` (`"Sale"`). The relay listens on `127.0.0.1:28731`.

One flag. The body is the evaluation context; `targetingKey` identifies the user.

```shell
curl -s -X POST http://127.0.0.1:28731/ofrep/v1/evaluate/flags/new-checkout \
  -H 'X-API-Key: shop-key-1' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-123"}}'
```

```json
{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

Every flag of the flag set in one call (bulk evaluation):

```shell
curl -si -X POST http://127.0.0.1:28731/ofrep/v1/evaluate/flags \
  -H 'X-API-Key: shop-key-1' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-123"}}'
```

```text
HTTP/1.1 200 OK
Etag: "266-44a9224b2be19d48459c617726c385b89e97c0f9"

{"flags":[{"key":"banner-text","value":"Sale","reason":"STATIC","variant":"short"},{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled"}],"eventStreams":[{"type":"sse","url":"http://127.0.0.1:28731/stream/v1/sse/flag/change?apiKey=shop-key-1"}]}
```

The `eventStreams` entry appears only when `server.ofrepEventStream.baseUrl` is set in the bootstrap file, see
[client caching](client-caching.md). Its URL holds the API key, so treat it as a secret.

## Errors a client sees

The error body is JSON with an `errorCode`. Example, an unknown flag (`404`):

```json
{"errorCode":"FLAG_NOT_FOUND","errorDetails":"Error while evaluating the flag: nope","key":"nope"}
```

| Status | `errorCode` | Cause |
|---|---|---|
| `400` | `INVALID_CONTEXT` | the body is not valid JSON or is over 1 MiB, or the request has no `Content-Type: application/json` header |
| `400` | `TARGETING_KEY_MISSING` | the flag puts users in buckets (a percentage rollout) and the context has no `targetingKey`; in a bulk call the flag carries this `errorCode` in the list and the status stays `200` |
| `401` | none (a `message` body) | no key or an unknown key, on a flag set that needs one |
| `403` | none | an admin key, which never evaluates flags |
| `404` | `FLAG_NOT_FOUND` | no such flag in the flag set of the key (single evaluation) |
| `304` | none | bulk call only: `If-None-Match` matched, no body |

Next: [client caching](client-caching.md).
