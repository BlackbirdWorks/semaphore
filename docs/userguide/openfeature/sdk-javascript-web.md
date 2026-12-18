# OpenFeature JavaScript SDK (web)

Uses `@openfeature/ofrep-web-provider` 0.4.3 with `@openfeature/web-sdk` 1.10.0. The provider talks to the relay over OFREP and evaluates every flag in one bulk call. For Node.js see [the server SDK](sdk-javascript.md).

```shell
npm install @openfeature/web-sdk@1.10.0 @openfeature/ofrep-web-provider@0.4.3
```

## The flag

The snippet evaluates this flag. Put it in a flag file of the relay, see [getting started](../relay-proxy/getting-started.md):

```yaml
static_boolean:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
```

## Evaluate a flag

```javascript
import { OpenFeature } from '@openfeature/web-sdk';
import { OFREPWebProvider } from '@openfeature/ofrep-web-provider';

// Mirrors openfeature/provider_tests/ofrep-js-web/provider.test.js.
const provider = new OFREPWebProvider({ baseUrl: 'http://localhost:1031' });
await OpenFeature.setContext({ targetingKey: 'user-123', plan: 'pro' });
await OpenFeature.setProviderAndWait(provider);

const details = OpenFeature.getClient().getBooleanDetails('static_boolean', false);

console.log(details.value);
await OpenFeature.clearProviders();
```

It prints `true`. Not run for this page: the snippet uses the calls of the test program.

## With an API key

Add the key to the `headers` of the provider.

```javascript
new OFREPWebProvider({
  baseUrl: 'http://localhost:1031',
  headers: [['X-API-Key', '<your-api-key>']],
})
```

A flag set without API keys is public and needs no key, see [public flag sets](../relay-proxy/public-flag-sets.md).

## Good to know

- The context is set before the provider and applies to every evaluation; a new context asks the relay again.
- `pollInterval` (milliseconds) sets how often the provider asks the relay for changes.
- The relay answers the bulk call with an `ETag`, see [client caching](client-caching.md).

Other languages: [OFREP from an SDK](ofrep.md).
