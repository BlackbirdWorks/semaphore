# OpenFeature JavaScript SDK (server)

Uses `@openfeature/ofrep-provider` 0.2.5 with `@openfeature/server-sdk` 1.23.0. The provider talks to the relay over OFREP. For a browser see [the web SDK](sdk-javascript-web.md).

```shell
npm install @openfeature/server-sdk@1.23.0 @openfeature/ofrep-provider@0.2.5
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
const { OpenFeature } = require('@openfeature/server-sdk');
const { OFREPProvider } = require('@openfeature/ofrep-provider');

async function main() {
  await OpenFeature.setProviderAndWait(new OFREPProvider({ baseUrl: 'http://localhost:1031' }));
  const client = OpenFeature.getClient();

  const details = await client.getBooleanDetails('static_boolean', false, { targetingKey: 'user-123', plan: 'pro' });

  console.log(details.value);
  await OpenFeature.close();
}

main();
```

Save it as `main.js` and run `node main.js`.

It prints `true`.

## With an API key

Add the key to the `headers` of the provider.

```javascript
new OFREPProvider({
  baseUrl: 'http://localhost:1031',
  headers: [['X-API-Key', '<your-api-key>']],
})
```

A flag set without API keys is public and needs no key, see [public flag sets](../relay-proxy/public-flag-sets.md).

## Good to know

- The provider evaluates one flag per call over OFREP. It sends no bulk request and opens no change stream.
- Caching and `ETag` are for the browser provider, see [client caching](client-caching.md).
- An error answer of the relay gives the default value you pass; the error is in `details.errorCode`.

Other languages: [OFREP from an SDK](ofrep.md).
