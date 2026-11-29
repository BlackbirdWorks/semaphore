# Flag Set

A **flag set** is an isolated group of flags with its own API keys. It is defined in a flag-set document that
[`semaphore-cli publish`](../tooling/publish.md) writes to the control plane store:

```yaml
apiVersion: semaphore/v1
kind: FlagSet
flagSets:
  - name: checkout
    sources: [checkout-flags]
    apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
```

- `sources` names flag objects of the manifest. A later source wins on a duplicate flag key.
- `apiKeys` are the keys that select this flag set. A flag set can have several.
- A flag set with no `apiKeys` is served to requests without a key, see
  [public flags](../relay-proxy/bootstrap-config.md#public-flags).
- Flag sets do not inherit flags or settings from each other. Exporters and notifiers belong to the relay, see
  [events and notifiers](events-and-notifiers.md).

The full format is in the [flag-set document reference](../reference/schema.md#flag-set-document).

## When to use flag sets

- **Teams:** separate teams manage their own flags, even with the same flag key.
- **Environments:** keep development, staging and production apart.
- **Tenants:** give each customer isolated flags.

## Using a flag set

Configure the OpenFeature provider with an API key of the flag set. The relay reads it from the `X-API-Key` or
`Authorization` header and evaluates against that flag set.

WebSocket and SSE [flag change streams](../relay-proxy/endpoints.md#flag-change-streams) are scoped to the flag set of
the key. Open one connection per flag set.

## Changing flag sets at runtime

A new generation applies without a restart:

- A new flag set starts serving.
- A removed flag set stops serving, its API keys are refused and its open streams close.
- Changed keys or sources apply live.

A generation that fails validation is rejected whole and the relay keeps the last known good one, see
[live reload](live-reload.md).
