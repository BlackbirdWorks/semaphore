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

## What a key gets

Flag sets and their API keys come from the published flag-set documents above, not from the bootstrap file.
Admin keys stay in the bootstrap file. A relay with no flag set answers `401` to every key.


| Key | Answer |
| --- | --- |
| Belongs to a flag set with flags | The evaluation |
| Belongs to a flag set that is not available yet (nothing loaded, or its entry is invalid and never had a definition) | The empty answers below, never `503` |
| An admin key | The admin endpoints |
| Any other key, an empty `Authorization` header, or the key of a removed flag set | `401` |
| No key, or an empty `X-API-Key` header without an `Authorization` header | The public flags, or `401` when none are published |

A valid key of a flag set that is not available gets:

| Endpoint | Answer |
| --- | --- |
| single evaluation, OFREP | `404` with `FLAG_NOT_FOUND` |
| single evaluation, `/v1/feature/{key}/eval` | `200` with the default value and `FLAG_NOT_FOUND` |
| bulk evaluation (OFREP, `/v1/allflags`) | `200` with an empty set |
| `/v1/flag/configuration` | `200` with an empty flag list |
| `/v1/flag/change` | `200` with the hash of the empty set |

## Rotate an API key

A flag set lists all its keys in `apiKeys`, so a rotation does not fail a request when you wait for every replica:

1. Publish the flag set with the old and the new key.
2. Wait until every serving relay replica has loaded that generation: `config.generation` of `/info` on each replica is
   at least the published one. A replica that has not loaded it yet answers `401` to the new key.
   - A replica that polls without a failure starts the download within `controlPlane.manifest.pollInterval` plus
     `jitter` plus the fetch delay (about 71 s at the defaults, see
     [pickup latency](control-plane-polling.md#pickup-latency)). The download and the apply come after that.
   - A failed poll or a retry makes it longer, so check the generation instead of waiting a fixed time.
3. Move the clients to the new key.
4. Publish the flag set with the new key only, once no client uses the old key.

A key held by two flag sets is a conflict: the flag set that already held it keeps it, and the other is reported
without printing the key. A removed flag set frees its keys at once, and they answer `401`.

## When something is wrong

The relay keeps serving the last good content. What a client sees:

| Problem | Result |
| --- | --- |
| A flag fails validation | The previous definition of that flag; the other flags update |
| An object is stale or cannot be decoded | The flag sets that list it keep its last good content (`degraded`) |
| A flag-set entry is invalid | The flag set keeps its flags and keys (`degraded`) |
| An object is missing and was never loaded | Its flags are absent; the flag set serves the rest |
| The store is unreachable | The relay keeps serving what it has; the status shows the poll error |

After a restart, the saved state of the manifest reader restores the last good objects. A flag whose definition fails
validation then has no earlier definition: it is absent until the object is fixed.

See [live reload](live-reload.md) for how a new generation is applied and [control-plane polling](control-plane-polling.md)
for how it is fetched. Evaluation answers are the same as in the Go module.
