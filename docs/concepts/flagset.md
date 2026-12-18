# Flag Set

A **flag set** is an isolated group of flags with its own API keys. It is a flag set file in your bucket:

```yaml
# flagsets/checkout.yaml
apiKeys: [<your-api-key>]
flags:
  - key: flags/checkout.yaml
```

- The name of the flag set is the name of the file (`checkout`), or the `name` field.
- `flags` names the flag files of the flag set. A later file wins on a duplicate flag key.
- `apiKeys` are the keys that select this flag set. A flag set can have several.
- A flag set with no `apiKeys` is served to requests without a key, see
  [public flags](../relay-proxy/bootstrap-config.md#public-flags).
- Flag sets do not inherit flags or settings from each other. Exporters and notifiers belong to the relay, see
  [events and notifiers](events-and-notifiers.md).

The full format of the file is in [flag sets from your buckets](../relay-proxy/flag-sources.md#the-flag-set-file).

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

A flag set file that fails validation keeps its last good version, see [live reload](live-reload.md).

## What a key gets

Flag sets and their API keys come from the flag set files above, not from the bootstrap file.
Admin keys stay in the bootstrap file. A relay with no flag set answers `401` to every key.


| Key | Answer |
| --- | --- |
| Belongs to a flag set with flags | The evaluation |
| Belongs to a flag set that is not available yet (nothing loaded, or its file is invalid and never had a definition) | The empty answers below, never `503` |
| An admin key | The admin endpoints |
| Any other key, an empty `Authorization` header, or the key of a removed flag set | `401` |
| No key, or an empty `X-API-Key` header without an `Authorization` header | The public flags, or `401` when no flag set is public |

A valid key of a flag set that is not available gets:

| Endpoint | Answer |
| --- | --- |
| single evaluation, OFREP | `404` with `FLAG_NOT_FOUND` |
| single evaluation, `/v1/feature/{key}/eval` | `200` with the default value and `FLAG_NOT_FOUND` |
| bulk evaluation (OFREP, `/v1/allflags`) | `200` with an empty set |
| `/v1/flag/configuration` | `200` with an empty flag list |
| `/v1/flag/change` | `200` with the hash of the empty set |

`/v1/flag/configuration` exists only when `server.inProcessEvaluation: true` is set, for the in-process GO Feature Flag providers that read it; by default it answers `404` like any route that is not defined.

## Rotate an API key

A flag set lists all its keys in `apiKeys`, so a rotation does not fail a request when you wait for every replica:

1. Add the new key to `apiKeys` of the flag set file, next to the old one.
2. Wait until every serving relay replica has looked at the bucket: `config.flagSources.lastPass` of `/info` on each
   replica is later than your change. A replica that has not looked yet answers `401` to the new key.
   - A replica starts within `flagSets.pollInterval` plus `jitter` (60 s plus 10 % at the defaults), see
     [how fast a change arrives](picking-up-changes.md#how-fast-a-change-arrives).
   - A failed look makes it longer, so check `lastPass` instead of waiting a fixed time.
3. Move the clients to the new key.
4. Remove the old key from the file, once no client uses the old key.

A key claimed by two flag sets is a conflict: the file of the earlier source has it, then the file with the smaller
object key, and the other is reported without printing the key. A removed flag set file answers `401` for its keys at once.

## When something is wrong

The relay keeps serving the last good content. What a client sees:

| Problem | Result |
| --- | --- |
| A flag fails validation | The previous definition of that flag; the other flags update |
| A flag file is stale or cannot be decoded | The flag sets that list it keep its last good content (`degraded`) |
| A flag set file is invalid | The flag set keeps its flags and keys (`degraded`) |
| A flag file is missing and was never loaded | Its flags are absent; the flag set serves the rest |
| The store is unreachable | The relay keeps serving what it has; the status shows the error of the look |

After a restart with a cache directory, the saved state restores the last good files. A flag whose definition fails
validation then has no earlier definition: it is absent until the file is fixed.

See [live reload](live-reload.md) for how a new generation is applied and [how the relay picks up changes](picking-up-changes.md)
for how it is fetched. Evaluation answers are the same as in the Go module.
