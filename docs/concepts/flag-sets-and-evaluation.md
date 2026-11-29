# Flag sets and evaluation

Flag sets and their API keys come from the published [flag-set documents](flagset.md), not from the bootstrap file.
Admin keys stay in the bootstrap file. A relay with no flag set answers `401` to every key.

## What a key gets

| Key | Answer |
| --- | --- |
| Belongs to a flag set with flags | The evaluation |
| Belongs to a flag set that is not available yet (nothing loaded, or its entry is invalid and never had a definition) | The empty answers below, never `503` |
| An admin key | The admin endpoints |
| Any other key, an empty key, or the key of a removed flag set | `401` |

A valid key of a flag set that is not available gets:

| Endpoint | Answer |
| --- | --- |
| single evaluation, OFREP | `404` with `FLAG_NOT_FOUND` |
| single evaluation, `/v1/feature/{key}/eval` | `200` with the default value and `FLAG_NOT_FOUND` |
| bulk evaluation (OFREP, `/v1/allflags`) | `200` with an empty set |
| `/v1/flag/configuration` | `200` with an empty flag list |
| `/v1/flag/change` | `200` with the hash of the empty set |

## Rotate an API key

A flag set lists all its keys in `apiKeys`, so a rotation never fails a request:

1. Publish the flag set with the old and the new key.
2. Move the clients to the new key.
3. Publish the flag set with the new key only.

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
