# Flag Set

## Overview

A **flag set** is an isolated group of feature flags with its own API keys. It is defined in a flag-set document that
[`semaphore-cli publish`](../tooling/publish.md) writes to the control plane store, and it lists the flag objects (and
the segment objects) it serves:

```yaml
apiVersion: semaphore/v1
kind: FlagSet
flagSets:
  - name: checkout
    sources: [checkout-flags]
    apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
```

- **Sources:** `sources` names flag objects of the manifest. A later source wins on a duplicate flag key.
- **API key routing:** a request carries an API key, which routes the evaluation to the matching flag set (a flag set can have several keys).
- **Complete isolation:** flag sets do not inherit flags or settings from one another.
- **Shared pipelines:** exporters and notifiers belong to the relay, not to a flag set, see [events and notifiers](events-and-notifiers.md).
- **Public flag set:** a flag set with no `apiKeys` is served to requests without a key, see [public flags](../relay-proxy/bootstrap-config.md#public-flags).

The full format is in the [flag-set document reference](../reference/schema.md#flag-set-document).

## API key entries

An `apiKeys` list takes two forms of entry, in the same list:

- **A plain string.** The key itself, whatever its text (a UUID is one common choice). Plain keys, UUIDs included, stay
  supported: nothing requires the other form, and a document with plain keys only behaves as before.
- **An entry `{id, sha256, expires}`.** The document holds the SHA-256 digest of the key, not the key.

```yaml
apiKeys:
  - 8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10       # plain key
  - id: web-2026                                # entry
    sha256: 2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824
    expires: 2027-01-01T00:00:00Z               # optional, RFC 3339
```

| Field | Rule |
|---|---|
| `id` | Required. 1 to 64 characters: letters and digits, then letters, digits, `.`, `-` and `_`. Unique within the flag set. Names the entry in logs and problems. |
| `sha256` | Required. The 64 hexadecimal digits of the SHA-256 digest of the key, in lower or upper case. |
| `expires` | Optional. From this instant the entry is rejected; before it, the entry is accepted. Without it the entry never expires. |

How the relay checks a key:

- A key that matches a plain key is accepted as before. Any other key is hashed with SHA-256 and the digest is looked up
  among the entries; on a hit the stored digest is compared with a constant-time comparison.
- A flag set can have several active entries (and plain keys) at once. To rotate, add the new entry, move the clients,
  then remove the old one: the removal applies with the next generation, without a restart, and the other entries keep
  working.
- An expired entry answers `401`, like an unknown key. The relay checks the expiry on every request, with its clock.
- A flag set whose keys are all entries is not public: only a flag set with no `apiKeys` at all serves requests without
  a key.
- An `id` or `sha256` that breaks the rule above makes the flag-set entry invalid: the relay keeps the last valid
  definition of that flag set (see [live reload](live-reload.md)). An `id` used twice in a flag set is reported as
  `duplicate-name`.
- A digest that is listed twice, or that is the digest of a plain key, counts as a duplicate key. Between two flag sets
  the rule is the one of plain keys: the flag set that holds it in the running generation keeps it, else the first in
  the document; the other flag set loses it and reports `duplicate-key`.
- An entry whose digest is the digest of an admin key never routes: the admin key stays an admin key.
- The key is a high-entropy random token. A plain SHA-256 digest of a low-entropy secret can be guessed by brute force.
- Logs, `/info` and metrics never hold a key. An entry is named by its `id`; a plain key has no id and is never
  logged.
- A WebSocket or SSE stream opened with an entry follows the entry like a stream of a plain key: it stays open while the
  entry routes to its flag set, and it closes at the next generation after the entry is removed, has expired or has
  moved to another flag set (the client reconnects). An expired entry is refused on every request at once, but a stream
  that is already open is closed only when the next generation applies.

Compute the digest with `printf %s 'the-key' | sha256sum`.

## When to use flag sets

- **Team isolation:** let separate teams (such as frontend and backend) manage their own flags independently, even reusing the same flag key without collisions.
- **Environment separation:** keep development, staging, and production flags isolated.
- **Multi-tenant applications:** give each customer or organization isolated flag configs.

## How to access a flag set

### Using API keys

Configure each OpenFeature provider with an API key belonging to the target flag set.

### Request routing

1. The relay proxy reads the API key from the `X-API-Key` or `Authorization` header.
2. It looks up the flag set associated with that key.
3. The evaluation runs against that flag set's flags and returns the result.

### Flag change streams

WebSocket and SSE flag change streams are scoped to the API key's flag set: a connection receives events only for its own flag set. Open one connection per flag set to watch multiple sets. See [flag change streams](../relay-proxy/endpoints.md#flag-change-streams).

## Changing flag sets at runtime

The relay proxy polls the manifest of the control plane. A new generation applies without a restart:

- **Adding a flag set:** it starts serving with the generation.
- **Removing a flag set:** it stops serving and its API keys are refused; the streams opened with them close.
- **Changing keys or sources:** applied live to the flag set.

A generation that fails validation is rejected whole and the relay keeps the last known good one, see [live reload](live-reload.md).
