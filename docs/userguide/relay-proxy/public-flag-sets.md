# Public flag sets

A flag set served without an API key is public. A request without a key is served from the public flag sets.

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, prefix: flags/}
```

The `flags` section above has no `apiKeys`, so its flag set `default` is public. A flag set file must opt in explicitly
with `public: true`:

```yaml
public: true
flags:
  - key: flags/checkout.yaml
```

```shell
curl -s -X POST http://localhost:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'Content-Type: application/json' -d '{"context": {"targetingKey": "user-123"}}'
```

## What a caller without a key can do

- Evaluate the public flags over OFREP: one flag or all flags.
- Follow their changes on the change streams that are on.
- With `server.inProcessEvaluation: true`, use the `/v1` routes:
  - evaluate the public flags, and read their configuration and change hash;
  - send evaluation events and tracking events to `POST /v1/data/collector`.

It sees nothing of a flag set that has keys: those flags answer as if they did not exist. It never reaches the admin
calls.

## Options

| Where | Key | Meaning |
|---|---|---|
| `flags` | `apiKeys` | Keys for the `default` flag set. Leave out for public |
| Flag set file | `apiKeys` | Keys for that flag set. Required unless `public: true` |
| Flag set file | `public` | Set `true` to serve the flag set without an API key. Cannot be combined with `apiKeys` |

## Removing the API keys of a flag set

A flag set that changes from `apiKeys` to public serves only what it reads after the change.

- Content that was read while the set had keys is never served without a key.
  - A file that only sets with keys listed is read again, also when it did not change.
  - On a store read item by item (DynamoDB, PostgreSQL, MongoDB, the `keys` layout of Redis and Valkey), that read asks
    the store only for items changed since the last one. An item removed without its removal marker stays until the next
    full read, the same as for a set with keys.
  - If a file cannot be read then, the set (or that file) is not served until it reads. It does not fall back to the
    earlier copy.
  - The earlier copy is deleted. If the keys come back while the file still cannot be read, the set (or that file) is
    not served until it reads.
  - The relay logs a `warn` line that names the flag set: `flag data: the flag set is public now: ...`.
  - Dynamic segments of the set are loaded again from their store, except as below.
- Flag sets share the loaded members of a segments file. This is intended: when a public set and a set with keys list
  the same content of a segments file, the public set answers from the members that are already loaded for it, also when
  they were loaded while only the set with keys listed the file.
  - Shared: the loaded members of the dynamic segments of that file (held snapshots and cached lookup answers).
  - Never shared: flags, rules, segment definitions, and anything of a segments file that the public set does not list.
  - A reload gives the same members, so only their age can differ: a snapshot stays until its next successful load (with
    no limit while the store is down), a lookup answer until its `ttl`.
- A public flag set that gets keys keeps its last good content behind the new keys.
- After an upgrade from a release without this rule, delete the [cache directory](bootstrap-config.md#other-keys) once
  if a set was ever switched from keys to public while its files could not be read. A copy that was already saved as
  public cannot be told apart.

## Limits

- A flag set file with missing, `null`, empty, or invalid `apiKeys` (and without `public: true`) is rejected. It is
  never served as public and logs an `error` line immediately.
- Every served public flag set logs a `warn` line (`flag data: flag set is served without an API key (public)`) at start
  and on each reload that changes the served generation.
- Anyone who can reach the relay can read the public flags and send events to your exporters. Keep it private, or put
  a gateway in front.
- A request with a key never falls back to the public flags. A wrong key is `401`.
- With no public flag set, a request without a key gets `401`.

Next: [troubleshooting](troubleshooting.md).
