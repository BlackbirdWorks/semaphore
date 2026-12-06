# Public flag sets

A flag set with no API key is public. A request without a key is served from the public flag sets. It is the simplest
way to run the relay.

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, prefix: flags/}
```

The `flags` section above has no `apiKeys`, so its flag set `default` is public. A flag set file is public too when it
has no `apiKeys`:

```yaml
flags:
  - key: flags/checkout.yaml
```

```shell
curl -s -X POST http://localhost:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'Content-Type: application/json' -d '{"context": {"targetingKey": "user-123"}}'
```

## What a caller without a key can do

- Evaluate the public flags: one flag, all flags, OFREP, and the legacy API.
- Read their configuration and change hash, and follow their changes on the change streams.
- Send evaluation events and tracking events to `POST /v1/data/collector`.

It sees nothing of a flag set that has keys: those flags answer as if they did not exist. It never reaches the admin
calls.

## Options

There is no setting to turn it on. A flag set is public when it has no `apiKeys`.

| Where | Key | Meaning |
|---|---|---|
| `flags` | `apiKeys` | Keys for the `default` flag set. Leave out for public |
| Flag set file | `apiKeys` | Keys for that flag set. Leave out for public |

## Limits

- Anyone who can reach the relay can read the public flags and send events to your exporters. Keep it private, or put
  a gateway in front.
- A request with a key never falls back to the public flags. A wrong key is `401`.
- With no public flag set, a request without a key gets `401`.

Next: [troubleshooting](troubleshooting.md).
