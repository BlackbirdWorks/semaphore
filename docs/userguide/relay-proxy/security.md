# Security

There are two kinds of key, and the relay serves plain HTTP unless you turn TLS on.

## Keys

| Key | Where | What it allows |
|---|---|---|
| Admin key | `auth.adminKeys` in the bootstrap file | The admin calls on the `ops` listener. It does not evaluate flags |
| API key | `apiKeys` in a flag set file (or in `flags`) | Evaluation of that one flag set. It never opens an admin call |

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, prefix: flags/}
auth:
  adminKeys:
    - {fromEnv: SEMAPHORE_ADMIN_KEY}
```

A flag set file with an API key:

```yaml
apiKeys: [example-api-key-change-me]
flags:
  - key: flags/checkout.yaml
```

Start the relay with `SEMAPHORE_ADMIN_KEY` set as above, and send the same value to the ops port.
Send a key in the `X-API-Key` header or as `Authorization: Bearer example-api-key-change-me`.

- A request with an unknown, empty or removed key gets `401`, with no hint of the reason.
- A flag set file with no `apiKeys` is [public](public-flag-sets.md).

## Rotate an API key

1. Add the new key next to the old one in `apiKeys` and save the file. For `flags.apiKeys` in the bootstrap file, send `SIGHUP`
   too: a poll does not read it.
2. Wait one `pollInterval`, then ask each relay itself, not the load balancer, whether it took the new key. A relay whose
   source read failed keeps its last keys. `/info` shows `staleness` and `lastApplied` of each.
3. Move your clients to the new key.
4. Remove the old key and check each relay again: the old key must answer `401`.

Rotate an admin key in the bootstrap file: add the new reference, send `SIGHUP`, remove the old one, send `SIGHUP`.
A `fromEnv` variable is read from the environment the relay started with, so set both variables before the start, use
`fromFile`, or restart. An unset one rejects the reload and the old key stays (see `lastRejected` in `/info`). Confirm
each reload before you remove the old key.

## TLS

A listener serves HTTPS when it has a `tls` block or `h2` in `protocols`.

```yaml
server:
  listeners:
    - name: main
      address: ":1443"
      protocols: [http1, h2]
      tls:
        certFile: /etc/semaphore/tls.crt
        keyFile: /etc/semaphore/tls.key
        minVersion: "1.3"
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `tls.certFile`, `tls.keyFile` | string | none | PEM files. They are read again when they change |
| `tls.cert`, `tls.key` | secret | none | PEM text from `fromEnv` or `fromEnvB64`, read once at start |
| `tls.selfSigned.hosts` | list | none | Extra names for a generated certificate |
| `tls.minVersion` | string | `"1.2"` | `"1.2"` or `"1.3"` |

- `tls: {}` or `h2` alone serves a self-signed certificate made at start. Use real certificates on an open network.
- `h2c` (HTTP/2 without TLS) cannot be combined with `tls` or `h2`.

## Good practice

- Give the relay read access to the bucket and nothing more. Whoever can read a flag set file can read its keys.
- Write secrets as `fromEnv`, `fromEnvB64` or `fromFile`.
- Do not expose the `ops` listener to a public network. Only `/admin/v1/*` needs a key: `/info` and `/metrics` are open.
  Bind it to a private address.
- Treat `cacheDir` as sensitive. It holds a copy of the flag set files, with their keys.
- Put a rate limit per address and a body size limit in front of the relay.

## Limits

- Keys, secrets and URL passwords never appear in logs, errors, `/info` or metrics.
- A URL of a source in a log or a trace shows scheme, host and path only. Do not put a secret in a URL path.
- The request log masks the `apiKey` query parameter and no other: other query parameters are logged as sent. Send no secret
  in a query. A key in a query can also appear in proxy logs. Use a header when you can.

Next: [run, reload and stop](run-reload-stop.md) and [public flag sets](public-flag-sets.md).
