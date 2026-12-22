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
apiKeys: [<your-api-key>]
flags:
  - key: flags/checkout.yaml
```

Start the relay with `SEMAPHORE_ADMIN_KEY` set as above, and send the same value to the ops port.
Send a key in the `X-API-Key` header or as `Authorization: Bearer <your-api-key>`.

- A request with an unknown, empty or removed key gets `401`, with no hint of the reason.
- A flag set file is [public](public-flag-sets.md) only when it sets `public: true`. Files with missing, `null`, or empty
  `apiKeys` are refused and log an `error` line.
- Every served public flag set logs a `warn` line at start and on each reload.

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

## What bounds a caller

A client cannot use the memory of the relay without limit.

- An evaluation body is at most `server.evaluation.maxBodySize` (default `64KiB`). A larger body gets `413`; OFREP answers `400` with `INVALID_CONTEXT`.
- An event has bounds on its user key and strings, and each exporter has a byte budget, see
  [exporters](../integrations/exporters/README.md#bounds-of-an-event). A long targeting key makes a drop with the
  reason `oversized`, not an error for the caller.
- A caller holds at most its share of the change streams, see [endpoints](endpoints.md#limits-for-each-caller).
- The request log cuts the path, query, host and user agent at 2,048 bytes. It ends the value with
  `...[cut: N bytes]`, where `N` is the full length. The same cut applies to the path and host of the server span.
- The relay cuts a request ID that a client sends to 256 bytes before the log sees it. That cut has no `[cut: N bytes]`
  marker.
- The log of a path that no route serves is at `debug`. The client error of a real route, such as an unknown flag key,
  stays at `warn`.

The relay reads one key from a request: `X-API-Key`, a bearer token in any case, or a bare key. Another scheme, such as
a proxy `Basic`, is ignored. An admin key sent to a client route gets `401` like an unknown key.

The relay sends its version in `X-Semaphore-Version` and `X-Gofeatureflag-Version`. Set `server.versionHeader: false` to
send neither.

## Redirects

The webhook exporter and the webhook, Slack, Discord and Teams notifiers follow no redirect: a `3xx` answer is a failed
call. The `http` retriever and the Azure Blob and Google Cloud Storage clients follow a redirect only to the same host
and port, never from `https` to `http`. A redirect from `http` on port 80 to `https` on port 443 is allowed.

- The `http` retriever follows at most `maxRedirects` redirects (default 3, at most 10).
- The Azure Blob and Google Cloud Storage clients follow at most 3.

## Limits

- Keys, secrets and URL passwords never appear in logs, errors, `/info` or metrics.
- A URL of a source in a log or a trace shows scheme, host and path only. Do not put a secret in a URL path.
- The request log masks the `apiKey` query parameter and no other: other query parameters are logged as sent. Send no secret
  in a query. A key in a query can also appear in proxy logs. Use a header when you can.

Next: [run, reload and stop](run-reload-stop.md) and [public flag sets](public-flag-sets.md).
