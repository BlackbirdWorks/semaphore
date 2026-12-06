# HTTP

Reads flag files from an HTTP server: a static file host, an internal service or an object store behind a CDN.

## Example

The relay reads `https://flags.example.com/semaphore/flags/checkout.yaml`:

```yaml
version: 2
connections:
  web:
    type: http
    url: https://flags.example.com/semaphore
    headers:
      Authorization: {fromEnv: FLAGS_TOKEN}
flags:
  sources:
    - {connection: web, key: flags/checkout.yaml}
```

## What the server holds

One URL for each flag file, at `<url>/<key>`. A server cannot be listed, so you name every file with `key`. The key
ends in `.yaml`, `.yml`, `.json` or `.toml`; the format comes from the extension, not from `Content-Type`.

```yaml
# https://flags.example.com/semaphore/flags/checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `http` |
| `url` | string | required | The base URL, without credentials, query or fragment |
| `allowCleartext` | boolean | `false` | Lets `url` be `http://` for a host that is not a loopback address |
| `headers` | map of secret | none | Headers sent with every request, each `fromEnv` or `fromFile` |
| `tls.caBundleFile` | string | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `timeouts.connect` | duration | `10s` | Time to open a connection |
| `timeouts.responseHeader` | duration | `20s` | Time to the response headers |
| `timeouts.request` | duration | `30s` | Time for one read, body included |
| `maxRedirects` | integer | `3` | 0 to 10; same origin only |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

A `client` block takes more options of the HTTP transport.

## Credentials and permissions

Send a token in `headers` (for example `Authorization`). The server must answer `GET` for each key.

## How changes are picked up

The relay asks again at every `flagSets.pollInterval` with a conditional `GET`, using `ETag` or `Last-Modified`. A
file that did not change is not downloaded again.

## Limits

- Every file is named with `key`; a `prefix` is refused.
- A key cannot carry a query string.
- `url` must be `https`, or `http` for a loopback host or with `allowCleartext`.
- A file the server stops serving keeps its last flags until you remove its `key` line and send `SIGHUP`.

Next: [Flag file format](../../configure-flags/create-flags.md).
