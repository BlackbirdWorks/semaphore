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
| `client` | block | none | HTTP transport settings, see [Client settings](#client-settings) |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Client settings

The optional `client` block tunes the HTTP transport of the connection. Leave it out, or omit a key, and the relay keeps the transport it
has always built (the defaults in the table). A key that is not in the table, a value out of its range or a wrong type stops the start, and the error
names the key (`client.maxIdleConn`), never a value.

```yaml
version: 2
connections:
  web:
    type: http
    url: https://flags.example.com/semaphore
    client:
      maxIdleConnsPerHost: 4
      idleConnTimeout: 2m
flags:
  sources:
    - {connection: web, key: flags/checkout.yaml}
```

| Key | Range | Meaning |
|---|---|---|
| `maxIdleConns` | 0 to 1024 (default 4) | Idle connections kept in all (0 is no limit) |
| `maxIdleConnsPerHost` | 0 to 1024 (default 4) | Idle connections kept for one host (0 is the Go default of 2, not no limit) |
| `maxConnsPerHost` | 0 to 1024 (default no limit) | Open connections to one host (0 is no limit) |
| `idleConnTimeout` | `0s` to `24h` (default `90s`) | How long an idle connection is kept (`0s` keeps it until the server closes it) |
| `expectContinueTimeout` | `0s` to `1m` | Wait for `100 Continue` (`0s` sends the request body at once, without waiting) |
| `disableKeepAlives`, `forceAttemptHTTP2` | true or false (defaults `false`, `true`) | One connection for each request; HTTP/2 |
| `readBufferSize`, `writeBufferSize` | 0 to 1 MiB | Buffers of a connection (0 is the Go default) |

Every duration is a string such as `0s` or `2m`, and a number is an integer: a bare or quoted number for a duration and a quoted number for a count are refused. The timeouts, the certificates and the TLS version have keys of their own (`timeouts`, `tls`); the proxy and the dialer
cannot be set.

## Credentials and permissions

Send a token in `headers`. The variable holds the whole header value, for example `Bearer <token>`. The server must answer `GET` for each key.

## How changes are picked up

The relay asks again at every `flagSets.pollInterval` with a conditional `GET`, using `ETag` or `Last-Modified`. A
file that did not change is not downloaded again.

## Limits

- Every file is named with `key`; a `prefix` is refused.
- A key cannot carry a query string.
- `url` must be `https`, or `http` for a loopback host or with `allowCleartext`. A port must be 1 to 65535; a URL with another port is refused by validation.
- A file the server stops serving keeps its last flags until you remove its `key` line and send `SIGHUP`.

Next: [Flag file format](../../configure-flags/create-flags.md).
