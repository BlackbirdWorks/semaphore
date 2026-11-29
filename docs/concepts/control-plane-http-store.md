# Control-plane HTTP store

The HTTP store reads the manifest and its objects from a web server: a key is read with `GET <url>/<key>`. Use it when
a connection has `type: http`.

- A static file host, a CDN or an object store behind a plain HTTPS address.
- An internal service that serves the published files.
- Not for a store that already has a bucket client: S3 can read object versions and the HTTP store cannot.

## Example

```yaml
version: 2
connections:
  control:
    type: http
    url: https://files.example.com/semaphore
    headers:
      Authorization: {fromEnv: CONTROL_TOKEN}
    tls:
      caBundleFile: /etc/semaphore/ca.pem
      minVersion: "1.3"
    timeouts: {connect: 10s, responseHeader: 20s, request: 30s}
    maxRedirects: 3
controlPlane:
  connection: control
  manifest: {key: manifests/stable.yaml, channel: stable}
```

| Setting | Default | Meaning |
|---|---|---|
| `url` | required | Base URL. A key is read at `<url>/<key>`. No credentials, query or fragment |
| `allowCleartext` | `false` | Lets `url` be `http://` for a host that is not a loopback address |
| `headers` | none | Headers sent with every request. Each value is a [secret reference](../relay-proxy/bootstrap-config.md) (`fromEnv` or `fromFile`) |
| `tls.caBundleFile` | none | PEM file of authorities trusted in addition to the system roots. Read once when the relay starts |
| `tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `timeouts.connect` | `10s` | Bounds the dial, and the TLS handshake on its own |
| `timeouts.responseHeader` | `20s` | Bounds the wait for the response headers, at most `request` |
| `timeouts.request` | `30s` | Bounds one read from the dial to the last byte of the body |
| `maxRedirects` | `3` | Redirects followed, from `0` (none) to `10` |

Each timeout is at most `10m`. Connection settings need a restart, like every connection.

## What the server must provide

- `GET` of each key returns `200` with the stored bytes of the object, or `404` (or `410`) when it does not exist.
- Files are served uncompressed: an answer with a `Content-Encoding` other than `identity` is refused. Publish the
  files uncompressed, or serve them with no content encoding.
- An `ETag` or a `Last-Modified` header is not required, but it makes a poll cheap: the store sends a conditional
  request and the server answers `304` with no body. A server with neither works, at the price of the whole manifest
  once per poll interval. Objects are only read when the manifest changed.
- `HEAD`, listings, range requests and versions are not used. A manifest `versionId` is answered as a missing object.
- Replace each file atomically, or serve it from a place that is replaced as a whole. A file that is read while it is
  written fails its size or checksum check and is read again at the next poll.
- A CDN can serve an old manifest for as long as its cache time allows. Give the manifest a short cache time and the
  object files, whose keys hold their digest, a long one.

## Answers

| Answer | Result |
|---|---|
| `200` | The object |
| `304` | Not modified (only for a conditional request) |
| `404`, `410` | Missing, like an S3 `404`. The last good content of the object is kept |
| `401`, `403` | `denied`, not retryable. The last good content is kept and the reader retries slowly |
| `429` | Retryable, throttled: the reader backs off one step further |
| `408`, `5xx` | Retryable |
| Another `4xx` | `denied`, not retryable |
| `1xx`, another `2xx`, a `3xx` that is not followed | Error, not retryable |
| Network error, timeout, TLS error, a body shorter than its `Content-Length` | Retryable, never an object |
| A body larger than the limit | Too large |

The reader keeps serving the last good content through every failure. `/info` shows the reason, never the address or
a header.

A `429` or a `5xx` with `Retry-After` (seconds or an HTTP date) asks the reader to wait at least that long. The store
passes on at most `5m`, and the reader never waits longer than its backoff cap (`5m` by default).

## Limits

- A key longer than `1024` bytes, or empty, starting or ending with `/`, with a `.`, `..` or empty element, a
  backslash or a NUL byte, is refused before any request. Other characters are escaped, so `a.json?token=x` is read
  as a path, never as a query.
- The size of each read is limited by the size the manifest lists (the manifest limit for the manifest).
- Response headers larger than `64 KiB` fail the read.
- An HTTP/1 answer with neither `Content-Length` nor chunked encoding is refused: a cut cannot be told from the end.

## Security rules

- `url` must be `https://`. `http://` is accepted for a loopback host (`localhost`, `127.0.0.0/8`, `::1`) and, with
  `allowCleartext: true`, for any host. Without TLS anyone on the path can read the files and every header.
- Without `allowCleartext`, an `http://` connection is also refused when the host name resolves to a non-loopback
  address.
- The certificate and host name are always verified, against the system roots plus `tls.caBundleFile`. A bundle that is
  empty or holds no certificate is refused at start. No setting turns the verification off.
- `headers` values must be secret references. An inline value is rejected. They are never logged and never in an
  error, and `/info` never shows an address or a header.
- Headers the store sets itself (`Host`, `Accept-Encoding`, `If-None-Match`, `If-Modified-Since`, `Range`, the
  hop-by-hop headers and a few more) are refused, and so is a value with a control character.
- The store ignores `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`, so the headers never travel through a proxy you did
  not name.

### Redirects

Headers and requests never reach an origin (scheme, host, port) other than the configured one.

| Redirect | Followed |
|---|---|
| Same origin, even another path outside the base path | Yes |
| `http` on port 80 to `https` on port 443 of the same host | Yes (the only exception) |
| Another host or port, a lower scheme (`https` to `http`), an address with credentials | No |
| More than `maxRedirects` hops | No |

A redirect that is not followed fails the read (`denied`) and no request is sent to the other origin.

See [control-plane polling](control-plane-polling.md) for failures, limits and the state directory.
