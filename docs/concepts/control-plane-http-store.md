# Control-plane HTTP store

> Status: the relay serves the HTTP store (`HTTPStore` in `internal/manifestreader`) when a connection is of
> `type: http`. It serves the manifest, the flag files, the flag-set documents and the segment definitions, like the
> [file store](control-plane-file-store.md) and S3. The other retriever kinds come back with issue #57.

The [manifest reader](control-plane-polling.md) reads the manifest and its objects through a small store interface.
The HTTP store reads them from a web server: a key is read with `GET <url>/<key>`.

## When to use it

- A static file host, a CDN or an object store behind a plain HTTPS address, with no cloud SDK in the relay.
- An internal service that serves the published files.
- Not for a store that already has a bucket client: S3 can read object versions and the HTTP store cannot.

## Configuration

```yaml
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

Each timeout is at most `10m`.

The manifest key and every object `key` of the manifest are read below `url`. Objects can name other connections,
including other `http` ones. Connection settings need a restart (`pendingRestart` lists `connections`), like every
other connection.

## What the server must provide

- `GET` of each key returns `200` with the bytes of the object, or `404` (or `410`) when it does not exist.
- The bytes are the stored bytes, not an encoded form of them: see [Compression](#compression).
- A validator is not required, but it makes a check cheap: see the next section.
- `HEAD`, directory listings, range requests and object versions are not used. A `versionId` in a manifest is
  answered as a missing object.

## Change detection and its cost

The reader polls: once per interval it asks for the manifest with the validator it holds, and reads the objects only when
the manifest changed. The store keeps one tag per object and remembers which validator it came from:

| The server sends | The store sends | A check costs | Not modified when |
|---|---|---|---|
| An `ETag` | `If-None-Match: <the ETag>` | One request, `304`, no body | The server answers `304`, or answers `200` with the same `ETag` (the body is then not read) |
| No `ETag`, a `Last-Modified` | `If-Modified-Since: <the date>` | One request, `304`, no body | The server answers `304`, or answers `200` with the same date and the same bytes |
| Neither | Nothing | One full `GET` of the body | The body hashes (sha256) to the digest the store holds |

- An `ETag` that the server sends is used as it came, weak (`W/"..."`) or strong.
- The date has a resolution of one second. A `Last-Modified` less than two seconds older than the answer is not used
  as a validator. The answer time is its `Date` header, or the clock of the relay when it has none.
  - The store then holds the digest of the body alone, so the next check reads the body and a second write within
    the same second is seen.
  - The tag changes once to the date form when the file is older.
  - A server that answers `304` for an unchanged date still cannot show a rewrite that keeps an old modification
    time (a tool that sets it back). Prefer a server with an `ETag`.
- A server with neither validator works, at the price of the body on every check. For the manifest this is the size
  of the manifest once per interval; the objects are only read when the manifest changed.
- A `304` for a request that sent no validator (including a held tag the store cannot send) is an error, never "not
  modified".
- A tag the store does not know (one saved by another store) makes no condition: the object is read in full.

The cost of a quiet poll does not depend on the number of flag sets, objects or API keys: one request for the manifest.

- It is conditional (no body) when the store holds a validator it can send.
- It is a full `GET` of the manifest when the server sends neither validator.
- A manifest that changes `K` objects costs the manifest plus `K` object requests.

See [control-plane polling](control-plane-polling.md#request-budget).

## Keys and containment

A key is refused before any request (reason `denied`, not retryable) when it is empty, starts or ends with `/`, has a
`.`, `..` or empty element (`a//b`), contains a backslash or a NUL byte, or is longer than `1024` bytes.

Each element of a key is escaped as one path segment, so no character of a key is a delimiter of the URL:

| Key | Request path below the base |
|---|---|
| `manifests/stable.yaml` | `/manifests/stable.yaml` |
| `with space.json` | `/with%20space.json` |
| `a.json?token=x` | `/a.json%3Ftoken=x` (no query) |
| `a.json#frag` | `/a.json%23frag` (no fragment) |
| `p%2Fx` | `/p%252Fx` (an encoded slash is data, not a slash) |
| `%2e%2e/secret` | `/%252e%252e/secret` (not a parent element) |
| `//evil.example/x`, `../x`, `/x` | refused |

- The first request of a read goes to the host and the base path of `url`.
- A redirect can lead a later request to another path of the same origin (see [Redirects](#redirects)).
- The base URL itself is checked when the file loads: no credentials, query or fragment.

## Responses

| Answer | Result |
|---|---|
| `200` | The object |
| `304` | Not modified (only for a conditional request) |
| `404`, `410` | Missing: the same result as an S3 `404`. The last good content of the object is kept |
| `401`, `403` | `denied`, not retryable, cause "http access refused". The last good content is kept and the reader retries slowly |
| `429` | `error`, retryable, throttled: the reader backs off one step further |
| `408`, `5xx` | `error`, retryable |
| Another `4xx` | `denied`, not retryable |
| `1xx`, another `2xx` (`204`, `206`), a `3xx` that is not followed | `error`, not retryable |
| Network error, timeout, TLS error, cancelled context | `error`, retryable |
| A body shorter than its `Content-Length` | `error`, retryable: never an object |
| A body larger than the limit | Too large |

The reader keeps serving the last good content through every failure above; `/info` and the reader status show the
reason (`error`, `denied`, `timeout`, `missing`), never the address or a header.

### Retry-After

A `429` or a `5xx` with `Retry-After` (a number of seconds or an HTTP date) asks the reader to wait at least that long
before it tries again.

- The store passes on at most `5m`.
- It never passes a negative wait. A number too large for 64 bits is the longest wait.
- It ignores a value that is neither a number nor a date.
- The reader raises its wait to that value and never above its backoff cap (`5m` by default). A server can slow a
  relay down and cannot stop it.
- This holds for the manifest poll and for a failing object.
- It never shortens the normal backoff.

## Limits

- Size: the reader passes the limit of each read (the size listed in the manifest for an object, the manifest limit
  for the manifest).
  - The store never keeps more than the limit.
  - A `Content-Length` above the limit is refused without reading the body.
  - A body without a `Content-Length` is read up to the limit plus one byte.
- Time: `timeouts.connect`, `timeouts.responseHeader` and `timeouts.request` above, and the request timeout of the
  reader. A cancelled context ends the read, body included.
- Redirects: at most `maxRedirects`, see below.
- Keys: `1024` bytes.

## Compression

Transparent decompression is **off**.

- The store sends `Accept-Encoding: identity` and returns the bytes as the server sent them.
- The size in the manifest and the checksum cover those stored bytes, the same bytes as in an S3 object or a file.
- An answer with a `Content-Encoding` other than `identity` is refused (`denied`, cause "http content encoding
  refused") instead of being passed on as the object.
- Publish the files uncompressed, or configure the server to serve them with no content encoding.
- A compressed body therefore cannot grow past the limit.

## Security rules

### https

- `url` must be `https://`.
- `http://` is accepted for a loopback host only (`localhost`, `127.0.0.0/8`, `::1`), for development.
- `http://` is accepted for any host when `allowCleartext: true`.
- Without TLS, anyone on the path can read the files and every header. Use `allowCleartext` only on a network you trust.

### TLS

- The certificate and the host name are always verified, against the system roots plus `tls.caBundleFile`.
- A bundle file that is empty, or holds no certificate, is refused at start.
- There is no setting that turns the verification off.
- TLS 1.2 is the lowest version. `tls.minVersion: "1.3"` raises it.

### Credentials

- `headers` values are secret references read from the environment or a file when the relay starts. An inline value is
  rejected.
- They are never logged and never in an error. Configuration dumps print the reference (or a marker).
- `/info` and the reader status never show an address or a header.
- Names that the store sets itself are refused: `Host`, `Accept-Encoding`, `If-None-Match`, `If-Modified-Since`,
  `Range`, the hop-by-hop headers and a few more. A value with a control character is refused too.
- The URL cannot carry credentials.

### Cleartext, at connect time

- Without `allowCleartext`, a `http://` connection is also refused when the address the host name resolves to is not
  a loopback address (for example a `localhost` entry that points elsewhere). The check is made on the address that
  is dialled.
- Scope: the setting names the server, so the rule guards against a mistake in the file or the name service. It does
  not guard against a hostile manifest: a manifest cannot change the host.

### No proxy

- The store ignores `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`.
- It connects to the address it is given, so the headers never travel through a proxy the operator did not name.

### Delimited bodies only

- An HTTP/1 answer with neither `Content-Length` nor chunked encoding ends where the connection closes, so a cut
  cannot be told from the end.
- The store refuses it (`denied`, cause "http body is not delimited").
- Why: the manifest has no checksum of its own, and the reader keeps the tag of a manifest it rejected.

### Response headers

- Response headers larger than `64 KiB` fail the read.

### Redirects

The headers and the request never reach an origin (scheme, host, port) other than the configured one. A redirect is
followed only to that origin, with one exception.

| Redirect | Followed |
|---|---|
| Same origin | Yes |
| `http` on port 80 to `https` on port 443 of the same host | Yes (the only exception) |
| Another path of the same origin, even outside the base path | Yes |
| Another host (a different spelling of it too, such as a trailing dot or an address for the name) | No |
| Another port | No |
| An `http` base on another port that upgrades to `https` | No |
| A lower scheme (`https` to `http`, also in the middle of a chain) | No |
| An address with credentials | No |
| More than `maxRedirects` hops | No |

- A default port written out (`https://host:443`) equals the default.
- A redirect that is not followed fails the read (`denied`, cause "http redirect refused") and **no request is sent**
  to the other origin.
- The base path is a naming convention and no boundary: the server that already holds the headers decides its own
  paths.
- Why the store does not rely on the Go client for this: the client removes `Authorization` and cookies on a change
  of domain, but keeps a header such as `X-Api-Key`.

### Validators and redirects

A validator is only good for the address it came from.

- When a key is served after a redirect, the store records which final address served it.
- A `304`, or a `200` with the same `ETag`, from another address than the one recorded is no proof that the object
  is unchanged. The redirect now leads elsewhere, or no longer exists, or was added.
- The store then reads the object again without a condition, and the new tag belongs to the new address.
- A key that is served without a redirect has no such record, so its tags are as described above.
- Result: two releases that share an `ETag` cannot hide a change of the redirect.
- Cost: one extra request on the poll where the redirect target changes.

### Validators

- A `304` that names another `ETag` than the one sent means the held object is not the current one. It is an error,
  never "not modified" (the `W/` prefix is ignored in the comparison).
- A `412` is a refusal.

### Containment

- See [Keys and containment](#keys-and-containment).

### Errors

- An error holds no part of the request: no address, no header, no text of the answer.

## Writing the files

The [publisher](../tooling/publish.md) writes objects first and the manifest last. For an HTTP server this is a file
copy or an upload to the host behind the address.

- Replace each file atomically, or serve it from a place that is replaced as a whole.
- The reader survives a file that is read while it is written: the size or checksum of an object does not match, so
  it is read again at the next poll.
- A manifest cut at a place where it still decodes cannot be told from a complete one.

A CDN can serve an old manifest for as long as its cache time allows. The relay then sees the change when the cache
does.

- Give the manifest a short cache time.
- Give the immutable object files (their keys hold their digest) a long one.

## Writing a reader

The HTTP store passes the store suite (`storetest`) and the reader suite (`readertest`), against three servers:

- One with an `ETag`.
- One with only `Last-Modified`. It waives `content-addressed-etag` (the tag holds the date).
- One with no validator.

Every variant waives `versions`. See [Writing another store](control-plane-file-store.md#writing-another-store) and
[Writing a reader](control-plane-file-store.md#writing-a-reader).
