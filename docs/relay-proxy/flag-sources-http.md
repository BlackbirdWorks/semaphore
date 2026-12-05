# Flag sets from an HTTP server

The relay can read its flag set files and flag files from a plain HTTP server: a static file host, an internal service,
an object store behind a CDN. Use a connection of type `http`. How the relay serves the flags is the same as for S3: see
[flag sets from your buckets](flag-sources.md). The connection can also be the source of `flags.sources`.

- You add, change and remove flag sets by changing the files on the server. No restart. Removing a flag set also needs
  its `key` line removed from `flagSets.sources`, then `SIGHUP`: a file that the server stops answering is a problem of
  the moment, and the flag set keeps its last flags.
- A server cannot be listed, so you name each flag set file: the source has a `key`, never a `prefix`.
- A file whose `ETag` or `Last-Modified` did not change is not downloaded again.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the server again.

## Example

```yaml
version: 2
connections:
  web:
    type: http
    url: https://flags.example.com/semaphore     # the base URL: a key is read at <url>/<key>
    headers:
      Authorization: {fromEnv: FLAGS_TOKEN}      # optional: see Headers and secrets
    maxRequestsPerSecond: 20                     # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: web, key: flagsets/checkout.yaml}   # GET https://flags.example.com/semaphore/flagsets/checkout.yaml
    - {connection: web, key: flagsets/search.yaml}
```

A flag set file on the server is written as in [flag sets from your buckets](flag-sources.md#the-flag-set-file). Its
flag files are `key` entries, read from the same server:

```yaml
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml                     # https://flags.example.com/semaphore/flags/checkout.yaml
```

## Explicit files only

- Every flag set file and every flag file is one URL. The relay reads exactly the keys you name.
- `flagSets.sources[].prefix` and a `prefix` entry in a flag set file are refused: a server has no listing.
  The error names the setting.
- To add a flag set, put its file on the server and add a `key` line to `flagSets.sources`, then send `SIGHUP`. A flag file needs no change to the bootstrap file: name it in its flag set file.
- A key ends in `.yaml`, `.yml` or `.json` (and `.toml` for a flag file): the format is taken from the extension, the
  `Content-Type` is not read. A key cannot carry a query string. A GO Feature Flag URL such as `/api/flags` or
  `/flags?env=prod` needs a URL with an extension: publish the file under a path such as `/flags/prod.yaml`, or
  rewrite the path in a reverse proxy.
- Upload the flag files before the flag set file names them. A flag file that the server does not have is asked for
  again, with a growing wait: at the latest after 8 polls.

## What the server should send

The relay asks again with a conditional `GET` and only downloads a file that changed.

| The server sends | The relay asks | An unchanged file |
|---|---|---|
| `ETag` | `If-None-Match` | `304`, nothing is downloaded |
| only `Last-Modified` | `If-Modified-Since` | `304`, nothing is downloaded |
| neither | a plain `GET` | the file is downloaded at every poll and compared by its content: no reload, no event |

- A file that is written again with the same bytes does not change the flag sets when the server sends no validator.
- Use a server that sends an `ETag` for big files or short poll intervals.
- Only `GET` is used. GO Feature Flag's `method` and `body` are not needed.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| `200` | The file is read (at most the size limits of [flag sources](flag-sources.md#limits)) |
| `304` | Unchanged |
| `404` or `410` | A flag set file that was served keeps its flags and the status shows the problem, as if the server had failed; a flag set file that was never there is not served yet. A missing flag file is a problem of the flag sets that name it |
| `401` or `403` | Refused: the relay reports it in its status, see [If it does not work](#if-it-does-not-work). A flag set file that was served keeps its flags |
| `429`, `5xx`, a timeout, a network error | The flag sets keep what they served and the relay tries again at the next poll, with the usual backoff |

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `url` | required | The base URL, `https` (or `http` for a loopback host, or with `allowCleartext`). No user, query or fragment |
| `allowCleartext` | `false` | Allows `http://` for a host that is not a loopback address |
| `headers` | none | Headers sent with every request, as secrets |
| `tls.caBundleFile` | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | `10s`, `20s`, `30s` | The longest a dial, the response headers and one request may take |
| `maxRedirects` | `3` | Redirects followed, to the same origin only |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- An `https` address may name any host, a private address included. `http` is for a loopback host, unless you set
  `allowCleartext`.
- A redirect to another host or port is not followed, and the headers never leave for another origin.

## Headers and secrets

- A header value is a secret: write `{fromEnv: NAME}` or `{fromFile: PATH}`, never the value.
- Keep a token out of the bootstrap file with `fromEnv`:

```yaml
connections:
  web:
    type: http
    url: https://flags.example.com
    headers:
      Authorization: {fromEnv: FLAGS_TOKEN}      # the value of the variable is "Bearer <token>"
```

- The value of a header is never written to a log, an error, `/info`, `/readyz`, `/metrics` or a trace.
- Put no user name or password in `url`: it is refused.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

When a flag set never appears and nothing is logged: a flag set file that answers `404` at start is waiting for the
file, so the relay shows nothing for it (no message, no entry in `/info`, and `/readyz` answers `200`). Check the `url`,
the `key` path and that the server serves the file.

When the server fails or refuses, the relay logs `the pass failed` with a reason, keeps the last good flag sets and
tries again at the next poll.

- `the store refuses the object (denied)`: the server answered `401` or `403`. Check the header and its value.
- `the object does not exist` for a flag set file: only a flag set file that was served before and now answers `404`, or a flag file named by a flag set, shows this. The flag set keeps its flags, and `/info` shows it as invalid with `keptPrevious`.
- A certificate error: set `tls.caBundleFile` to the authority that signed the server.
- A server that never answers: the request ends at `timeouts.responseHeader` (the server sends no headers) or `timeouts.request` (it stops in the middle of the file). Each `key` line has a poll of its own, so a slow server does not hold the flag sets of the other `key` lines: those on other servers change at their normal interval, and the slow one gets one request at a time, not one for each interval. Its flag sets keep what they served until the request ends or the server answers. The flag sets of one `key` line share its poll: if one of them has flag files on another connection that is slow or hangs, the other flag sets of that line wait for it too.
- The same message, with a `200` answer: the relay asks for an uncompressed file (`Accept-Encoding: identity`). A server that compresses although it was asked not to is refused, with the reason `refused`. Turn the compression off for these files.

See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `http` retriever reads one URL. Here the base URL is the connection and each file is a `key`. See
[the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
