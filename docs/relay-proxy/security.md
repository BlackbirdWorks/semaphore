# Security

## Two kinds of key

| Key | Where it lives | What it allows |
|---|---|---|
| Admin key | `auth.adminKeys` in the bootstrap file. A plain string, `{fromEnv: NAME}` or `{fromFile: PATH}`. | The admin endpoints (`X-API-Key` header, see [advanced usage](advanced-usage.md)). It does not evaluate flags: a flag handler refuses it. |
| API key of a flag set | `apiKeys` in the flag-set document, a list of plain strings. | Evaluation of the flags of that one flag set. It never opens an admin endpoint. |

- The bootstrap file is never published. Admin keys never appear in the manifest or in a document.
- A key that is both an admin key and the API key of a flag set grants nothing while the clash exists. See the
  [probes page](probes.md#admin-key-equal-to-a-flag-set-key).
- A request with an unknown key, an empty key or the key of a removed flag set gets `401`, with no hint of the reason.
- Prefer `fromEnv` or `fromFile` for admin keys and for every secret of a connection. A secret that you write in the
  file is plain text in the file.

## Wrong keys and floods

API keys ship inside external clients, so expect a stream of wrong, expired, garbage and huge keys. The relay makes a
refusal cheap. It does not rate-limit by address.

What the relay does for a request with a bad key:

- The key is checked before anything else: before the body is read, decoded or decompressed, before the evaluation
  context is built, before a stream or a queue slot exists.
- The relay does not read the body of the request.
  - On HTTP/1 a refused request that has a body gets `Connection: close`, so the server closes the connection instead
    of reading up to 256 KiB of the body to reuse it.
  - A body with a `Content-Length` costs the server nothing.
  - A chunked body costs at most 256 KiB, the bound of `net/http`.
  - On HTTP/2 the stream is reset and the connection is kept.
- The request line and the headers, the key included, are limited to 1 MiB (`MaxHeaderBytes`, the default of Go).
- A key longer than the longest configured key is refused without being hashed. The cap comes from your keys, so no
  valid key is ever refused for its length or its shape: a plain string and a UUID work the same.
- The key is hashed once with a per-process random seed and looked up in one map: the cost does not grow with the number
  of keys. A key whose hash matches is compared byte for byte, without an early exit.
- The answer is a constant body (`401`, `{"message": ...}`). A refusal builds no error, no formatted message, no JSON.
- A refusal is logged at the `debug` level only. At `info` and `warn` there is no line per refusal, so a flood cannot
  fill the log. The key is never in the line (the `apiKey` query parameter is redacted). Alert on the rate of
  `requests_total` with `code="401"` instead.
- A refusal adds no series: `requests_total` counts it with `code="401"` and the route. The `method`, `host`
  and unrouted `url` labels are bounded, and a refused request can not take a new value, see
  [HTTP request metrics](observability.md#http-request-metrics).
- Nothing grows with the number of distinct bad keys: no map entry, no metric label, no log field.

What belongs in front of the relay (load balancer, ingress, WAF):

- A rate limit per client address, and a limit on new connections per address.
- A smaller limit on the size of the request headers, if your keys are short.
- A limit on the size of the request body. The relay limits the bodies it reads, not the ones it refuses.

Public flags: a request without a key is served by the public flags when the generation has them; a request with a
wrong key is still refused with `401`, it never falls back to them.

## Plain keys in published documents

The flag-set document holds the API keys as plain strings, as the configuration file of version 1 did. Whoever can read
the object can use the keys. The protection is the store:

- Give the relay read access to the control-plane bucket and nothing more. Give write access to the publisher only.
- Turn on encryption at rest on the bucket.
- Restrict who can list and read the bucket, as for any secret.
- Rotate a key by publishing a new document, see the [runbook](runbook.md#rotate-an-api-key).

API keys of an SDK client are not secrets of the same weight as an admin key: they identify a flag set and can be read
by a client of that flag set. Treat the admin keys as secrets.

## What is never logged or shown

- Admin keys and API keys never appear in a log line, an error, `config print`, `/info` or a metric label. They show as
  `[REDACTED]` where a value would print. `/info` counts keys (`config.flagSets[].apiKeys`) and never lists them.
- A secret reference (`fromEnv`, `fromFile`) prints as written and is not resolved by `config print`.
- An error of the bootstrap file names the path of a key and its line. Under `auth` an unknown key is reported by path
  and line only.
- `/info` shows closed codes. The free text of a failure can quote the content of an object, so it goes to the logs only,
  and only in the `detail` of a rejected `"runtime reload"` line.
- A validation error of a flag-set document never prints a key; a duplicate names the path of the first use.
- A URL that is printed must not carry credentials; the file is refused when it does.

## State directory

`controlPlane.stateDir` holds a copy of what the relay serves, including the flag-set documents with their plain API
keys. Treat it as sensitive.

- The relay creates the directory with mode `0700` and its files with mode `0600`. An existing directory keeps its mode.
- The relay refuses a directory that is a symbolic link or that any user can write to. The owner does not matter, so a
  volume that Kubernetes mounts with `fsGroup` works.
- Give the directory to the relay user only. Do not share it between services.
- The files are written to a temporary name and renamed, so a crash leaves the previous state readable.

## Transport

- The relay listeners speak plain HTTP (`http1`, and `h2c` on request) by default. A listener serves TLS with a `tls`
  block or the protocol `h2`; see [TLS and HTTP/2](bootstrap-config.md#tls-and-http-2). Keep the `ops` listener on a
  private address.
- Self-signed `h2` (no certificate given): the traffic is encrypted, but a client that does not pin the generated
  certificate cannot tell the relay from an attacker in the middle. A client that skips verification gets encryption
  without authentication of the server.
  - When the network is not trusted, pin the certificate or use real certificates (`certFile`/`keyFile` or
    `cert`/`key`).
  - Get the pin over a connection you trust, or compare its SHA-256 fingerprint with the one in the startup log of the
    relay. A pin taken from the network you do not trust gives nothing.
  - The generated certificate changes at every restart and at every renewal (about 335 days after start), so a pin
    does not survive either.
  - The certificate names the host name of the machine, which any client that connects can read.
- Connections to S3 use HTTPS unless `endpoint` says `http://`. Use `http://` for a local emulator only. Add
  `caBundleFile` for a private certificate authority, see [connections](../concepts/connections.md).
- Connections to Redis and Valkey have TLS off until `tls.enable` is true; the keys `tls.serverName` and
  `tls.caBundleFile` set the name and the authorities.
- Credentials of a connection come from the default credential chain, a role, or secrets (`fromEnv`, `fromFile`). Give
  the role the least access: read on the control-plane bucket.
