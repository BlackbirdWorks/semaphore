# Security

## Two kinds of key

| Key | Where it lives | What it allows |
|---|---|---|
| Admin key | `auth.adminKeys` in the bootstrap file. A plain string, `{fromEnv: NAME}` or `{fromFile: PATH}`. | The admin endpoints (`X-API-Key` header, see [advanced usage](advanced-usage.md)). It does not evaluate flags: a flag handler refuses it. |
| API key of a flag set | `apiKeys` in the flag set file, a list of plain strings. | Evaluation of the flags of that one flag set. It never opens an admin endpoint. |

- The bootstrap file is never served. Admin keys never appear in a flag set file.
- A key that is both an admin key and the API key of a flag set grants nothing while the clash exists. See the
  [probes page](probes.md#admin-key-equal-to-a-flag-set-key).
- A request with an unknown key, an empty key or the key of a removed flag set gets `401`, with no hint of the reason.
- Prefer `fromEnv` or `fromFile` for admin keys and for every secret of a connection. A secret that you write in the
  file is plain text in the file.

## Wrong keys and floods

API keys ship inside external clients, so expect a stream of wrong, expired, garbage and huge keys. The relay makes a
refusal cheap. It does not rate-limit by address.

What the relay does for a request with a bad key:

- The key is checked before anything else: before the body is read, decoded or decompressed, and before an evaluation
  context, a stream or a queue slot exists. A refused request with a body gets `Connection: close` on HTTP/1.
- A key longer than the longest configured key is refused without being hashed. No valid key is refused for its length
  or shape.
- The answer is a constant `401` body. A refusal is logged at the `debug` level only, so a flood cannot fill the log,
  and the key is never in the line. The 404 of an unknown path is logged at the `debug` level too (a real route keeps its level). Any other request line cuts the path, query, host and
  user agent at 2,048 bytes and says how long the value was. Alert on the rate of `requests_total` with `code="401"` instead.
- A refusal adds no metric series and nothing else grows with the number of distinct bad keys, see
  [HTTP request metrics](observability.md#http-request-metrics).

What belongs in front of the relay (load balancer, ingress, WAF):

- A rate limit per client address, and a limit on new connections per address.
- A smaller limit on the size of the request headers, if your keys are short.
- A limit on the size of the request body. The relay limits the bodies it reads, not the ones it refuses.

Public flags: a request without a key is served by the public flags when the generation has them; a request with a
wrong key is still refused with `401`, it never falls back to them.

## Plain keys in flag set files

The flag set file holds the API keys as plain strings, as the old relay configuration file did. Whoever can read
the object can use the keys. The protection is the store:

- Give the relay read access to the flag bucket and nothing more. Give write access to the people who change flags only.
- Turn on encryption at rest on the bucket.
- Restrict who can list and read the bucket, as for any secret.
- Rotate a key by changing the flag set file, see the [runbook](runbook.md#rotate-an-api-key).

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

## URLs in logs, errors and traces

A URL in a log line, an error, a status or a trace span is shown with its scheme, host and path only.

- The user info, the query string and the fragment are never shown: `https://user:<password>@host/p?sig=<value>#f` is written
  `https://host/p`. The log handler applies this to every error and every URL value that is logged, and the clients do
  the same for the spans (`url.full`) and the status of a failed call.
- The webhook kinds show the scheme and the host only: the Slack, Discord and Microsoft Teams notifiers, the webhook
  notifier and the webhook exporter. Their path is the secret.
- A URL that cannot be parsed shows as `[REDACTED]`.
- A URL inside the query or the fragment of another URL (a redirect target) goes with it. In free text, a second URL that
  follows a first one that has a query, with no space between them, is dropped with that query.
- Inside free text (an error message) only a URL that has a scheme (`https://...`) is recognised; `host:443/path?sig=x` written without one is not.
- Warning: for every other kind (an HTTP flag source, an object store endpoint) the path is shown. Do not put a secret
  in the path of such a URL: send it as a header (the `headers` setting of an HTTP connection).
- Text that is not a URL (a token that sits in a plain string) is not recognised. A secret in a log message you write
  yourself is not removed.

What the reduction does not cover:

- Credentials that are not inside a `scheme://` URL: a DSN such as `user:<password>@tcp(host)/db`, a key/value DSN such as
  `password=...`, `host:443/path?sig=...` written without a scheme, and any secret in free text.
- Do not put a secret in such a place. Where a setting can take a secret, prefer a reference (`fromEnv`, `fromFile`):
  the secret then stays out of the file and out of whatever else the relay prints.

## Cache directory

`cacheDir` holds a copy of what the relay serves, including the flag set files with their plain API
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
  the role the least access: read on the flag bucket.
