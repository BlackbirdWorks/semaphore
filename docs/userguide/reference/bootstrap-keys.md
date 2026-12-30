# Bootstrap file

The bootstrap file is the configuration of the relay proxy: connections to backends, where the
flag set files are, listeners, observability and admin keys. It is strict: an unknown key is an error.

> **Status.** This is the only format the relay reads (`internal/relay/bootstrap`). A file in the old configuration format is rejected with
> `version 2 required` and nothing starts. See [Run, reload and stop](#run-reload-and-stop) for what the relay does with it.

## Run, reload and stop

- Start: `semaphore --config bootstrap.yaml` (or `SEMAPHORE_CONFIG`). The flags `--log-level`, `--log-format`, `--listen`,
  `--ops-listen` and `--cache-dir` (given empty it means no cache directory, whatever the variable and the file say) override the variables, which override the file, at the start and on
  every reload. Boolean flags (`--help`, `--version`) take `true`, `1`, `yes`, `false`, `0` or `no` in any case, only with `=` and the long name (`--help=no`; `-h=false` is a usage error). `--help` prints the flags and their variables and exits 0 (it wins over `--version`, and `--help=false` or `--version=false` request nothing); an unknown flag prints the usage on stderr and exits 2, with `--version` too (the command line is parsed strictly before the version is printed). Every reference of `auth.adminKeys` must resolve at the start: if one does not, the relay exits with a
  path-addressed error that holds no secret. An invalid file or one in the old format exits with a non-zero
  status and starts nothing. After the start the process never exits because the store is unreachable: `/readyz` shows
  the state, see [probes](probes.md).
- YAML limits: bootstrap files reject more than 100,000 expanded YAML node visits. Flag files reject YAML nesting
  deeper than 200 levels or excessive alias expansion.
- Listeners: one `api` listener and at most one `ops` listener, each with its own address (the ops listener can bind another host, for
  example `127.0.0.1:1032`), with ports from 1 to 65535 (`:0` is refused by the relay and by `semaphore-cli config validate`, with the path of the
  address; a tool that only reads the file does not check the layout). More
  listeners and the same address twice are refused by the validation (`semaphore-cli config
  validate` and the relay agree). The API can serve on a unix socket
  instead of an `api` listener, see [Unix socket](#unix-socket). `h2c` in `protocols` enables HTTP/2 over
  cleartext on the `api` listener. A `tls` block makes a listener serve HTTPS, and `h2` adds HTTP/2 over TLS, see
  [TLS and HTTP/2](#tls-and-http-2).
- `observability.logging.format: text` writes logfmt lines.
- Reload: `SIGHUP` reads the file again. Only `auth.adminKeys`, `flags` and `flagSets.sources` apply live; every other change is kept out and named in
  `pendingRestart` of the status, see the core. A file that does not load is logged and
  refused, the relay keeps what it has. The log line `reload queued` says the file was handed to the engine; the outcome
  is the `runtime reload` line (see [the reload log line](probes.md#reload-log-line)) and the status. A reload whose admin key reference does not resolve is rejected as a
  whole and the running keys stay. A change of the file on disk is not watched: send `SIGHUP`.
- Stop: on `SIGTERM` or `SIGINT` the relay shuts down in the order described in [Shutdown](#shutdown).
- Removed with the switch: the AWS Lambda mode and artifact are gone (`/admin/v1/retriever/refresh` makes the relay
  look at the flag set files now, see advanced usage), and so are the retrievers other than
  flag set files in S3, Google Cloud Storage, Azure Blob Storage, an HTTP server, a GitHub repository, a GitLab project, a Bitbucket repository, a Kubernetes ConfigMap, a Redis server or in a directory (a MongoDB collection, a PostgreSQL table or a DynamoDB table holds flag files) (more kinds of flag source come later, issue #57).

## Reload of each setting

A reload (`SIGHUP`) applies the settings marked `live` in place. A change to any other setting is kept out until the
next start and listed in `pendingRestart` of the status under the name in the last column. A row covers the key and
every key below it. The table is the one the relay reads, and a test compares the two.

| Key | Reload | `pendingRestart` name |
|---|---|---|
| `version` | restart | `version` |
| `server.listeners` | restart | `server.listeners` |
| `server.unixSocketPath` | restart | `server.unixSocketPath` |
| `server.unixSocketMode` | restart | `server.unixSocketMode` |
| `server.shutdown` | restart | `server.shutdown` |
| `server.ops` | restart | `server.ops` |
| `server.streams` | restart | `server.streams` |
| `server.validateFlags` | restart | `server.validateFlags` |
| `server.collector` | restart | `server.collector` |
| `server.evaluation` | restart | `server.evaluation` |
| `server.hideBanner` | restart | `server.hideBanner` |
| `server.versionHeader` | restart | `server.versionHeader` |
| `server.allowContextDateTime` | restart | `server.allowContextDateTime` |
| `server.configSync` | restart | `server.configSync` |
| `server.inProcessEvaluation` | restart | `server.inProcessEvaluation` |
| `connections` | restart | `connections` |
| `cacheDir` | restart | `cacheDir` |
| `startTimeout` | restart | `startTimeout` |
| `flagSets.pollInterval` | restart | `flagSets.pollInterval` |
| `flagSets.jitter` | restart | `flagSets.jitter` |
| `flagSets.maxObjects` | restart | `flagSets.maxObjects` |
| `flagSets.eventAccelerator` | restart | `flagSets.eventAccelerator` |
| `exporters` | restart | `exporters` |
| `notifiers` | restart | `notifiers` |
| `observability` | restart | `observability` |
| `evaluation` | restart | `evaluation` |
| `segments` | restart | `segments` |
| `auth` | live |  |
| `flagSets` | live |  |
| `flags` | live |  |

The sources (`flagSets.sources`) and the `flags` section apply live; the other keys of `flagSets` need a restart. Flag set files and flag
files are not part of the bootstrap file: the relay picks up a change in the bucket by itself, with no reload.

The full list of keys with their reload is in the [schema reference](schema.md#bootstrap-file).

## Rules

- The file is YAML with one document. A second document (`---`) is an error. The key `version: 2` is required, in
  any position. A file without it, or with another value, fails with `version 2 required`.
- An address `host:port` (a listener, a Kafka broker, a store address, the OTLP endpoint) writes its port as digits
  only, from 1 to 65535, with no sign and no leading zero (`1031`, not `+1031` or `01031`): the file is compared as
  written and the server binds the number. An address that breaks the rule is refused with the path of the key.
- Unknown keys are rejected. `studio` and the AWS Lambda `server.mode` are not part of the bootstrap file, so they are unknown
  keys. Flag sets are not written in this file: they are flag set files in your buckets.
- Every error names the path of the key and its line, for example
  `flagSets.pollInterval (line 12): invalid duration: expected a positive duration such as "60s"`.
  An error never contains a secret or an admin key. It does name keys, types and references written in the file
  (for example an unknown key or a connection name), except under `auth`, where an unknown key is reported by path
  and line only, so that a mis-indented admin key is not echoed.
- Scalars keep their YAML type: a string setting must be a string (write `bucket: "123"`, not `bucket: 123`), an
  integer setting must be an integer (`3`, not `3.0`), and a boolean must be `true` or `false`.
- URLs and addresses that are printed (`endpoint`, `queueUrl`, `tracing.otlpEndpoint`, Kafka addresses) must not
  contain credentials (`http://user:<password>@host`). Put them in a secret reference or a credentials setting.
- Durations are strings: `60s`, `1m30s`. A bare number is rejected.
- A key written for another kind of exporter, notifier or credentials is an error even with a zero value
  (`autoMigrate: false` on a `log` exporter).
- Names (connections, exporters, notifiers, listeners) match `^[a-z][a-z0-9-]{0,62}$`, are unique per kind, and
  `default` is reserved.
- The relay needs `flags.sources` or `flagSets.sources` (both together are allowed): `semaphore-cli config validate` and
  the relay refuse a file with neither, with the same message.
- The JSON Schema is generated from the Go types: `.schema/bootstrap-schema.json`. It carries the enumerations,
  ranges, defaults, name patterns and the keys required, and the keys not allowed, per kind and per credentials type (an absent or empty
  credentials `type` is `chain`). It also carries the Redshift rules: exactly one of `clusterIdentifier` and
  `workgroupName`, and `dbUser` not with `workgroupName` or `secretArn`. An empty string for an enumerated
  setting (for example `format: ""`) means "unset" and takes the default. The loader stays the
  authority: some rules (references between sections, uniqueness, host and URL checks) are not in the schema.

## Secrets

Connection credentials, webhook URLs and header values are `Secret` values, written as a reference:

```yaml
accessKeyId: {fromEnv: DEV_S3_ACCESS_KEY}          # value of the environment variable
secretAccessKey: {fromFile: /run/secrets/s3-key}   # content of the file, trailing newline removed
cert: {fromEnvB64: TLS_CERT_B64}                   # variable holds the value base64-encoded; the relay decodes it
```

- Exactly one form per reference (`fromEnv`, `fromEnvB64`, `fromFile` where accepted). A mix is a validation error that
  names the keys.
- `fromEnvB64` is accepted wherever `fromEnv` is. Decoding: standard base64, also the URL-safe alphabet and missing
  padding. Padding, when present, must be exactly what the last group needs (`QQ==`, `QUI=`): `QQ=`, `QUJD=` and
  `====` are refused; white space (space, tab, CR, LF) is ignored anywhere (a value wrapped by `base64` without `-w0` decodes).
  Trailing line breaks of the decoded value are removed, as `fromFile` does; the decoded value must be text.
- A `fromEnvB64` value that does not decode stops the start; the error names the key and the variable, never the value.
  An unset variable is an error as for `fromEnv`; an empty or decoded-empty one is handled as an empty `fromEnv` value by each setting. The variable is read from the process environment, which does not change while the relay runs,
  so a value is the same on every read. Most settings read it once at start. A reload (`SIGHUP`) of `auth.adminKeys` resolves the
  references again, as for `fromEnv`: that matters when the reference itself changed in the file. A value that is empty or only white space is the empty case, as an empty `fromEnv`; a value of only padding
  (`====`) is refused.

- An inline plain string is rejected (`inline secret not allowed`) unless the loader runs with the development flag
  (`LoadOptions.AllowInlineSecrets`).
- A secret never prints: `String`, `%v`, `%+v`, JSON, YAML and slog output all give `[REDACTED]`. The effective print
  shows the reference (`fromEnv: NAME`), never the value.

### API keys are plain strings

`auth.adminKeys` is a list of plain strings (the keys are UUIDs set dynamically) or secret references. No development
flag is needed. The keys are still never printed in errors, logs or the effective print (`[REDACTED]`), and a key may
appear only once. An admin key that equals an API key of a flag set is disabled, and the flag set does not get that key either: it
reports `admin-key-collision`, see [admin key equal to a flag-set key](probes.md#admin-key-equal-to-a-flag-set-key).

## Environment variables

Only these variables are read. Precedence: command-line flag, then variable, then file.

| Variable | Meaning |
|---|---|
| `SEMAPHORE_CONFIG` | Path of the bootstrap file (same as `--config`) |
| `SEMAPHORE_LOG_LEVEL` | `observability.logging.level` |
| `SEMAPHORE_LOG_FORMAT` | `observability.logging.format` |
| `SEMAPHORE_LISTEN` | Address of the `api` listener, for example `:8080` (created when missing) |
| `SEMAPHORE_OPS_LISTEN` | Address of the `ops` listener (created when missing) |
| `SEMAPHORE_CACHE_DIR` | `cacheDir` |
| `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` | `server.shutdown.drainDelay` |
| `SEMAPHORE_SHUTDOWN_TIMEOUT` | `server.shutdown.timeout` |

- Every other `SEMAPHORE_*` variable is ignored.
- A value from a flag or variable that fails validation is reported with its source (`set by flag --listen`,
  `set by environment variable SEMAPHORE_LISTEN`) and no file line. The two shutdown variables have no flag. The flags are `--config`, `--log-level`,
  `--log-format`, `--listen`, `--ops-listen` and `--cache-dir`.
- `SEMAPHORE_OPS_LISTEN` sets the address of the first `ops` listener. When there is none it adds a listener named
  `ops` (or `ops-2`, ... when that name is taken).
- The JSON Schema describes the file before overrides, so `listeners[].address` is optional in it; the loader still
  requires an effective value.
- The standard AWS SDK variables keep working for `credentials.type: chain`, and the OpenTelemetry SDK variables for
  tracing. Semaphore does not map them.
- `region` and `endpoint` come from the connection only: `AWS_REGION`, `AWS_ENDPOINT_URL`, `AWS_PROFILE` and the shared
  config files are ignored. `AWS_CA_BUNDLE` applies to the credential lookup of `chain` only; set `caBundleFile` on the
  connection for a private certificate authority.

## Keys and defaults

### Top level

| Key | Type | Default | Allowed |
|---|---|---|---|
| `version` | integer | required | `2` |
| `server` | object | one api listener | see below |
| `observability` | object | see below | see below |
| `evaluation` | object | none | see below |
| `auth` | object | none | see below |
| `connections` | map of name to connection | none | see below |
| `exporters` | map of name to exporter | none | see below |
| `notifiers` | map of name to notifier | none | see below |
| `flags` | object | none | see below |
| `flagSets` | object | none | see below |
| `cacheDir` | string | none | a directory path, see below |
| `startTimeout` | duration | `60s` | a positive duration (zero is refused), see below |
| `segments` | object | none (no segment) | see below |

### `server`

| Key | Type | Default | Allowed |
|---|---|---|---|
| `server.unixSocketPath` | string | none (the API serves on its listener) | a clean absolute path of at most 90 bytes; see [Unix socket](#unix-socket) |
| `server.unixSocketMode` | string | `0660` | three or four octal digits, at most `0777`; needs `server.unixSocketPath` |
| `server.listeners[].name` | string | required | name rules |
| `server.listeners[].address` | string | required | `host:port`, for example `:1031` |
| `server.listeners[].role` | string | `api` | `api`, `ops` |
| `server.listeners[].protocols` | list of string | `[http1]` | `http1`, `h2c`, `h2`, no duplicates; `h2` without `tls` serves a generated certificate, `h2c` refuses `tls` and `h2` |
| `server.listeners[].tls.certFile` | string | none | path of the PEM certificate chain, leaf first; goes with `keyFile` |
| `server.listeners[].tls.keyFile` | string | none | path of the PEM private key; goes with `certFile` |
| `server.listeners[].tls.cert` | secret | none | PEM certificate chain as `{fromEnv: NAME}` or `{fromEnvB64: NAME}`, read once at start; goes with `key`; `fromFile` is refused (use `certFile`) |
| `server.listeners[].tls.key` | secret | none | PEM private key as `{fromEnv: NAME}` or `{fromEnvB64: NAME}`, read once at start; goes with `cert`; never printed; `fromFile` is refused (use `keyFile`) |
| `server.listeners[].tls.selfSigned.hosts` | list of string | none | extra DNS names and IP addresses of a generated certificate (at most 32); only without files, `cert` and `key` |
| `server.listeners[].tls.minVersion` | string | `"1.2"` | `"1.2"` or `"1.3"`; quote it in YAML |
| `server.shutdown.drainDelay` | duration | `0s` (no delay) | `0s` to `10m` |
| `server.shutdown.timeout` | duration | `15s` | positive, at most `10m` |
| `server.hideBanner` | boolean | `false` | keeps the banner out of the standard output at start |
| `server.versionHeader` | boolean | `true` | sends `X-Semaphore-Version` and `X-Gofeatureflag-Version` on every answer of every listener; `false` sends none |
| `server.allowContextDateTime` | boolean | `true` | keeps the `currentDateTime` that a client sends in its evaluation context (`semaphore.currentDateTime`, `gofeatureflag.currentDateTime`), as GO Feature Flag does; `false` removes it, so that a caller of a relay exposed to untrusted callers cannot open a scheduled rollout early; the server's `evaluationContextEnrichment` can still set it |
| `server.configSync.minInterval` | duration | `1s` | the shortest time between two flag source checks that clients start with `flagConfigEtag` or `flagConfigLastModified`, for the whole relay; at least `1s`, at most `2s` (the longest a request waits for a check) and at most `flagSets.pollInterval` |
| `server.inProcessEvaluation` | boolean or object | `false` | serves the GO Feature Flag routes (`/v1/allflags`, `/v1/feature/{flagKey}/eval`, `/v1/data/collector`, `/v1/flag/change`, `/v1/flag/configuration`); off, these routes answer 404; OFREP, health, the probes and the streams switched on by their own keys are still served. An object takes `enabled`, `maxInlinedSegmentSize: {ids, bytes}`, `maxInlinedFlagBytes` and `maxInlinedFlagSetBytes`, see [endpoints](../relay-proxy/endpoints.md#in-process-providers) |
| `server.inProcessEvaluation.enabled` | boolean | `false` | the object form of the boolean above |
| `server.inProcessEvaluation.maxInlinedSegmentSize.ids` | integer | `1000` | most ids of a segment written into the rules of a flag, 1 to 10000 |
| `server.inProcessEvaluation.maxInlinedSegmentSize.bytes` | size | `64KiB` | most bytes of the ids of a segment written into the rules, 1 byte to `1MiB` |
| `server.inProcessEvaluation.maxInlinedFlagBytes` | size | `256KiB` | most bytes that the segments of one flag write into its rules, at most `4MiB` |
| `server.inProcessEvaluation.maxInlinedFlagSetBytes` | size | `8MiB` | most bytes that the segments of all the flags of one flag set write into their rules, 1 byte to `64MiB`; the flags past it, in the order of their keys, are served in the refused form |
| `server.ops.pprof.enabled` | boolean | `false` | needs a listener with the role `ops` |
| `server.ops.swagger.enabled` | boolean | `false` | serves the OpenAPI document and Swagger UI under `/swagger/` of the ops listener; needs a listener with `role: ops` |
| `server.ops.swagger.publicUrl` | string | none | where clients reach the api listener; the document names it for the client operations; needs `enabled: true`; `http` or `https`, a DNS name or IPv4 address, see [endpoints](../relay-proxy/endpoints.md#swagger) |
| `server.streams.sse.enabled` | boolean | `false` | serves the SSE change stream |
| `server.streams.sse.publicUrl` | string | none (not advertised) | absolute `http` or `https` URL, no credentials, query or fragment; needs `enabled: true` |
| `server.streams.sse.inactivityDelaySec` | integer | `0` (not advertised) | zero or more |
| `server.streams.websocket.enabled` | boolean | `false` | serves the WebSocket change stream and its `/ws/v1/flag/change` alias |
| `server.streams.maxConnections` | integer | `10000` | `0` turns the cap off; see [Change stream limits](stream-limits.md) |
| `server.streams.maxConnectionsPerKey` | integer | half of `maxConnections`, at least `1`; `0` (no limit) when `maxConnections` is `0` | most streams one API key may hold; `0` turns the limit off |
| `server.streams.maxAnonymousConnections` | integer | a quarter of `maxConnections`, at least `1`; `0` (no limit) when `maxConnections` is `0` | most streams all callers without an API key may hold together; `0` turns the limit off |
| `server.streams.allowedOrigins` | list of strings | none | origins besides the relay's own that may open the WebSocket stream from a browser; each is `scheme://host[:port]` (http or https, no path, no trailing slash) or the single entry `"*"`, which allows all; any other entry is refused at start |
| `server.streams.reconnectMin` | duration | `1s` | `0s` up to `reconnectMax` |
| `server.streams.reconnectMax` | duration | `15s` | `0s` turns the reconnect hint off, at most `10m` |
| `server.validateFlags.maxJsonBodySize` | size | `1MiB` | a size string such as `2MiB`, `64KiB` or `1500B`; `0B` means the default |
| `server.validateFlags.maxYamlBodySize` | size | `64KiB` | as above |
| `server.validateFlags.maxTomlBodySize` | size | `64KiB` | as above |
| `server.evaluation.maxBodySize` | size | `64KiB` | the largest body of the evaluation routes (OFREP single and bulk, `/v1/feature/{flagKey}/eval`, `/v1/allflags`); a larger body is not read past the limit and gets a `413` on `/v1/feature/{flagKey}/eval` and `/v1/allflags`, and `400` with the error code `INVALID_CONTEXT` on the OFREP routes (the OFREP document has no `413`); zero, a negative size and a size over `16MiB` are refused |
| `server.collector.maxBodySize` | size | `16MiB` | a size string such as `32MiB`; `0B` means the default |
| `server.collector.maxInFlightSize` | size | `32MiB` | the most bytes of collector request bodies decoded and handled at one time; a request that does not fit gets a `503`; `0B` means the default |
| `server.collector.maxEvents` | integer | `20000` | `0` means the default; a request with more events gets a `413` and nothing of it is queued; a negative value is refused |

- With no listener and no `server.unixSocketPath`, the relay has one `api` listener on `:1031`.
- At least one listener has the role `api`, unless `server.unixSocketPath` is set. Names and addresses are unique.
- The `api` listener serves what a client SDK calls (evaluation, streams, data collector) and nothing else. The `ops`
  listener (at most one, off unless you define it) serves the rest: `/admin/v1/*`, `/info`, `/metrics`,
  `/debug/pprof/*` and `/openfeature/v0/manifest`; see [endpoints](../relay-proxy/endpoints.md).
  - The `api` listener also serves `/health`, `/livez`, `/readyz` and `/startupz`, always; the `ops` listener serves
    them too.
  - Without an `ops` listener the others are not served, on any port: they answer `404` like an unknown path.
  - The relay logs one `INFO` line at start that says so. Scrapes and admin calls need the `ops` listener.
- The shutdown settings are described in [Shutdown](#shutdown).
- `server.ops.pprof.enabled` serves the Go profiler under `/debug/pprof/` on the `ops` listener and never on the `api`
  listener; see Profiling. With no `ops` listener the validation refuses it.
- `server.streams.sse.publicUrl` is the public base URL clients use to reach the relay. When it is set, the OFREP bulk
  evaluation advertises the flag change stream (`/stream/v1/sse/flag/change`) in `eventStreams`, with the API key of the
  caller in the URL, so that a provider subscribes instead of polling. The key in the query of that URL appears in the
  access logs of proxies in front of the relay. `inactivityDelaySec` is the delay after which a client takes the stream
  as inactive; `0` leaves it out.
- `server.validateFlags.*` limit the body of `POST /admin/v1/flags/validate` by format. A larger body gets a `413`.
- `server.collector.maxBodySize` limits the body of `POST /v1/data/collector`. A larger body gets a `413` and nothing of it
  is queued. The default holds the largest batch an official provider sends (10000 events, up to twice that after a
  failed flush).
- `server.collector.maxInFlightSize` limits the bytes of the collector request bodies the relay decodes and handles at one time.
  - It bounds the memory of decoding, not of receiving: a body takes its share once it has been read whole, so a client
    that sends slowly holds nothing. `maxBodySize` and the read timeout bound each body while it is received.
  - A request that does not fit gets a `503` with `Retry-After: 1`, and nothing of it is queued.
  - A request that is alone is always let through, so a limit below `maxBodySize` refuses only concurrent requests.
  - Why: decoding a body takes many times its size in memory.
- `server.collector.maxEvents` limits the number of events in one request. A request with more events gets a `413` and
  nothing of it is queued. The default (`20000`) refuses no official provider: it sends at most 10000 pending events, and
  twice that after a failed flush.
- A change of `server.ops`, `server.streams`, `server.validateFlags`, `server.evaluation`, `server.collector`, `server.hideBanner`, `server.versionHeader`, `server.allowContextDateTime` or `server.configSync` on `SIGHUP` is listed
  in `pendingRestart` (`server.ops`, ...) and applies after a restart. `server.versionHeader: false` stops the version headers on every listener (default true).

### TLS and HTTP/2

- A listener serves TLS when it has a `tls` block or `h2` in `protocols`.
- An empty `tls: {}` is HTTPS with a generated self-signed certificate.
- `h2` adds HTTP/2 over TLS (ALPN `h2`), next to HTTP/1.1.
- Without `tls` and without `h2` a listener stays cleartext HTTP/1.1, as before.

The certificate has one source per listener:

- `certFile` and `keyFile`: PEM files, read at start and again when they change (see Reload below).
- `cert` and `key`: PEM text from the environment (`{fromEnv: NAME}`, or `{fromEnvB64: NAME}` when the variable holds
  the PEM base64-encoded), read once at start.
  - A variable that is set but empty (or only white space, or empty once decoded) stops the start; the error names the key and the variable.
  - `fromFile` is refused here: use `certFile` and `keyFile`, which are read again when they change.
  - The key is a secret: never logged, dumped or put in an error.
  - It can not change while the process runs: restart.
- Neither: the relay generates a self-signed certificate in memory at start. Nothing is written to disk.

```yaml
# smallest config for HTTP/2 over TLS: a generated self-signed certificate
server:
  listeners:
    - name: api
      address: ":8443"
      protocols: [http1, h2]
```

```yaml
# a certificate and key from the environment (PEM text in CERT_PEM and KEY_PEM)
server:
  listeners:
    - name: api
      address: ":8443"
      protocols: [http1, h2]
      tls:
        cert: {fromEnv: CERT_PEM}
        key: {fromEnv: KEY_PEM}
```

```yaml
# the same, base64-encoded in the environment (no line breaks in a .env file or a CI variable)
server:
  listeners:
    - name: api
      address: ":8443"
      protocols: [http1, h2]
      tls:
        cert: {fromEnvB64: TLS_CERT_B64}
        key: {fromEnvB64: TLS_KEY_B64}
```

```sh
export TLS_CERT_B64="$(base64 -w0 < tls.crt)"
export TLS_KEY_B64="$(base64 -w0 < tls.key)"
```

On macOS and BSD, which have no `-w0`, use `base64 < tls.key | tr -d '\n'`.

```yaml
# certificate files, TLS 1.3 only
server:
  listeners:
    - name: api
      address: ":8443"
      protocols: [http1, h2]
      tls:
        certFile: /etc/semaphore/tls/tls.crt
        keyFile: /etc/semaphore/tls/tls.key
        minVersion: "1.3"
```

#### Generated certificate

A listener with `h2` and no certificate generates a self-signed ECDSA P-256 certificate in memory, valid for 1 year.

- Names: `localhost`, `127.0.0.1`, `::1`, the host name of the machine, the address of the listener when it is a specific
  IP, and `tls.selfSigned.hosts`. A client that verifies the certificate must dial one of these names: add the name your
  clients use to `hosts`.
- It renews itself in the last 30 days of its life. Open connections keep theirs. A certificate that ended is never
  served: if renewal keeps failing, handshakes fail (logged at error level, retried a minute later).
- Each listener (`api`, `ops`) generates its own, at every start and renewal, so its fingerprint changes. A client that
  pinned it must pin again after a restart and after a renewal. Use files or `cert` and `key` when clients must keep a
  pin.
- At start the relay logs one warning per listener with the SHA-256 fingerprint, the names and the end date (never the
  key). `GET /info` lists, per TLS listener, `source`, `fingerprintSha256`, `names`, `notBefore`, `notAfter` and, for a
  generated certificate, the public certificate as PEM in `certificate`. The gauge
  `semaphore_tls_certificate_expiry_timestamp_seconds{listener}` is the end of the certificate in Unix seconds.
- To pin it, take the `certificate` field of the listener in `GET /info` over a connection you trust, save it to
  `relay.pem`, compare its `fingerprintSha256` with the startup log, then call with
  `curl --cacert relay.pem https://host:8443/...`. A PEM fetched over an untrusted network gives nothing.

- `protocols` stays `[http1]` by default, also with `tls`: a listener with only a `tls` block is HTTPS with HTTP/1.1.
  Add `h2` to get HTTP/2; an HTTP/1.1 client still works on the same listener.
- Refused by the validation: `h2c` with `tls` or with `h2` (use `h2`), only one of `certFile` and `keyFile` (or of `cert`
  and `key`), two sources together (files and `cert`/`key`, naming the keys), `selfSigned` beside a pair, a
  `minVersion` other than `"1.2"` and `"1.3"`. Older versions than TLS 1.2 are never accepted.
- At start the relay reads both files (or the secrets); a file that can not be read, or two files that are not a certificate and its key,
  stop the start with an error that names the files and never shows key material.
- `tls` works on the `api` and on the `ops` listener, each with its own files. It does not apply to the unix socket:
  `server.unixSocketPath` is a local socket and stays cleartext (its access is the file mode). A file with a socket
  and an `ops` listener with `tls` is valid: the ops listener serves TLS, the socket does not.
- Reload of files: the certificate and the key are read again, without a restart and without closing a connection, when
  their content changes. The relay looks at the files at most once every 30 seconds, when a handshake arrives. Open
  connections keep the certificate they were made with.
- A reload that fails (a file removed or unreadable, content that is not a valid pair) keeps the last good certificate,
  is logged at the `error` level (`tls certificate reload failed, keeping the last good one`) and counted by
  `semaphore_tls_certificate_reload_failures_total`. When you replace the files, write the key first and the certificate
  last, or replace both by one rename of a directory or symbolic link.
- `http1` is served on a listener with `tls` whether or not it is listed, as on a cleartext listener: `protocols`
  adds `h2` or `h2c`, it does not remove HTTP/1.1.
- A change of the `tls` block itself (paths, minimum version) or of `protocols` is a change of `server.listeners` and
  needs a restart.
- Reload of the other sources: `cert` and `key` and the generated certificate do not follow the file: a changed
  variable needs a restart. The generated certificate only renews itself before it ends.
- HTTP/2 limits are the defaults of the Go standard library (250 concurrent streams per connection, 1 MiB of request headers). There is no write timeout, so the change streams stay open.

Deployment:

- Behind an L7 load balancer or ingress that ends TLS, keep the relay listener in cleartext (`http1`, or `h2c` if the
  balancer speaks HTTP/2 to its backends). Certificates then live on the balancer.
- Direct access, a service mesh without TLS termination, or a balancer that re-encrypts to its backends: use `tls` and
  `h2` (with real certificates, see [Security](../relay-proxy/security.md)). HTTP/2 over TLS lets an SDK client share one connection for many requests.

### Unix socket

`server.unixSocketPath` makes the API serve on a unix socket file instead of a TCP port, for a sidecar proxy on the same host.

```yaml
server:
  unixSocketPath: /run/semaphore/api.sock
  unixSocketMode: "0660"
```

- The socket replaces the `api` listener: with a socket and no listener the relay binds no `:1031`. A file that sets
  both `server.unixSocketPath` and a listener with the role `api` (also one added by `--listen`) is refused by the
  validation. An `ops` listener stays allowed and serves the monitoring endpoints on its own TCP address as usual.
- The path is absolute and clean (no `..`, no repeated or trailing `/`), at most 90 bytes, with no NUL byte. The limit
  is lower than the 104 bytes that some systems allow for a socket path, because the relay binds the socket next to
  the path before it moves it into place. The directory of the path must exist and be writable by the relay.
- `server.unixSocketMode` is the permission bits of the socket file, three or four octal digits (`0660`, `660`, `0600`),
  at most `0777`, `0660` by default. It is applied before the socket is reachable under the path: the relay binds
  the socket in a private directory (`0700`) next to the path, sets the mode and renames it. A client never finds the
  socket with the mode that the umask of the process would give. A mode without a path is refused.
- At start, a socket file at the path, left by a process that did not clean up, is removed. Anything else at the path (a
  regular file, a directory, a link) is never removed: the relay refuses to start and the error says the path is not a
  socket. A socket that another running relay still listens on is removed too: give each relay its own path.
- At shutdown the relay removes the socket file when the listener closes, if it is still the socket this relay created
  (a file or a socket of another relay that took its place is left alone). A relay killed by `SIGKILL` leaves the file; the next start removes it.
- Changes to either key are reported in `pendingRestart`; they need a restart.

## Shutdown

`SIGTERM` or `SIGINT` starts the shutdown. A second `SIGTERM` or `SIGINT` while it runs stops the relay hard at once,
in every stage below. The shutdown has three stages, in this order:

1. **New traffic drains.** `/readyz` (on the `api` listener and on the `ops` listener) answers 503 `shutting-down` and
   `/livez` keeps answering 200 until the process exits (its only 503 is the wait for a `startup: wait` connection at the start). The relay keeps serving for the drain delay
   (`server.shutdown.drainDelay`, or `SEMAPHORE_SHUTDOWN_DRAIN_DELAY`, `0s` by default), so that load balancers and
   Kubernetes stop sending traffic. Then the change streams close, so that their clients reconnect elsewhere, and the
   HTTP servers stop gracefully: the requests in flight finish. The timeout (`server.shutdown.timeout`, or
   `SEMAPHORE_SHUTDOWN_TIMEOUT`, default `15s`) bounds the streams and the servers; a request still in flight when it ends
   is cut and the process exits with status 1.
2. **The exporters and notifiers drain.** Once the servers stopped, the events of the last requests are in, and each exporter sends
   what it holds. Every exporter has a window of its own, `exporters.<name>.drainTimeout` (default `10s`), that starts
   when the servers stopped: it does not come out of the timeout, and a stage 1 that used the whole timeout leaves it
   whole. An exporter is stopped only when its window has passed: the call to its destination is cancelled, the
   events it did not confirm are counted as `drain` drops in the exporter status, there is one `warn` line with their
   number (never the events or the error of the destination), and the exit status is 1. The window of the stage is the
   longest exporter `drainTimeout`, or `10s` when that is shorter (the window of the notifiers, which has no setting).
   The notifiers drain in the same window, side by side with the exporters: each sends the changes it holds, and when
   the window ends the context of a call still running is cancelled and what is queued is dropped and counted. No
   change is taken after this stage.
3. **Everything else stops.** The loops end, the cache directory is written, the connections and the clients of the stores are released, and OpenTelemetry stops
   last, so that the spans of the steps above are exported: it flushes within its own 3 seconds.

The timeout covers stages 1 and 3 together: the clock of the timeout does not run during stage 2, so stage 3 has what
was left of the timeout when the servers stopped (nothing, if stage 1 used all of it). The window of stage 2 is on top of
the timeout.

The longest a shutdown takes is therefore `drainDelay + timeout + the stage 2 window (the longest exporter drainTimeout, at least 10 seconds) + 3 seconds`; with
`SEMAPHORE_SHUTDOWN_DRAIN_DELAY=10s` and the defaults it is 10 + 15 + 10 + 3 = 38 seconds. A clean shutdown exits with 0;
one that cut a request or an exporter, or stopped a part that did not answer, logs `shutdown: stopped hard` with what was
cut and exits with 1. A second signal does the same, also when nothing was left to cut. A notifier call that is cut at the end of stage 2 alone does not change the exit status (0) and
logs no `shutdown: stopped hard`: the `warn` line "the notifiers were cut at the end of the drain window" names them, and
the changes they did not deliver are counted as dropped. Nothing waits for ever: the context of a notifier call in progress is cancelled at the end of stage 2,
and a call to a store or a notifier that ignores its context cannot be cancelled, so the relay stops waiting for it at its
deadline and the process exit ends it.

Both settings are read at the start (a reload does not change them), are durations of at most `10m` (the timeout is positive, the drain delay may be `0s`), and the variable wins over the file, and a value that does not parse
stops the relay at the start. See [probes](probes.md#shutdown-in-kubernetes) for Kubernetes.

### `observability`

| Key | Type | Default | Allowed |
|---|---|---|---|
| `logging.level` | string | `info` | `debug`, `info`, `warn`, `error` |
| `logging.format` | string | `json` | `json`, `text` |
| `metrics.enabled` | boolean | `true` | |
| `metrics.legacyNames` | boolean | `false` | |
| `metrics.perFlagLabels` | boolean | `false` | counts each flag of a bulk answer on `semaphore_all_flags_evaluations_with_flag_total{flag_name}`. `semaphore_flag_evaluations_total{flag_name}` (single evaluations) has the label whatever this says. A flag that no flag set holds any more loses its series at the reload that removes it (a flag that stays in another flag set keeps it); a single evaluation of a name that no flag set holds is counted on `semaphore_flag_evaluations_total` as `flag_name="FLAG_NOT_FOUND"` (one series, never one per unknown name) |
| `metrics.perSegmentLabels` | boolean | `false` | adds the `semaphore_segment_named_*` series labelled by segment name, see [Metrics](probes.md#metrics) |
| `metrics.maxSegmentLabels` | integer | `100` | at least 1, and only with `perSegmentLabels: true` (an error otherwise); 0 or unset is the default; the names beyond it are counted under `segment="other"` |
| `tracing.otlpEndpoint` | string | none | left out: `OTEL_EXPORTER_OTLP_ENDPOINT`. `host:port`, or an `http`/`https` URL, without credentials |
| `tracing.serviceName` | string | none | left out: `OTEL_SERVICE_NAME`, then `service.name` of `OTEL_RESOURCE_ATTRIBUTES`, then `semaphore` |
| `tracing.sampler` | string | none | left out: `OTEL_TRACES_SAMPLER`, then `parentbased_always_on`. One of `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio` |
| `tracing.skipPaths` | list of string | none | request paths that start no trace, on both listeners: an exact path (`/` matches only `/`) or a prefix when the entry ends in `*` (`/internal/*`); each entry starts with `/`; access logs and request metrics are not affected, and the list wins over `trustedCaller` |
| `tracing.trustedCaller` | boolean | `false` | `true` only when a gateway or mesh that you control sets the trace headers and `X-Forwarded-For` and the relay is reachable through it only: the spans then join the caller's trace (`traceparent` is the parent, `tracestate` and `baggage` are taken) and the client address is the right-most `X-Forwarded-For` entry. Off: the `traceparent` of a request is a span link of a new trace, `tracestate` and `baggage` are dropped, and the client address is the connection peer |
| `tracing.spanAttributes.requestHeaders` | list of string | none | request header names; each goes on the evaluation spans as `http.request.header.<lowercase name>`. These headers are refused at load, as are the names of `refusedHeaders`: `authorization`, `cookie`, `proxy-authorization`, `set-cookie`, `x-access-token`, `x-amz-security-token`, `x-amzn-oidc-data`, `x-api-key`, `x-auth-token`, `x-csrf-token`, `x-forwarded-authorization`, `x-goog-iam-authorization-token`, `x-jwt-assertion`, `x-original-authorization`, `x-vault-token`, `x-xsrf-token` |
| `tracing.spanAttributes.flagMetadata` | list of string | none | flag metadata keys; each goes on the span of a single flag evaluation as `flagEvaluation.metadata.<key>`. A flag can add to both lists with its own `spanAttributes` |
| `tracing.spanAttributes.refusedHeaders` | list of string | none | header names (any case) that the relay refuses in addition to the built-in list above: neither `requestHeaders` (a name in both lists is a start-up error) nor the `spanAttributes` of a flag may ask for them; a flag that does is rejected, the others are served. Read when the relay starts |

A key set here wins over its `OTEL_*` variable (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`, `OTEL_TRACES_SAMPLER`); a key left out lets the variable apply, and the standard variables alone switch OpenTelemetry on, see [observability](observability.md#tracing). Only an endpoint or an exporter setting (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`) switches a signal on: a service name or a sampler alone, from the file or from a variable, leaves OpenTelemetry off; the ratio of the `traceidratio` samplers comes from `OTEL_TRACES_SAMPLER_ARG`.

### `evaluation`

| Key | Type | Default | Allowed |
|---|---|---|---|
| `contextEnrichment` | map | none | strings, integers, finite numbers, booleans, lists and mappings with string keys (no timestamps, binary or infinity: quote the text); merged into the context of every evaluation, and it wins over a request attribute of the same name, as in the old relay configuration |
| `environment` | string | none | added to the enrichment under the key `env` |
| `disableSemaphoreMetadata` | boolean | `false` | keeps `semaphore_cacheable` out of the OFREP metadata; `gofeatureflag_cacheable` is always sent |

A change of `evaluation` needs a restart (it is listed in `pendingRestart` after a reload).

### `auth`

| Key | Type | Default | Allowed |
|---|---|---|---|
| `adminKeys` | list | empty | plain strings or `{fromEnv: NAME}` / `{fromEnvB64: NAME}` / `{fromFile: PATH}` |
| `adminKeys[].fromEnv` | string | | name of the environment variable that holds the key; one of `fromEnv`, `fromEnvB64`, `fromFile` per item |
| `adminKeys[].fromEnvB64` | string | | name of the environment variable that holds the key base64-encoded; the relay decodes it |
| `adminKeys[].fromFile` | string | | path of the file that holds the key, trailing newline removed |

Public flags are not a bootstrap setting: see [Public flags](#public-flags).

### Public flags

A flag set file with **`public: true`** (and no `apiKeys`) is public: a request without a key is served by the public flags: the evaluation, the bulk evaluation, OFREP, the flag change and the streams, everything a key of a flag set can do, and never the admin endpoints. Like the other flag sets, it changes when its file changes: no `SIGHUP`, no restart. A flag set file without `apiKeys` and without `public: true` is refused. The `flags` section of the bootstrap file stays public when it omits `apiKeys`.

- Several public flag sets form **one public namespace**. A flag key that two of them define is an error: the file that comes first (the earlier source, then the smaller object key) has it, the other file is invalid (see [flag sets from your buckets](../relay-proxy/flag-sources.md#what-happens-on-an-error)).
- A request **with** a key behaves as before: a wrong key is `401`, it never falls back to the public flags.
- When no flag set file is public, a request without a key is refused (`401`). When the last public flag set gets API keys or is removed, the open streams of the clients without a key are closed (they reconnect and are refused).
- **What a caller without a key can do:** it is a caller of the public flags only. It evaluates them (single, bulk,
  OFREP), reads the OpenFeature manifest, follows their changes on the streams that are on and, with
  `server.inProcessEvaluation: true`, uses the `/v1` routes: it evaluates, reads their configuration and change hashes,
  and sends evaluation events for them. It sees nothing of the flags of a flag set with a key: they answer as flags that do not
  exist, and an evaluation event for any other flag key is dropped and counted (`semaphore_events_dropped_total` with
  `reason="not_public"`), with the same answer as for any other batch. The admin endpoints need an admin key.
- **Tracking events without a key:** a caller without a key can send tracking events to `POST /v1/data/collector` (with `server.inProcessEvaluation: true`), as it can send evaluation events (a request without a key is refused when no flag set is public).
  - They have no flag key, so nothing is dropped for them, and they go to the exporters of event type `tracking`.
  - Example: `{"events":[{"kind":"tracking","key":"checkout","userKey":"u1","creationDate":1700000000,"evaluationContext":{},"trackingEventDetails":{}}]}` without an API key is counted in `ingestedContentCount`.
  - Security: with a public flag set, anyone who can reach the relay can write tracking events to the tracking exporters.
    Tracking events share the queue with evaluation events: a full queue drops both, and a dropped event is not counted
    in `ingestedContentCount`. A request is bounded by `server.collector.maxBodySize` (default `16MiB`, a larger body
    gets a `413`), by `server.collector.maxEvents` (default `20000` events, more gets a `413`) and by the read timeout
    of the server.
- `/info` shows the status of the namespace: `"public": {"present": true, "flags": 12, "sets": ["pricing", "web"]}`.

### `flags`

The plain form: one flag set named `default`, made of flag files in your buckets, with no flag set file. It is the
simplest way to run the relay, and works like GO Feature Flag without `flagsets`: with no `apiKeys` the flag set is
public. For several flag sets, or API keys for each team, use [flag set files](../relay-proxy/flag-sources.md).

```yaml
flags:
  sources:
    - {connection: team-a, prefix: flags/}
    - {connection: team-a, key: shared/flags.yaml}
  segments:
    - {connection: team-a, key: segments/eu.yaml}
  apiKeys: [key-1]
```

| Key | Type | Default | Allowed |
|---|---|---|---|
| `sources[].connection` | string | required | name of a connection of type `s3`, `file`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `redis`, `mongodb`, `postgresql`, `dynamodb`, `http`, `github`, `gitlab` or `bitbucket` |
| `sources[].key` | string | none | one object; exactly one of `key` and `prefix`; `<collection>.json` for `mongodb`, `<table>.json` for `postgresql`, `<file>.json` for `dynamodb` |
| `sources[].prefix` | string | none | every `.yaml`, `.yml`, `.json` or `.toml` object below it, in key order; not for `http`, `github`, `gitlab`, `bitbucket`, `kubernetesConfigMap`, `mongodb`, `postgresql` or `dynamodb`, they cannot be listed. On `redis` it lists the keys that start with it, see [Redis](../integrations/retrievers/redis.md) |
| `segments[].connection` | string | required | as for `sources[]`; the entries name segments files |
| `segments[].key` | string | none | one object; exactly one of `key` and `prefix` |
| `segments[].prefix` | string | none | every segments object below it, in key order |
| `apiKeys` | list of strings | none (public flag set) | plain strings, not empty, each once |

- A later flag file wins on a duplicate flag key, as in a flag set file.
- The flag set is built by the same code as a flag set file: the relay lists and reads the flag files at each look, a
  change, an added file and a removed file apply live, and the last good version stays when a file breaks.
- A flag set file may not be named `default`, and a flag set file that claims an API key of this flag set is the invalid
  one. `/info` shows the flag set, and names the bootstrap file as its source.
- `flags` reloads live (`SIGHUP`); a new connection needs a restart. The settings of the look (`pollInterval`, `jitter`,
  `maxObjects`, `eventAccelerator`) are the ones of [`flagSets`](#flagsets).

### `flagSets`

The relay finds flag set files in your buckets and serves them. See [flag sets from your buckets](../relay-proxy/flag-sources.md)
for the files.

```yaml
flagSets:
  pollInterval: 30s
  sources:
    - {connection: team-a, prefix: flagsets/}
    - {connection: team-b}
```

| Key | Type | Default | Allowed |
|---|---|---|---|
| `sources[].connection` | string | required | name of a connection of type `s3`, `file`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `redis`, `http`, `github`, `gitlab` or `bitbucket` |
| `sources[].prefix` | string | whole connection | a key prefix without a leading slash and without `..`; a trailing slash is added; not for `http`, `github`, `gitlab`, `bitbucket` or `kubernetesConfigMap` (a `redis` connection takes `prefix` or `key`) |
| `sources[].key` | string | none | `http`, `github`, `gitlab`, `bitbucket` and `kubernetesConfigMap`, and required there; a `redis` connection takes it instead of a `prefix` (see [Redis](../integrations/retrievers/redis.md)): the path of one flag set file (`.yaml`, `.yml` or `.json`) below the `url`, or in the repository, or the data key of the ConfigMap (no `..` in it), see [HTTP server](../integrations/retrievers/http.md), [GitHub](../integrations/retrievers/github.md), [GitLab](../integrations/retrievers/gitlab.md), [Bitbucket](../integrations/retrievers/bitbucket.md) and [Kubernetes ConfigMap](../integrations/retrievers/kubernetes-configmap.md) |
| `pollInterval` | duration | `60s` | at least `1s` |
| `jitter` | number | `0.1` | 0 up to, not including, 1 |
| `maxObjects` | integer | `20000` | 1 or more; the budget of **each source** in a look (flag set files, flag files and segments files, with 1 GiB of bytes). A source over it is left as it is and the other sources go on |
| `eventAccelerator.connection` | string | none (off) | name of an `sqs` connection that sets `queueUrl`; see [Event accelerator](event-accelerator.md) |
| `eventAccelerator.minInterval` | duration | `10s` | `1s` to `1h` |

- `flagSets.sources` reloads live (`SIGHUP`). A source that names a connection the running relay does not have is
  refused as a whole and logged: a new connection needs a restart.
- **The order of `flagSets.sources` is a precedence.** When files claim the same flag set name, API key or public flag
  key, the file of the source listed first wins (then the smaller object key) and the other is invalid. The `flags` section comes
  before every source. A team's source can never take or block a claim of a source listed before it; list the sources
  in order of trust, or give the teams distinct names and keys. See
  [Two files claim the same name or key](../relay-proxy/flag-sources.md#two-files-claim-the-same-name-or-key).
- A file found under two sources that overlap belongs to the source listed first.
- The other keys of `flagSets` need a restart.

### `startTimeout`

One top-level duration, `60s` by default, positive (zero and negative are refused). It bounds the time that **the relay
waits to become ready** (`/readyz`): every flag source has to be read once, and the first dial of a segment store has to
end. A flag source that was never read when it passes ends the start: the relay logs the cause at `ERROR` and exits with
status 1. It is one deadline, not a time for each: a plain value that each of them applies to its first request, kept by
nothing after the start.

**A first load that takes longer than `startTimeout` makes the relay exit.** The first read of a source that is still
running at the deadline is cut, and the source counts as never read. For a very large first load (many flag set files, a
slow store) raise `startTimeout`.

- **When it starts.** It is computed when the relay is built (`relaycore.New`), after the bootstrap file was read and
  validated, and just before the sources are started. The time that the process spent before that (loading the file,
  reading secrets) is not counted: set startup probes against `startTimeout` plus that time.
- **Read once is read for good.** A source counts as read once anything of it was read (a listing with no object, the
  definition of a flag set, one object) or the cache directory restored its flag sets. It never goes back to unread, and
  only a source that was never read can fail the start.
- **Serving and readiness are separate.** A flag set is served as soon as its own source has loaded, while another source
  is still loading. The deadline decides only when `/readyz` stops waiting.
- **A failed first read is tried again while the time runs.** This holds for a source, or the `flags` section, whose
  flags could not be read:
  - The relay tries again after 1s, then 2s, 4s and so on, up to 30s.
  - Near the deadline it waits at most half of the time left (at least 1s).
  - It does not wait longer than it would without this rule, unless the store asks for that.
  - A store that throttles and asks for no wait is tried again on the same schedule.
  - After the deadline the usual polling schedule applies.
- **A wait that a store asks for is always kept**, at start and afterwards: the next look at the store is never earlier.
  - The wait has no upper limit: a store that asks for 20 minutes, or a day, gets it.
  - `http`, `s3`, GitHub, GitLab, Bitbucket, Google Cloud Storage, Azure and ConfigMap stores can ask (`Retry-After`).
  - The relay waits longer than its usual backoff when asked, even when it misses `startTimeout`.
    The start then fails at `startTimeout` only for a source that was never read: nothing of it was read and the cache
    directory restored nothing of it. A `WARN` line names the source and the time (UTC) the wait ends.
  - A change notification or a refresh request does not cut that wait short: it takes effect when the wait ends.
  - A refresh request does not wait either: it answers at once that the source is waiting, and until when.

A key `flagSets.startTimeout` is refused with an error that names `startTimeout`.

- Every flag set is served as soon as its own source has loaded, before the deadline.
- When the deadline passes, a request of a source that has not finished is cancelled and the source reports an error
  (a problem in `incompleteSources` of `/info`, with the connection name and no secret). A source that was never read
  ends the start: one `ERROR` line names every such source with its cause (no secret), and the process exits with
  status 1. When every source was read, or restored from the cache directory, the relay is ready (`/readyz` `200`, state
  `degraded` for a source that is not confirmed) and does not exit. See
  [A source that never completes](../relay-proxy/flag-sources.md#a-source-that-never-completes).
- The deadline binds the first request of each source and the first dial of each segment store. A first request or dial
  that starts after the deadline (a source added by a reload later, a segment store first needed by a generation that was
  built late) is not cut by it: it has only its own request or `timeouts.connect` timeout, and `/readyz` does not wait for
  it. A source added by a reload never ends the start of a relay that is ready: if its first read fails, the relay stays
  ready and the source shows as a problem in `/info`. A later poll, of a slow source or any other, keeps its own
  timeouts and is never cut by it, and a restored copy in the cache directory keeps serving during an outage. `/info`
  shows `startTimedOut: true` for the rest of the process once the deadline cut or ended the wait.
- A segment store whose first dial is not finished at the deadline is a store that is down: its segments answer by their
  failure policy, and it is dialled again, bound only by its `timeouts.connect`. `/readyz` does not wait for a first dial
  past the deadline: the dial goes on in the background and the store shows its state in `/info`.
- Needs a restart.

```yaml
startTimeout: 30s
```

### `cacheDir`

The optional [cache directory](../relay-proxy/flag-sources.md#cache-directory), a top-level key (it was `controlPlane.cacheDir`: the old
key is refused with an error that names `cacheDir`).

- The relay is stateless: without `cacheDir` it writes nothing to disk and keeps everything in memory.
- With it, a restarted relay serves the last good flags while the bucket is down. Use an `emptyDir` on Kubernetes.
- The directory holds the API keys of the flag set files in clear (files `0600`, directory `0700`): treat it as a
  secret, see [security](../relay-proxy/security.md#cache-directory).
- It is only a cache: an empty, old or damaged directory never changes what is served while the bucket is reachable.
- A failed write is logged and counted in `semaphore_flagsource_state_saves_total` with `result="error"`; the relay
  goes on serving. The reason is `config.state.lastSaveError` in `/info`.

### `connections.<name>`

Every connection has a `type`. A flag set source uses an `s3`, `file`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `redis`, `valkey`, `http`, `github`, `gitlab` or `bitbucket` connection; a flag file (the `flags` section, or a flag file of a flag set file) can also use a `mongodb`, `postgresql` or `dynamodb` connection; the other types serve exporters and segment stores (`redis`, `valkey` and `mongodb` serve dynamic segments). The types `s3`, `kinesis`, `sqs`, `redshift`, `file`, `http`, `github`, `gitlab`, `bitbucket`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `dynamodb`, `redis` and `valkey` are accepted. Types that are planned
but not built yet (`webhook`, `kafka`, `mysql`,
`pubsub`, `bigquery`) fail with `type not supported yet`; any other value is an unknown type.

Every type takes `type`. Settings shared by the AWS types (`s3`, `kinesis`, `sqs`, `redshift`, `dynamodb`):

| Key | Type | Default | Allowed |
|---|---|---|---|
| `type` | string | required | `s3`, `kinesis`, `sqs`, `redshift`, `file`, `http`, `github`, `gitlab`, `bitbucket`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `dynamodb`, `redis`, `valkey` |
| `startup` | string | `skip` | `skip`, `wait`; `skip` does not wait (the connection check still runs and logs its line); `wait` is for `valkey` and `redis` only: `/readyz`, `/livez` and `/startupz` answer 503 until the check passed (a failure that waiting can cure is tried again; a refused login, a failed TLS verification or a command that the ACL forbids ends the start at once), and the relay exits with status 1 when it did not pass inside `startTimeout` (`fail` is gone: use `wait`), see [probes](probes.md#readiness-rules) |
| `endpoint` | string | none (the SDK endpoint) | an `http` or `https` URL without credentials, for emulators |
| `region` | string | required for `s3` and `dynamodb` | non-blank; never read from the environment or the shared config files |
| `caBundleFile` | string | none (the system roots) | a PEM file of certificate authorities trusted in addition, for TLS emulators and private stores |
| `credentials.type` | string | `chain` | `chain`, `static`, `assumeRole`, `webIdentity` |
| `credentials.accessKeyId` | secret | | `static` only, required |
| `credentials.secretAccessKey` | secret | | `static` only, required |
| `credentials.sessionToken` | secret | | `static` only |
| `credentials.roleArn` | string | | `assumeRole` and `webIdentity`, required |
| `credentials.sessionName` | string | | `assumeRole` and `webIdentity` |
| `credentials.externalId` | secret | | `assumeRole` only |
| `credentials.tokenFile` | string | | `webIdentity` only, required |
| `timeouts.connect` | duration | `10s` | positive |
| `timeouts.request` | duration | `30s` | positive |
| `retry.maxAttempts` | integer | `3` | 1 to 20 |
| `retry.maxBackoff` | duration | `20s` | positive |
| `client` | map | none | more options of the AWS client (`retryMode`, `useDualStackEndpoint`, `useFIPSEndpoint`, `http`, ...); strict and bounded, see [client settings](connection-client-settings.md) |

The `http`, `github`, `gitlab`, `bitbucket`, `googleStorage`, `azureBlobStorage`, `postgresql` and `mongodb` types take a `client` map too, for the options of their HTTP transport or connection pool that they have no key of their own for: see [client settings](connection-client-settings.md).

Extra keys per type:

| Type | Key | Type | Default | Allowed |
|---|---|---|---|---|
| `s3` | `bucket` | string | none | required when the connection is a flag set source |
| `s3` | `pathStyle` | boolean | `false` | |
| `s3` | `requestChecksumCalculation` | string | `whenSupported` | `whenSupported`, `whenRequired` |
| `s3` | `responseChecksumValidation` | string | `whenSupported` | `whenSupported`, `whenRequired` |
| `file` | `path` | string | required | a directory; object keys are read below it, and no key can leave it |
| any object store | `maxRequestsPerSecond` | integer | none | 0 or more; caps the requests through the connection (listings and reads), a request over it is refused and is retried at the next poll; shared by everything on the connection; a change needs a restart. S3 supports at least 3,500 PUT/COPY/POST/DELETE and 5,500 GET/HEAD requests per second per partitioned prefix. See [request limit](../relay-proxy/flag-sources.md#request-limit) |
| `http` | `url` | string | required | the base URL; `https`, or `http` for a loopback host or with `allowCleartext`; no credentials, query or fragment; a key is read at `<url>/<key>`, see [HTTP server](../integrations/retrievers/http.md) |
| `http` | `allowCleartext` | boolean | `false` | lets `url` be `http://` for a host that is not a loopback address |
| `http` | `headers` | map of secret | none | headers sent with every request; each value is `fromEnv` or `fromFile`; names the store sets itself are refused |
| `http` | `tls.caBundleFile` | string | none (the system roots) | a PEM file of certificate authorities trusted in addition |
| `http` | `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `http` | `timeouts.connect` | duration | `10s` | positive, at most `10m` and at most `timeouts.request` |
| `http` | `timeouts.responseHeader` | duration | `20s` | positive, at most `10m` and at most `timeouts.request` |
| `http` | `timeouts.request` | duration | `30s` | positive, at most `10m`; bounds one read, body included |
| `http` | `maxRedirects` | integer | `3` | 0 to 10; the same origin only (scheme, host and port), plus `http` on port 80 to `https` on port 443; never to a lower scheme |
| `github` | `repositorySlug` | string | required | `owner/repo`, see [GitHub](../integrations/retrievers/github.md) |
| `github` | `branch` | string | `main` | the branch, tag or commit that is read |
| `github` | `githubToken` | secret | none (public repositories only) | `fromEnv` or `fromFile`; a fine-grained token with read access to Contents is enough |
| `github` | `appId`, `installationId` | integer | none | GitHub App authentication, instead of `githubToken`: all three App settings or none, see [GitHub App authentication](../integrations/retrievers/github.md#github-app-authentication) |
| `github` | `appPrivateKey` | secret | none | the PEM private key of the App, `fromEnv` or `fromFile`; the relay exchanges a signed JWT for an installation token and renews it in memory |
| `github` | `endpoint` | string | `https://api.github.com` | the API address of GitHub Enterprise Server, `https://host/api/v3`; `https`, or `http` for a loopback host; no credentials, query or fragment |
| `github` | `tls.caBundleFile`, `tls.minVersion` | string | system roots, `1.2` | as for `http` |
| `github` | `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | duration | `10s`, `20s`, `30s` | as for `http` |
| `gitlab` | `repositorySlug` | string | required | `group/project`, nested groups allowed (`group/subgroup/project`), see [GitLab](../integrations/retrievers/gitlab.md) |
| `gitlab` | `branch` | string | `main` | the branch, tag or commit that is read |
| `gitlab` | `gitlabToken` | secret | none (public projects only) | `fromEnv` or `fromFile`; a token with the `read_repository` scope is enough |
| `gitlab` | `endpoint` | string | `https://gitlab.com` | the address of a self-managed GitLab, `https://host` or `https://host/gitlab` (no `/api/v4`); `https`, or `http` for a loopback host; no credentials, query or fragment |
| `gitlab` | `tls.caBundleFile`, `tls.minVersion` | string | system roots, `1.2` | as for `http` |
| `gitlab` | `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | duration | `10s`, `20s`, `30s` | as for `http` |
| `bitbucket` | `repositorySlug` | string | required | `workspace/repo`, see [Bitbucket](../integrations/retrievers/bitbucket.md) |
| `bitbucket` | `branch` | string | `main` | the branch, tag or commit that is read |
| `bitbucket` | `bitbucketToken` | secret | none (public repositories only) | `fromEnv` or `fromFile`; a repository or workspace access token with read access, sent as a Bearer token |
| `bitbucket` | `endpoint` | string | `https://api.bitbucket.org` | the address of the API, without `/2.0`; `https`, or `http` for a loopback host; no credentials, query or fragment |
| `bitbucket` | `tls.caBundleFile`, `tls.minVersion` | string | system roots, `1.2` | as for `http` |
| `bitbucket` | `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | duration | `10s`, `20s`, `30s` | as for `http` |
| `kubernetesConfigMap` | `namespace` | string | required | the namespace of the ConfigMap, see [Kubernetes ConfigMap](../integrations/retrievers/kubernetes-configmap.md) |
| `kubernetesConfigMap` | `configMap` | string | required | the name of the ConfigMap: its data keys are the keys of the connection |
| `kubernetesConfigMap` | `endpoint` | string | none (the service account of the pod) | the address of the API server; `https`, or `http` for a loopback host; no credentials, query or fragment |
| `kubernetesConfigMap` | `tokenFile` | string | none | with `endpoint` only: a file with the bearer token, read at every request |
| `kubernetesConfigMap` | `kubeconfig` | string | none | the path of a kubeconfig file, for a relay outside the cluster; only this file is read (never `KUBECONFIG` or `~/.kube/config`); not with `endpoint`, `tokenFile` or `tls.caBundleFile`, see [Kubernetes ConfigMap](../integrations/retrievers/kubernetes-configmap.md#a-kubeconfig-file) |
| `kubernetesConfigMap` | `context` | string | the `current-context` of the file | with `kubeconfig` only: the context to use |
| `kubernetesConfigMap` | `watch` | boolean | `true` | a watch on the ConfigMap, so that a change is read at once instead of at the next poll; needs the verb `watch`; the poll goes on either way, see [The watch](../integrations/retrievers/kubernetes-configmap.md#the-watch) |
| `kubernetesConfigMap` | `tls.caBundleFile`, `tls.minVersion` | string | the CA of the service account, `1.2` | the bundle only with `endpoint`; it replaces the system roots |
| `kubernetesConfigMap` | `timeouts.request` | duration | `30s` | the longest one read may take, at most `10m` |
| `redis` | `flagFiles[].key` | string | none | a flag source of the layout of GO Feature Flag: the name of the flag file, a clean relative key that ends in `.json`; it is no key of the server, see [Redis](../integrations/retrievers/redis.md) |
| `redis` | `flagFiles[].prefix` | string | none (every key) | the prefix of the keys that hold one flag each; the flag name is the key without it |
| `mongodb` | `uri` | secret | required | `fromEnv` or `fromFile`; the connection string with the user and the password, see [MongoDB](../integrations/retrievers/mongodb.md) |
| `dynamodb` | `table` | string | `semaphore_flags` | the table that holds the flag files; a flag file is the key of a flag source, `<file>.json` |
| `dynamodb` | `consistentRead` | boolean | `false` | strongly consistent reads of the dynamic segments in the table: twice the read units, never older than the last write |
| `dynamodb` | `lookupTimeout` | duration | `100ms` | bounds the requests of the lookups of one evaluation to the dynamic segments; the metadata, version and snapshot reads use `timeouts.request` |
| `dynamodb` | `daxEndpoint` | string | none | the DAX cluster endpoint (`dax://host:port`, `daxs://host:port` for TLS, or `host:port`): member lookups of the dynamic segments are served by its item cache; flags and every other read stay on DynamoDB; not with `consistentRead` |
| `dynamodb` | `daxItemTtl` | duration | `5m` | with `daxEndpoint` only: must equal the item TTL of the cluster, from `1s` to `24h`; a segment that changed is read from the table for `max(daxItemTtl, metadata interval)` plus one metadata interval and 5 seconds |
| `mongodb` | `database` | string | required | the database that holds the collections; a collection is the key of a flag source, `<collection>.json` |
| `mongodb` | `tls.caBundleFile`, `tls.minVersion` | string | none, `1.2` | the bundle replaces the system roots and turns TLS on; the version applies when TLS is on |
| `mongodb` | `tls.insecureSkipVerify` | boolean | `false` | `true` turns the check of the server certificate off; the connection must use TLS, see [Connection settings](../integrations/retrievers/mongodb.md#connection-settings) |
| `mongodb` | `lookupTimeout` | duration | `100ms` | for segments: how long a segment call waits for the first connection; it bounds no read (snapshot reads use `timeouts.request`) |
| `mongodb` | `timeouts.request` | duration | `30s` | the longest one read may take, at most `10m` |
| `mongodb` | `watch` | boolean | `true` | a change stream on the database, so that a change is read at once instead of at the next poll; needs a replica set (or Atlas) and the privilege `changeStream`; the poll goes on either way, see [The watch](../integrations/retrievers/mongodb.md#the-watch) |
| `postgresql` | `uri` | secret | required | `fromEnv` or `fromFile`; the connection string with the user and the password, see [PostgreSQL](../integrations/retrievers/postgresql.md) |
| `postgresql` | `columns.flagName`, `columns.config`, `columns.flagset` | string | `flag_name`, `config`, `flagset` | the names of the columns |
| `postgresql` | `tls.caBundleFile`, `tls.minVersion` | string | none, `1.2` | the bundle replaces the system roots, turns TLS on and checks the name of the server; the version applies when TLS is on |
| `postgresql` | `timeouts.request` | duration | `30s` | the longest one read may take, at most `10m` |
| `googleStorage` | `bucket` | string | required | non-blank; a key is read at `<prefix>/<key>`, see [Google Cloud Storage](../integrations/retrievers/google-cloud-storage.md) |
| `googleStorage` | `prefix` | string | none | a clean relative path put before every key |
| `googleStorage` | `endpoint` | string | none (Google Cloud Storage) | the JSON API address of an emulator; `https`, or `http` for a loopback host; no credentials, query or fragment |
| `googleStorage` | `credentialsJson` | secret | none (ambient credentials) | `fromEnv` or `fromFile`: the key file of a service account; a set value that is empty is refused |
| `googleStorage` | `timeouts.request` | duration | `30s` | positive, at most `10m`; bounds one read, body included |
| `azureBlobStorage` | `accountName` | string | required | non-blank; builds the default endpoint |
| `azureBlobStorage` | `container` | string | required | letters, digits or hyphens (not starting or ending with a hyphen), or reserved `$root`, `$web`, `$logs`; see [Azure Blob Storage](../integrations/retrievers/azure-blob-storage.md) |
| `azureBlobStorage` | `prefix` | string | none | a clean relative path put before every key |
| `azureBlobStorage` | `endpoint` | string | `https://<accountName>.blob.core.windows.net` | `https`, or `http` for a loopback host; no credentials, query or fragment |
| `azureBlobStorage` | `accountKey` | secret | none (ambient credentials) | `fromEnv` or `fromFile`: the shared key of the account; a set value that is empty is refused |
| `azureBlobStorage` | `timeouts.request` | duration | `30s` | positive, at most `10m`; bounds one read, body included |
| `googleStorage` | | `bucket` | `googleCredentials` (secret), `path`, `filename`, `csvTemplate`, `format`, `parquetCompressionCodec` |
| `azureBlobStorage` | | `container`, `accountName` | `accountKey` (secret), `path`, `filename`, `csvTemplate`, `format`, `parquetCompressionCodec` |
| `kinesis` | `stream` | string | none | |
| `sqs` | `queueUrl` | string | none | an `http` or `https` URL without credentials |

Settings of the store types `redis` and `valkey` (stores of [dynamic segments](../configure-flags/segments-dynamic.md); see the pages of the [redis](../configure-flags/segments-dynamic.md) and [valkey](../configure-flags/segments-dynamic.md) providers for what they do):

| Type | Key | Type | Default | Allowed |
|---|---|---|---|---|
| both | `addresses` | list of strings | required unless `sentinel` | `host:port` (IPv6 in brackets), no credentials, no white space, no duplicate; at least one; not with `sentinel` |
| both | `sentinel.masterName` | string | required with `sentinel` | the name the sentinels monitor the master by; no white space |
| both | `sentinel.addresses` | list of strings | required with `sentinel` | the sentinels, `host:port` as for `addresses`; at least one, three or more advised; the master is found through them |
| both | `sentinel.username`, `sentinel.password` | string, secret | none | the login of the sentinels, apart from the `username` and `password` of the master; the password is a secret reference (`fromEnv` or `fromFile`), never inline. See [Sentinel](../integrations/retrievers/redis.md#redis-sentinel-and-valkey-sentinel) |
| both | `username` | string | none | |
| both | `password` | secret | none | `fromEnv` or `fromFile` (an inline value is refused unless inline secrets are allowed) |
| both | `tls.enable` | boolean | `false` | |
| both | `tls.caBundleFile` | string | none (the system roots) | a PEM file; needs `tls.enable: true` |
| both | `tls.serverName` | string | none | needs `tls.enable: true` |
| both | `keyPrefix` | string | `semaphore:segment:` | no white space |
| both | `lookupTimeout` | duration | `100ms` | positive; bounds one lookup call |
| both | `retry.attempts` | integer | `3` | 0 to 10; flag source only (the segments ignore it): how many times a batch of keys is read again, after the first try (not counting it, unlike `maxAttempts` of the AWS connections), when a value grew while it was read; `0` reads once. Written without a `retry` block the default holds too |
| both | `retry.backoff` | duration | none | positive, at most `10s`; flag source only: the pause between two tries of a batch; it ends at once when the pass is cancelled or runs out of time |
| `redis` | `cluster` | boolean | `false` | not with `sentinel`; a single address that is a cluster endpoint; several addresses are a cluster already |
| both | `db` | integer | `0` | 0 or more; not with several addresses (a cluster); a single address that is a cluster fails at the first connection, so use `cluster: true` (`redis`) or leave `db` unset |
| `redis` | `timeouts.connect` | duration | go-redis default (`5s`) | `1s` or more; the dial of one connection (TCP and the TLS handshake); one dial attempt (connect, TLS, authentication and the probe `PING`) must end within `timeouts.connect` plus `timeouts.read`, or it counts as failed and is tried again; a file with a smaller value that was accepted before is refused now: raise it to `1s` or remove it |
| `redis` | `timeouts.read`, `timeouts.write` | duration | go-redis defaults (`5s`, and the write timeout follows the read timeout) | `1s` or more; the read and write timeout of a socket operation. They bound the handshake that opens a connection (`HELLO` and the commands after it), not only the lookups, which is why they are never below `1s`: a value that is too small fails the handshake on a link with ordinary latency; a file with a smaller value that was accepted before is refused now: raise it to `1s` or remove it |
| `redis` | `maxRetries` | integer | go-redis default | -1 or more (-1 turns the retries off) |
| `redis` | `poolSize` | integer | go-redis default | 1 or more |
| both | `client` | map | none | any other option of the client library, by its Go field name or in lowerCamel form (`maxFlushDelay`); strict, typed and bounded; a key that has a setting of its own above, every credential, and every key that changes where or how the connection connects, the topology or which node answers reads are refused (see [client settings](../integrations/retrievers/redis.md#client-settings-of-a-connection)) |
| `redis` | `atomic` | boolean | `true` (unset) | `EXISTS` and `SMISMEMBER` of a set in one `MULTI`/`EXEC`; only with `missingKey: unknown`; `false` sends them as two commands in one pipeline (see [Redis](../configure-flags/segments-dynamic.md#atomic-existence-check)) |
| `redis` | `script` | boolean | `false` | makes the atomic check one Lua script for each set segment instead of `MULTI`/`EXEC`; no effect with `atomic: false` or with `missingKey: notMember`; before the `MULTI`/`EXEC` check, `atomic: true` meant this script |
| `valkey` | `pipelining` | string | `auto` | `always`, `auto`; `auto` is the valkey-go default (a call that is alone on a connection is sent and read directly, the background pipeline starts under concurrent load); `always` reads in the background even for a lone call |
| `valkey` | `blockingPipeline` | integer | `0` (never) | 0 or more |
| `valkey` | `retry` | object | absent | a block that is present (even `retry: {}`) lets valkey-go send a read again after a network error, for every use of the connection (flag source, segments, exporters); absent means no network retry (so does `retry:` with no value). valkey-go takes no count and no pause for that retry, so `retry.attempts` and `retry.backoff` above govern the flag source's re-read only. `attempts: 0` turns both off. `retry: true` and `retry: false` are refused: write a block, or leave it out for `false`. `redis` takes the same block for the re-read only; its client retries are `maxRetries` |
| `valkey` | `flagFiles[].key`, `flagFiles[].prefix`, `maxRequestsPerSecond` | | none | as for `redis`; for [flag sources](../integrations/retrievers/redis.md#valkey) only. A flag source reads through the client that the other settings of the connection make |
| `valkey` | `atomic` | boolean | `true` (unset) | all the lookups of a call in one `MULTI`/`EXEC` (needs `+multi +exec`); `false` sends them in one batch without it (see [Valkey](../configure-flags/segments-dynamic.md#atomic-existence-check)) |
| `valkey` | `forceSingleClient` | boolean | `false` | one address only, and not with `sentinel`; keeps valkey-go from probing for a cluster |
| `valkey` | `timeouts.connect` | duration | valkey-go default (`5s`) | positive; one dial attempt (connect, TLS, authentication and the handshake) must end within it, or it counts as failed and is tried again: a store that needs longer never connects until it is raised |
| `valkey` | `timeouts.io` | duration | ten `lookupTimeout`s, at least `1s` | `1s` to `1m` and `lookupTimeout` or more; the read and write timeout of a connection (`ConnWriteTimeout`); it bounds the handshake that opens the connection (together with `timeouts.connect`), not only the lookups, which is why it is never below `1s`: a file with a smaller value that was accepted before is refused now, raise it to `1s` or remove it; it also ends the wait behind a peer that stopped reading |

### `segments`

Process-level settings of the segment resolver (cache, breaker, timeouts). The segment definitions are not in this file: they are in the segments files that the flag set files name. A definition names one of the `redis` or `valkey` connections above.

The relay validates this section and serves the `lookup` mode with it (see [Segments - dynamic](../configure-flags/segments-dynamic.md#what-happens-when-the-store-is-down)). A change of this section needs a restart. `resolver.shutdownGrace` bounds the stop of a resolver at shutdown; a reload never stops the shared clients.

| Key | Type | Default | Allowed |
|---|---|---|---|
| `waitForStores` | boolean | `true` | `/readyz` waits for the first dial outcome (connected or failed) of every `redis` or `valkey` connection that the served generation uses, at most `timeouts.connect` of the connection (`timeouts.read` more for `redis`; see the connection settings above); `false` makes the relay ready as soon as a generation is applied (see [Probes](probes.md#readiness-rules)); with `server.inProcessEvaluation` on, `/readyz` still waits for the snapshot segments that the flags need inlined |
| `resolver.callTimeout` | duration | `2s` | positive; waiters and the overdue check allow `50ms` (`DefaultWaitGrace`) past this bound for a store returning at its deadline |
| `resolver.shutdownGrace` | duration | `5s` | positive |
| `resolver.maxOverdue` | integer | `8` | 1 or more |
| `resolver.maxIdBytes` | integer | `512` | 1 or more |
| `resolver.default.normalize` | string | `none` | `none`, `trimLower`; a `lookup` segment asks the store for the normalised id, a `snapshot` segment finds a member stored in the normalised form or exactly as the caller sends it |
| `lru.ttl` | duration | `30s` | a positive duration such as `30s`; how long a member is cached |
| `lru.negativeTtl` | duration | `5s` | a positive duration; how long a non-member is cached |
| `lru.maxEntries` | integer | `10000` | 1 or more |
| `lru.shards` | integer | `16` | 1 or more |
| `resolver.default.breaker.enabled` | boolean | `true` | turns the circuit breaker of the `lookup` segments on |
| `resolver.default.breaker.failures` | integer | `5` | 1 or more; failed calls in a row that open the breaker |
| `resolver.default.breaker.cooldown` | duration | `10s` | positive; how long it stays open before one probe. A segment writes its own `breaker` keys in its segments file |
| `resolver.default.concurrency.limit` | integer | `0` (no cap) | 0 or more; lookup calls that run at once on one segment connection, see [Limit on lookup calls](../configure-flags/segments-dynamic.md#limit-on-lookup-calls) |
| `lru` | object | | the settings that every lookup segment starts from (settings only: there is no switch here). A segment writes its own keys in its segments file and turns its cache off with `enabled: false` |

### `exporters.<name>`

`kind` is required. An exporter that needs an AWS service refers to a connection of the matching type with
`connection`. The relay builds and runs the exporters of this section: a kind that fails to build is reported by
`/readyz` and `/info`, and the other exporters keep running (see [Events and notifiers](../integrations/notifiers/README.md)).

Keys valid for every kind: `kind`, `meta`, `flushInterval`, `maxEventInMemory`, `eventType` and the pipeline settings
below. A `queueUrl` is an `http` or `https` URL without credentials.

| Key | Type | Default | Allowed |
|---|---|---|---|
| `kind` | string | required | `file`, `webhook`, `log`, `s3`, `kinesis`, `googleStorage`, `sqs`, `kafka`, `pubsub`, `bigquery`, `redshift`, `azureBlobStorage`, `opentelemetry`, `valkey` |
| `meta` | map of string | none | metadata added to every event of the exporter |
| `flushInterval` | duration | `60s` | `100ms` or more (a smaller value stops the start with an invalid value error at `exporters.<name>.flushInterval`); time between two flushes of the batch |
| `maxEventInMemory` | integer | `100000` | 1 or more; a batch is flushed when it holds that many events |
| `eventType` | string | `feature` | `feature` (the evaluation events), `tracking` (the events of the OpenFeature Tracking API) or `usage` (one count per used flag and window, see the exporter pages; every kind takes it except `opentelemetry`, which fails to build); any other value makes the exporter fail to build. An exporter gets the events of its own type only |
| `format` | string | `json` | `json`, `csv`, `parquet`; see below for the kinds that ignore it |
| `filename` | string | `flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}`; `flag-usage-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}` for an entry with `eventType: usage` | Go template of the object or file name. `{{ .Timestamp}}` is the milliseconds since the epoch followed by 12 random digits, so two exports in the same millisecond have about a one-in-a-trillion chance of getting the same name; a name without it is the same for every export (a JSON or CSV file is appended to, a Parquet file is overwritten, an object is replaced). For `file` exporters, the rendered name must stay inside `outputDir`: relative subdirectories must already exist; paths that clean outside `outputDir` (such as `../escape.json` or `sub/../../escape.json`), absolute paths, backslashes and NUL bytes are refused. The check is lexical on the name and does not prevent symlink traversal inside `outputDir`. |
| `csvTemplate` | string | feature: `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}`; tracking: `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}}` | Go template of a CSV row, for `format: csv`; it may read only the fields of the events of the exporter (`eventType`), otherwise the exporter fails to build |
| `parquetCompressionCodec` | string | `SNAPPY` | Parquet compression codec, for `format: parquet` |
| `path` | string | bucket root | directory inside the bucket or container (`s3`, `googleStorage`, `azureBlobStorage`) |
| `outputDir` | string | required for `file` | directory the files are written to |
| `logFormat` | string | feature: `[{{ .FormattedDate}}] user="{{ .UserKey}}", flag="{{ .Key}}", value="{{ .Value}}"`; tracking: `[{{ .FormattedDate}}] user="{{ .UserKey}}", event="{{ .Key}}"` | Go template of a log line (`log`); same rule as `csvTemplate` |
| `tracerName` | string | none | name of the tracer (`opentelemetry`) |
| `bucket` | string | required for `googleStorage` | name of the bucket |
| `container` | string | required for `azureBlobStorage` | name of the blob container (letters, digits or hyphens, not starting or ending with a hyphen, or reserved `$root`, `$web`, `$logs`) |
| `accountName` | string | required for `azureBlobStorage` | storage account name |
| `accountKey` | secret | none | storage account key (`azureBlobStorage`) |
| `googleCredentials` | secret | none | credentials JSON (`googleStorage`, `pubsub`, `bigquery`) |
| `connection` | string | required for `s3`, `kinesis`, `sqs`, `redshift` | name of a connection of the same type |
| `queueUrl` | string | the connection's | URL of the queue (`sqs`) |
| `streamName`, `streamArn` | string | the connection's `stream` | stream (`kinesis`); one of the two, or `stream` on the connection |
| `projectId` | string | required for `pubsub`, `bigquery` | Google Cloud project |
| `datasetId` | string | required for `bigquery` | dataset |
| `topic` | string | required for `pubsub` | topic |
| `tableName` | string | none | table (`bigquery`, `redshift`) |
| `autoMigrate` | boolean | `false` | create or migrate the table (`bigquery`, `redshift`) |
| `database` | string | required for `redshift` | database name |
| `clusterIdentifier`, `workgroupName` | string | none | `redshift`: exactly one of the two |
| `dbUser` | string | none | `redshift` database user; not with `workgroupName` or `secretArn` |
| `secretArn` | string | none | `redshift`: Secrets Manager secret of the credentials |
| `endpointUrl` | secret | required for `webhook` | URL the events are posted to |
| `secret` | secret | none | `webhook`: signing secret |
| `headers` | map of secret | none | `webhook`: extra request headers |
| `readConnection` | string | the `connection` | `valkey`, `redis`: a connection of the same type that the usage routes of the ops port read through (a read-only replica cluster); the exporter writes through `connection` |
| `keyPrefix` | string | `semaphore:usage` | `valkey`: start of every key; no `{` or `}` |
| `hourlyRetention` | duration | `168h` | `valkey`: how long after its end an hourly bucket lives |
| `dailyRetention` | duration | `720h` | `valkey`: how long after its end a daily bucket lives |
| `lastUsedRetention` | duration | `8760h` | `valkey`: how long the last use of a flag is kept after that use; `0` keeps it for ever |
| `hourlyBuckets`, `dailyBuckets` | boolean | `true` | `valkey`: `false` turns that kind of bucket off; not both |
| `rollUp` | boolean | `true` | `dynamodb`: `false` turns off the roll-up of closed usage buckets by this relay (see the DynamoDB exporter) |
| `kafka` | object | required for `kafka` | see [Kafka producer settings](#exporters-name-kafka) |

The pipeline settings of an exporter (see [Events and notifiers](../integrations/notifiers/README.md)):

| Key | Type | Default | Notes |
|---|---|---|---|
| `overflowPolicy` | string | `dropNewest` | `dropNewest`, `dropOldest`, `block`: what a full queue of the exporter does |
| `blockTimeout` | duration | `50ms` | at most `10s`; an event is never dropped for lack of room before this time has passed since it was offered (queue and event store together); on shutdown or reload the rest is offered once and counted |
| `maxBytes` | size | none | at most `1GiB`, for example `1MiB`; a batch is cut at that size, an event larger than it goes alone |
| `drainTimeout` | duration | `10s` | at most `10m`; the flush deadline when the exporter is removed, changed or the relay shuts down |
| `retry.maxAttempts` | integer | `5` | 1 to 20, the first attempt included; `1` means no retry |
| `retry.initialBackoff` | duration | `200ms` | at most `10m`; wait before the first retry; doubles up to `retry.maxBackoff`, with jitter |
| `retry.maxBackoff` | duration | `5s` | at most `10m`, and `retry.initialBackoff` or more (checked with the defaults applied) |
| `retry.maxElapsed` | duration | `30s` | at most `1h`; cap on the time (waits and attempts) of the retry of one flush |
| `retry.onExhausted` | string | `keep` | `keep`: the batch is handed back and sent again at the next flush, nothing is lost by an outage; `drop`: it is dropped and counted `retry_exhausted` |

| Kind | Connection type | Required | Other keys |
|---|---|---|---|
| `file` | | `outputDir` | `filename`, `csvTemplate`, `format`, `parquetCompressionCodec` |
| `webhook` | | `endpointUrl` (secret) | `secret` (secret), `headers` (map of secret) |
| `log` | | | `logFormat` |
| `s3` | `s3` with a `bucket` | `connection` | `path`, `filename`, `csvTemplate`, `format`, `parquetCompressionCodec` |
| `kinesis` | `kinesis` | `connection`, and a stream (`streamName`, `streamArn`, or `stream` on the connection) | `format` |
| `sqs` | `sqs` | `connection`, and a queue (`queueUrl` here or on the connection) | `format` (accepted and ignored) |
| `kafka` | | `kafka.topic`, `kafka.addresses` (each `host:port`, without credentials) | `format`, the producer settings of `kafka` (see [Kafka producer settings](#exporters-name-kafka)) |
| `pubsub` | | `projectId`, `topic` | `googleCredentials` (secret) |
| `bigquery` | | `projectId`, `datasetId` | `tableName`, `googleCredentials` (secret), `autoMigrate` |
| `redshift` | `redshift` | `connection`, `database`, one of `clusterIdentifier` or `workgroupName` | `dbUser` (not with `workgroupName` or `secretArn`), `secretArn`, `tableName`, `autoMigrate` |
| `opentelemetry` | | | `tracerName` |
| `valkey` | `valkey` | `connection`, `eventType: usage` | `readConnection`, `keyPrefix`, `hourlyRetention`, `dailyRetention`, `lastUsedRetention`, `hourlyBuckets`, `dailyBuckets` |

`format` is `json` (default for the file, s3, googleStorage and azureBlobStorage kinds), `csv` or `parquet`. The `kinesis`, `kafka` and `sqs` kinds accept it but always write JSON (`sqs` also ignores it for its message body): `csv` and `parquet` are valid there and have no effect.

### `exporters.<name>.kafka`

The producer of the `kafka` kind. A zero or absent value keeps the sarama default. `Producer.Return.Successes` and
`Producer.Return.Errors` are always true. Passwords are secrets (`fromEnv` or `fromFile`). The files of `net.tls` are
read when the exporter is built; a rotated file rebuilds the exporter at the next reload. Durations are strings such as
`5s`. The settings that hold code (SASL token provider, proxy dialer, local address, backoff functions, interceptors,
metric registry) and the consumer and admin settings are not available.

| Key | Type | Default | Allowed |
|---|---|---|---|
| `topic` | string | required | topic the events are sent to |
| `addresses` | list of string | required | brokers, each `host:port`, without credentials |
| `version` | string | sarama default | Kafka version such as `3.6.0` |
| `clientId`, `rackId` | string | sarama default | client and rack identifiers |
| `channelBufferSize` | integer | sarama default | size of the internal channels |
| `apiVersionsRequest` | boolean | sarama default | ask the broker for its API versions |
| `net.maxOpenRequests` | integer | sarama default | open requests per connection |
| `net.dialTimeout`, `net.readTimeout`, `net.writeTimeout`, `net.keepAlive` | duration | sarama default | connection timeouts and keep-alive |
| `net.resolveCanonicalBootstrapServers` | boolean | sarama default | resolve the canonical name of the bootstrap servers |
| `net.tls.enable` | boolean | `false` | use TLS |
| `net.tls.insecureSkipVerify` | boolean | `false` | skip the verification of the broker certificate |
| `net.tls.serverName` | string | none | server name for the verification |
| `net.tls.caFile` | string | system roots | PEM file of certificate authorities |
| `net.tls.certFile`, `net.tls.keyFile` | string | none | PEM client certificate and key, given together |
| `net.sasl.enable` | boolean | `false` | use SASL |
| `net.sasl.mechanism` | string | `PLAIN` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `GSSAPI` |
| `net.sasl.handshake` | boolean | sarama default | send the SASL handshake |
| `net.sasl.user`, `net.sasl.authIdentity`, `net.sasl.scramAuthzId` | string | none | SASL identities |
| `net.sasl.password` | secret | none | SASL password |
| `net.sasl.version` | integer | sarama default | SASL protocol version |
| `net.sasl.gssapi.authType` | string | none | `user`, `keytab` |
| `net.sasl.gssapi.keyTabPath`, `net.sasl.gssapi.kerberosConfigPath` | string | none | Kerberos files |
| `net.sasl.gssapi.serviceName`, `net.sasl.gssapi.username`, `net.sasl.gssapi.realm` | string | none | Kerberos identity |
| `net.sasl.gssapi.password` | secret | none | Kerberos password |
| `net.sasl.gssapi.disablePafxfast` | boolean | `false` | disable PA-FX-FAST |
| `metadata.retry.max` | integer | sarama default | metadata retries |
| `metadata.retry.backoff` | duration | sarama default | wait between metadata retries |
| `metadata.refreshFrequency`, `metadata.timeout` | duration | sarama default | refresh period and timeout of metadata requests |
| `metadata.full` | boolean | sarama default | fetch the metadata of all topics |
| `metadata.allowAutoTopicCreation`, `metadata.singleFlight` | boolean | sarama default | allow topic creation by a metadata request; share one metadata request |
| `producer.maxMessageBytes` | integer | sarama default | largest message |
| `producer.timeout` | duration | sarama default | time the broker waits for the acknowledgements |
| `producer.idempotent` | boolean | `false` | idempotent producer |
| `producer.requiredAcks` | string | sarama default | `none`, `local`, `all` |
| `producer.compression` | string | sarama default | `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `producer.compressionLevel` | integer | sarama default | level of the compression |
| `producer.partitioner` | string | sarama default | `hash`, `random`, `roundrobin` |
| `producer.retry.max`, `producer.retry.backoff` | integer, duration | sarama default | retries of a message and the wait between them |
| `producer.retry.maxBufferLength`, `producer.retry.maxBufferBytes` | integer | sarama default | limits of the retry buffer |
| `producer.flush.bytes`, `producer.flush.messages`, `producer.flush.maxMessages` | integer | sarama default | batch size triggers |
| `producer.flush.frequency` | duration | sarama default | batch time trigger |
| `producer.transaction.id` | string | none | transactional id |
| `producer.transaction.timeout` | duration | sarama default | transaction timeout |
| `producer.transaction.retry.max`, `producer.transaction.retry.backoff` | integer, duration | sarama default | transaction retries and wait |

### `notifiers.<name>`

`kind` is required; `meta` (map of string) is valid for every kind. The notifier key `slackWebhookUrl` is not accepted: use `webhookUrl`.

| Key | Type | Default | Allowed |
|---|---|---|---|
| `kind` | string | required | `slack`, `microsoftteams`, `webhook`, `discord` |
| `meta` | map of string | none | metadata added to every notification |
| `webhookUrl` | secret | required for `slack`, `microsoftteams`, `discord` | incoming webhook URL |
| `endpointUrl` | secret | required for `webhook` | URL the changes are posted to |
| `secret` | secret | none | `webhook`: signing secret |
| `headers` | map of secret | none | `webhook`: extra request headers |

| Kind | Required | Other keys |
|---|---|---|
| `slack` | `webhookUrl` (secret) | |
| `microsoftteams` | `webhookUrl` (secret) | |
| `discord` | `webhookUrl` (secret) | |
| `webhook` | `endpointUrl` (secret) | `secret` (secret), `headers` (map of secret) |

## Full example

This file is the fixture test input of the package (`internal/relay/bootstrap/testdata/bootstrap.yaml`): a test checks that this block is that file, and that it passes `semaphore-cli config validate`.

<!-- full-example -->
```yaml
# Complete example of the bootstrap file: every section, with the secrets as references.
version: 2
server:
  listeners:
    - {name: api, address: ":1031", protocols: [http1, h2c]}
    - {name: ops, address: ":1032", role: ops}
  hideBanner: false
  ops:
    pprof: {enabled: true}
  streams:
    sse: {enabled: true, publicUrl: "https://flags.example.com", inactivityDelaySec: 120}
    websocket: {enabled: true}
  validateFlags: {maxJsonBodySize: 2MiB, maxYamlBodySize: 128KiB, maxTomlBodySize: 128KiB}
observability:
  logging: {level: info, format: json}
  metrics: {enabled: true, legacyNames: false, perFlagLabels: false}
  tracing:
    otlpEndpoint: "otel-collector:4317"
    serviceName: semaphore
    sampler: parentbased_always_off
evaluation:
  environment: production
  contextEnrichment: {region: us-east-1}
  disableSemaphoreMetadata: false
connections:
  control:
    type: s3
    region: us-east-1
    bucket: acme-control
  flags-eu:
    type: s3
    region: eu-west-1
    bucket: acme-flags-eu
    credentials:
      type: assumeRole
      roleArn: arn:aws:iam::123456789012:role/semaphore-reader
      sessionName: semaphore
    timeouts: {connect: 5s, request: 20s}
    retry: {maxAttempts: 5, maxBackoff: 30s}
  dev-s3:
    type: s3
    endpoint: http://localhost:4566
    region: us-east-1
    bucket: dev-flags
    pathStyle: true
    caBundleFile: /etc/ssl/emulator-ca.pem
    requestChecksumCalculation: whenRequired
    responseChecksumValidation: whenRequired
    credentials:
      type: static
      accessKeyId: {fromEnv: DEV_S3_ACCESS_KEY}
      secretAccessKey: {fromFile: /run/secrets/dev-s3-secret}
  events-kinesis: {type: kinesis, region: us-east-1, stream: acme-flag-evals}
  events-queue: {type: sqs, region: us-east-1, queueUrl: "https://sqs.us-east-1.amazonaws.com/123456789012/evals"}
  warehouse: {type: redshift, region: us-east-1}
  local-control: {type: file, path: /var/lib/semaphore/control}
  segments-valkey:
    type: valkey
    addresses: ["valkey-1:6379", "valkey-2:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
    tls: {enable: true, caBundleFile: /etc/ssl/valkey-ca.pem, serverName: valkey.internal}
    timeouts: {connect: 2s, io: 1s}
    pipelining: auto
    blockingPipeline: 64
    atomic: true
    keyPrefix: "acme:segment:"
    lookupTimeout: 150ms
    client: {maxFlushDelay: 20us, blockingPoolSize: 32}
  segments-redis:
    type: redis
    addresses: ["redis:6379"]
    db: 2
    password: {fromFile: /run/secrets/redis-password}
    timeouts: {connect: 2s, read: 1s, write: 1s}
    maxRetries: 2
    poolSize: 20
    atomic: true
    client: {minIdleConns: 2, connMaxIdleTime: 90s}
exporters:
  evals-kinesis:
    kind: kinesis
    connection: events-kinesis
  evals-archive:
    kind: s3
    connection: flags-eu
    path: evaluations/
    format: parquet
    parquetCompressionCodec: SNAPPY
  evals-log:
    kind: log
  evals-webhook:
    kind: webhook
    endpointUrl: {fromEnv: EVALS_WEBHOOK_URL}
    headers:
      Authorization: {fromEnv: EVALS_WEBHOOK_TOKEN}
  evals-warehouse:
    kind: redshift
    connection: warehouse
    database: analytics
    workgroupName: semaphore
    tableName: flag_evaluations
  evals-kafka:
    kind: kafka
    kafka: {topic: flag-evaluations, addresses: ["kafka-1:9092"]}
notifiers:
  team-slack:
    kind: slack
    webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}
  audit-hook:
    kind: webhook
    endpointUrl: {fromFile: /run/secrets/audit-url}
    secret: {fromFile: /run/secrets/audit-signing}
auth:
  adminKeys:
    - <admin-key>
    - {fromEnv: SEMAPHORE_ADMIN_KEY}
flags:
  sources:
    - {connection: control, key: shared/flags.yaml}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/prod-us-east-1/}
  pollInterval: 60s
  jitter: 0.1
  maxObjects: 20000
cacheDir: /var/lib/semaphore
segments:
  waitForStores: true
  lru: {ttl: 30s, negativeTtl: 5s, maxEntries: 10000, shards: 16}
  resolver:
    callTimeout: 2s
    shutdownGrace: 5s
    maxOverdue: 8
    maxIdBytes: 512
    default: {normalize: trimLower, breaker: {enabled: true, failures: 5, cooldown: 10s}}
```
