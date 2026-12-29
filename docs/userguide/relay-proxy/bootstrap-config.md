# Bootstrap file

The bootstrap file is the one configuration file of the relay. It names the connections to your buckets and
databases, the places the relay reads flags from, the listeners, logging and admin keys. Flags themselves are not
in this file: they are files in your buckets.

The file is YAML with one document and the key `version: 2`. An unknown key is an error, and every error names the key
and its line. Check a file before you start with `semaphore-cli config validate bootstrap.yaml`.

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, prefix: flags/}
```

## Start the relay

```shell
semaphore --config bootstrap.yaml
```

| Flag | Variable | Meaning |
|---|---|---|
| `--config` | `SEMAPHORE_CONFIG` | Path of the bootstrap file |
| `--cache-dir` | `SEMAPHORE_CACHE_DIR` | Sets `cacheDir`. An empty flag means no cache directory |
| `--log-level` | `SEMAPHORE_LOG_LEVEL` | Sets `observability.logging.level` |
| `--log-format` | `SEMAPHORE_LOG_FORMAT` | Sets `observability.logging.format` |
| `--listen` | `SEMAPHORE_LISTEN` | Address of the main (`api`) listener, for example `:1031` |
| `--ops-listen` | `SEMAPHORE_OPS_LISTEN` | Address of the `ops` listener |
| `--version`, `-v` | | Print the version and exit |
| `--help`, `-h` | | Print the flags and exit |
| | `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` | Sets `server.shutdown.drainDelay` |
| | `SEMAPHORE_SHUTDOWN_TIMEOUT` | Sets `server.shutdown.timeout` |

A flag wins over its variable, and a variable wins over the file. Other `SEMAPHORE_*` variables are ignored.

## Secrets

A secret (a password, a token, a key) is written as a reference. A plain string in its place is refused.

```yaml
accessKeyId: {fromEnv: S3_ACCESS_KEY}              # the value of an environment variable
secretAccessKey: {fromFile: /run/secrets/s3-key}   # the content of a file, trailing newline removed
cert: {fromEnvB64: TLS_CERT_B64}                   # a variable that holds the value base64-encoded
```

- Use exactly one form per reference.
- An unset variable or a missing file stops the start, and the error names the key, never the value.
- `auth.adminKeys` and `apiKeys` also accept plain strings.
- A secret never appears in a log, an error or `/info`.

## Top level

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | integer | required | Must be `2` |
| `connections` | map | none | Named connections to buckets, files, repositories and databases |
| `flags` | object | none | The flag files of the one flag set `default` |
| `flagSets` | object | none | Where the relay finds flag set files |
| `exporters` | map | none | Where evaluation events go |
| `notifiers` | map | none | Where change messages go |
| `server` | object | one `api` listener on `:1031` | Listeners, shutdown, limits |
| `observability` | object | see below | Logging, metrics, tracing |
| `evaluation` | object | none | Values added to every evaluation context |
| `auth` | object | none | Admin keys |
| `segments` | object | none | Settings of dynamic segments |
| `cacheDir` | string | none | Directory for a saved copy of what the relay serves |
| `startTimeout` | duration | `60s` | How long the relay waits for every source to be read once; after that it exits with status 1 |

The relay needs `flags.sources` or `flagSets.sources` (both are allowed). Names of connections, exporters,
notifiers and listeners match `^[a-z][a-z0-9-]{0,62}$`, and `default` is reserved. Durations are strings such as `30s`.

## `connections`

Each entry has a `type` and the settings of that type. See [flag sources](flag-sources.md) for every type.

```yaml
connections:
  team-a:
    type: s3
    bucket: acme-team-a
    region: us-east-1
    credentials:
      type: static
      accessKeyId: {fromEnv: AWS_ACCESS_KEY_ID}
      secretAccessKey: {fromEnv: AWS_SECRET_ACCESS_KEY}
```

`startup` is `wait` or `skip`:

- `skip` is the default and works on every type. The relay does not wait, and the start-up check of the connection only logs its line.
- Only a `valkey` or `redis` connection takes `wait`. Any other type refuses it.
- With `wait` the relay is not ready, not live and not started before the connection answered. See [probes](probes-and-metrics.md).
- A failure that waiting can cure (a reset, `LOADING`, a refused connection) is tried again until `startTimeout`.
- A refused login, a failed TLS verification or a command that the ACL of the user forbids (`NOPERM`) fails the start at once. With `startup: skip` a missing permission is only logged.
- When the connection did not answer inside `startTimeout`, the start fails (exit status 1).
- The wait holds for every exporter and segment store that uses the connection. The connection is dialled at the start, whether or not a segment or exporter uses it yet.
- The old value `fail` is gone: the file is refused. Write `wait` instead, which does the same.

## `flags`

Which to use: `flags` for one flag set, public or with a few keys, that you list in this file. `flagSets` when each team
needs its own flag set and keys: the relay then finds the flag set files itself. You can use both.

The plain form: the flag files you list make one public flag set named `default`.

```yaml
flags:
  sources:
    - {connection: team-a, prefix: flags/}
    - {connection: team-a, key: shared/flags.yaml}
  apiKeys: [<your-api-key>]   # plain strings are fine here
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `sources[].connection` | string | required | Name of a connection |
| `sources[].prefix` | string | none | Every flag file below this prefix. Use `prefix` or `key` |
| `sources[].key` | string | none | One flag file |
| `segments[]` | list | none | Segments files, with the same `connection`, `prefix` and `key` |
| `apiKeys` | list of strings | none | Without keys the flag set is [public](public-flag-sets.md) |

## `flagSets`

The relay lists flag set files under each source and serves one flag set for each file.

```yaml
flagSets:
  pollInterval: 30s
  sources:
    - {connection: team-a, prefix: flagsets/}
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `sources[].connection` | string | required | Name of a connection |
| `sources[].prefix` | string | whole connection | Where to look for flag set files |
| `sources[].key` | string | none | One flag set file, for sources that cannot be listed |
| `pollInterval` | duration | `60s` | Time between two looks, at least `1s` |
| `jitter` | number | `0.1` | Random share of the interval, from 0 up to but not including 1 |
| `maxObjects` | integer | `20000` | Most files the relay reads from one source in a look |
| `eventAccelerator.connection` | string | none | Name of an `sqs` connection whose queue gets S3 change events, so a change is seen before the next look. Off when left out |
| `eventAccelerator.minInterval` | duration | `10s` | Shortest time between two looks that events cause, from `1s` to `1h` |

When two files claim the same flag set name or API key, the source listed first wins.

## `server`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `listeners[].name` | string | required | Name of the listener |
| `listeners[].address` | string | required | `host:port` |
| `listeners[].role` | string | `api` | `api` or `ops` |
| `listeners[].protocols` | list | `[http1]` | `http1`, `h2c`, `h2` |
| `listeners[].tls` | object | none | Serves HTTPS, see [security](security.md) |
| `shutdown.drainDelay` | duration | `0s` | How long to keep serving after `SIGTERM`, up to `10m` |
| `shutdown.timeout` | duration | `15s` | How long requests in flight may take, up to `10m` |
| `unixSocketPath` | string | none | Serve the API on a unix socket instead of an `api` listener |
| `unixSocketMode` | string | `0660` | Permission bits of the socket file, three or four octal digits |
| `ops.pprof.enabled` | boolean | `false` | Serve the Go profiler on the `ops` listener |
| `ops.swagger.enabled` | boolean | `false` | Serve the OpenAPI document and Swagger UI on the `ops` listener, see [endpoints](endpoints.md#swagger) |
| `ops.swagger.publicUrl` | string | none | URL where clients reach the main listener, used by "Try it out". Needs `ops.swagger.enabled`. Accepted forms: [endpoints](endpoints.md#swagger) |
| `hideBanner` | boolean | `false` | Keep the banner out of standard output |
| `versionHeader` | boolean | `true` | Send `X-Semaphore-Version` and `X-Gofeatureflag-Version` on every answer of every listener. `false` sends neither. A change needs a restart |
| `allowContextDateTime` | boolean | `true` | `false` removes a `currentDateTime` that a client sends in its context, so a caller cannot open a [scheduled rollout](../configure-flags/rollouts.md) early. Context enrichment can still set it. A change needs a restart |
| `evaluation.maxBodySize` | size | `64KiB` | Largest body of an evaluation request: OFREP single and bulk, `POST /v1/feature/{flagKey}/eval` and `POST /v1/allflags`. Zero, a negative size and a size over `16MiB` are refused. A larger body gets `413` on the two GO Feature Flag routes and `400` with `INVALID_CONTEXT` on OFREP, see [endpoints](endpoints.md) |
| `configSync.minInterval` | duration | `1s` | Shortest time between two flag source checks that clients start, for all callers together. From `1s`; not above the wait of a request, and not above `flagSets.pollInterval` |
| `inProcessEvaluation` | boolean or object | `false` | Serve the GO Feature Flag routes (`/v1/allflags`, `/v1/feature/{flagKey}/eval`, `/v1/data/collector`, `/v1/flag/change`, `/v1/flag/configuration`). Off, these routes answer 404: the relay serves OFREP, health and the probes, and the streams that are switched on by their own keys. An object also sets the bounds of the segments written into the rules (`maxInlinedSegmentSize`, `maxInlinedFlagBytes`, `maxInlinedFlagSetBytes`), see [endpoints](endpoints.md#in-process-providers). On, the members of inlined (static and snapshot) segments are sent only to the clients that hold the key of the flag set (a flag set without keys never gets members inlined); lookup segments are never sent |
| `validateFlags.maxJsonBodySize` | size | `1MiB` | Largest body of the flag validate call (JSON) |
| `validateFlags.maxYamlBodySize` | size | `64KiB` | The same for YAML |
| `validateFlags.maxTomlBodySize` | size | `64KiB` | The same for TOML |
| `collector.maxBodySize` | size | `16MiB` | Largest body of `POST /v1/data/collector` |
| `collector.maxInFlightSize` | size | `32MiB` | Most bytes of collector request bodies decoded and handled at one time; more gets `503` |
| `collector.maxEvents` | integer | `20000` | Most events in one collector request |
| `streams.sse.enabled` | boolean | `false` | Serves the SSE change stream |
| `streams.sse.publicUrl` | string | none | Public URL of the relay. When set, OFREP answers tell clients about the change stream. Needs `enabled: true` |
| `streams.sse.inactivityDelaySec` | integer | `0` (not sent) | Seconds after which a client takes the stream as inactive |
| `streams.websocket.enabled` | boolean | `false` | Serves the WebSocket change stream and its old alias |
| `streams.maxConnections` | integer | `10000` | Most open change streams, `0` for no cap |
| `streams.maxConnectionsPerKey` | integer | half of `maxConnections`, at least `1`; none when `maxConnections` is `0` | Most change streams one API key may hold. `0` turns the limit off |
| `streams.maxAnonymousConnections` | integer | a quarter of `maxConnections`, at least `1`; none when `maxConnections` is `0` | Most change streams that callers without an API key (a [public flag set](public-flag-sets.md)) hold together. `0` turns the limit off |
| `streams.allowedOrigins` | list of strings | none | Origins, besides the relay's own, that a browser may open the WebSocket change stream from. The relay's own origin is its host with `https` on a TLS connection; on plain HTTP (also behind a TLS-terminating proxy) it is the host with `http` or `https`. Each is `scheme://host[:port]` with `http` or `https`; case does not matter. `"*"` allows every origin |
| `streams.reconnectMin` | duration | `1s` | Shortest delay a stream tells its client to wait before it reconnects |
| `streams.reconnectMax` | duration | `15s` | Longest such delay, up to `10m`. `0s` sends no hint |

```yaml
server:
  listeners:
    - {name: main, address: ":1031"}
    - {name: ops, address: "127.0.0.1:1032", role: ops}
```

One `api` listener and at most one `ops` listener are allowed. Without an `ops` listener, the admin API, `/info` and
`/metrics` are not served.

## `observability`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `logging.level` | string | `info` | `debug`, `info`, `warn`, `error` |
| `logging.format` | string | `json` | `json` or `text` (logfmt) |
| `metrics.enabled` | boolean | `true` | Serve `/metrics` on the `ops` listener |
| `metrics.legacyNames` | boolean | `false` | Also write the old `gofeatureflag_` metric names |
| `metrics.perFlagLabels` | boolean | `false` | Add the flag key as a label to the bulk evaluation counter |
| `metrics.perSegmentLabels` | boolean | `false` | Add series labelled by segment name |
| `metrics.maxSegmentLabels` | integer | `100` | Most segment names on those series. The rest count as `other`. Needs `perSegmentLabels` |
| `tracing.otlpEndpoint` | string | none | Where to send traces, see [tracing](tracing.md) |
| `tracing.serviceName` | string | none | Service name of the traces |
| `tracing.sampler` | string | none | Sampler of the traces |
| `tracing.skipPaths` | list | none | Request paths that start no trace: exact, or a prefix with a trailing `*`. See [tracing](tracing.md) |
| `tracing.trustedCaller` | boolean | `false` | Join the trace of the caller. Only behind a gateway you control, see [tracing](tracing.md) |

## `evaluation`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `contextEnrichment` | map | none | Values merged into the evaluation context of every flag set that has no enrichment of its own. They win over a request value of the same name |
| `environment` | string | none | Added to the enrichment under the key `env` |
| `disableSemaphoreMetadata` | boolean | `false` | Leave the relay's own entries out of the `metadata` of OFREP answers |

## `auth`

| Key | Type | Default | Meaning |
|---|---|---|---|
| `adminKeys` | list | none | Keys for the admin calls on the `ops` listener: plain strings or secret references |

## Other keys

- `cacheDir`: the relay keeps everything in memory. With a directory it also saves a copy and serves it at once after a restart.
- `startTimeout`: positive. A source that was never read when it ends makes the relay exit with status 1. A first load that takes longer than `startTimeout` exits too: raise it for a very large first load.
- `exporters` and `notifiers`: each entry has a `kind`. Exporters: `file`, `webhook`, `log`, `s3`, `kinesis`,
  `googleStorage`, `sqs`, `kafka`, `pubsub`, `bigquery`, `redshift`, `azureBlobStorage`, `opentelemetry`, `valkey`.
  Notifiers: `slack`, `microsoftteams`, `webhook`, `discord`. See [exporters](../integrations/exporters/README.md) and [notifiers](../integrations/notifiers/README.md).

## `segments`

Segments are named groups of users that flags can target. The definitions are in segments files, not here. This section
holds the settings the relay applies to all of them. The [segment pages](../configure-flags/segments.md) cover the rest.
Every key is listed in the [schema reference](../reference/schema.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `waitForStores` | boolean | `true` | `/readyz` waits for the first connection to each segment store |
| `lru` | object | see segment pages | Cache settings every segment starts from |
| `resolver` | object | see segment pages | Timeouts, limits and breaker settings of the store calls |

## Which changes apply on reload

`SIGHUP` reads the file again. Only `auth`, `flags` and `flagSets.sources` apply live. Any other change waits for a
restart. See [run, reload and stop](run-reload-stop.md).

## Limits

- The file is read at start and on `SIGHUP`. A change on disk alone is not noticed.
- A port is written as digits from 1 to 65535. `:0` is refused.
- A URL in the file must not hold a user name or password.
- A bare number is not a duration. Write `30s`.

Next: [flag sources](flag-sources.md) and [endpoints](endpoints.md).
