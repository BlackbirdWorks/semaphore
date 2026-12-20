# Client settings of a connection

A connection has settings of its own (`url`, `region`, `uri`, `timeouts`, `tls`). Its `client` section is for
everything else: the options of the client library that the relay builds for the connection (pool sizes, idle
times, retry mode). Use it when a default does not suit your server, and leave it out otherwise.

Which kinds take it:

| Kind | `client` sets | Page |
|---|---|---|
| `valkey`, `redis` | the options of the client library | [Redis](../integrations/retrievers/redis.md#client-settings-of-a-connection) |
| `http`, `github`, `gitlab`, `bitbucket` | the plain options of the HTTP transport | [HTTP](../integrations/retrievers/http.md) |
| `s3`, `kinesis`, `sqs`, `redshift`, `dynamodb` | a few AWS client options, and `http` for the transport | [DynamoDB](../integrations/retrievers/dynamodb.md) |
| `postgresql` | the pool and four session parameters | [PostgreSQL](../integrations/retrievers/postgresql.md) |
| `mongodb` | the pool, timeouts, heartbeat and compressors | [MongoDB](../integrations/retrievers/mongodb.md) |
| `googleStorage`, `azureBlobStorage` | the plain options of the HTTP transport | [Google Cloud Storage](../integrations/retrievers/google-cloud-storage.md), [Azure](../integrations/retrievers/azure-blob-storage.md) |

## The rule

`client` tunes a connection. It never changes the service, the account or the credentials, the region setting, a
configured endpoint, how the connection logs in, which certificates it trusts, or which node answers a read.

- **Strict.** An unknown key is an error that names the keys you can set. A wrong type is an error.
- **Bounded.** Every number has a range. A number outside it is an error that names the range.
- **No duplicate.** A key that a setting of the connection already covers is refused, and the message names that
  setting (`use timeouts.request`).
- **Checked at start.** Every connection is checked when the relay starts, used or not. A bad section stops the start
  with the path (`connections.<name>.client.<key>`). The message never shows a value. `semaphore-cli config validate` runs the same check (it builds no client and resolves no secret), so a file that the relay would refuse is not reported as valid.
- **A change needs a restart.** A reload reports a changed `client` section as a pending change of `connections`,
  like every connection setting.
- **Names.** Write a key as Go spells it (`MaxIdleConns`) or in lowerCamel form (`maxIdleConns`). A duration is a
  string such as `30s`.
- **A different behaviour is a second connection.** Do not try to make one connection do two things.

The guards of the relay stay in force whatever you write: the loopback rule for cleartext, the redirect rule (a
redirect to another host is refused), the size limits, the traced and redacted transport, and the login. They are not
keys of any section.

## HTTP kinds

`http`, `github`, `gitlab` and `bitbucket` share one list.

```yaml
version: 2
connections:
  flags-http:
    type: http
    url: https://flags.example.com/semaphore
    client:
      maxIdleConnsPerHost: 4
      idleConnTimeout: 2m
      disableKeepAlives: false
```

| Key | Range | Meaning |
|---|---|---|
| `maxIdleConns`, `maxIdleConnsPerHost`, `maxConnsPerHost` | 0 to 1024 | idle and open connections (0 is no limit) |
| `idleConnTimeout` | 0 to 24h | how long an idle connection is kept |
| `expectContinueTimeout` | 0 to 1m | wait for `100 Continue` |
| `disableKeepAlives`, `forceAttemptHTTP2` | true or false | one connection for each request; HTTP/2 |
| `readBufferSize`, `writeBufferSize` | 0 to 1 MiB | buffers of a connection (0 is the Go default) |

Refused:

- `proxy` and the proxy headers: they change where the connection goes and can carry a login.
- `tlsClientConfig`, `tlsNextProto`, `protocols`, `http2`: use `tls`.
- `dialContext` and the other dial functions: the dialer carries the address checks of the relay.
- `tlsHandshakeTimeout` and `responseHeaderTimeout`: use `timeouts.connect` and `timeouts.responseHeader`.
- `disableCompression` and `maxResponseHeaderBytes`: fixed by the relay (a size limit, and checksums that cover the
  bytes as served).

## AWS kinds

```yaml
version: 2
connections:
  flags-s3:
    type: s3
    bucket: flags
    region: eu-west-1
    client:
      retryMode: adaptive
      useDualStackEndpoint: true
      http:
        maxIdleConnsPerHost: 8
        idleConnTimeout: 1m
```

| Key | Range | Kinds |
|---|---|---|
| `retryMode` | `standard` (default) or `adaptive` | all |
| `useDualStackEndpoint`, `useFIPSEndpoint` | true or false | all |
| `disableRequestCompression` | true or false | all |
| `requestMinCompressSizeBytes` | 0 to 10485760 | all |
| `useAccelerate`, `useARNRegion`, `disableMultiRegionAccessPoints` | true or false | `s3` only |
| `http` | the options of the HTTP transport (below) | all |

- Why a section of our own: the AWS SDK configuration is not a plain options struct. Only the keys above exist; any
  other key is an unknown key, so `endpoint`, `region`, the credentials, resolvers and hooks cannot be set here.
- Why `http` is nested: the transport has its own list, and the error names the path (`client.http.proxy`).
- The `http` section takes the keys of the HTTP table above, plus `tlsHandshakeTimeout` (0 to 1m). It refuses
  `responseHeaderTimeout` (use `timeouts.request`) and `tlsClientConfig` (use `caBundleFile`) next to the refusals above.
- `retry.maxAttempts` is the setting for the attempts (`retryMaxAttempts` is refused), and `pathStyle` for path style.
- `useDualStackEndpoint`, `useFIPSEndpoint` and `useAccelerate` pick another AWS endpoint of the same service. They
  are refused together with `endpoint` (the start stops with `client.<key>`), because the SDK cannot resolve both.
- `useARNRegion` lets a bucket ARN choose its region.
- `retryMode: adaptive` adds the SDK's client-side rate limiting on top of the retry settings of the connection.
  Requests stay bounded by the request timeout.
- The `http` section is ignored when the relay is given an HTTP client of its own (tests): the keys are still checked.

## PostgreSQL

```yaml
version: 2
connections:
  flags-pg:
    type: postgresql
    uri: {fromEnv: PG_URI}
    client:
      maxConns: 8
      maxConnIdleTime: 5m
      runtimeParams:
        application_name: semaphore-eu
        statement_timeout: 10s
```

| Key | Range |
|---|---|
| `maxConns` | 1 to 64 (the relay uses 4 when unset) |
| `minConns`, `minIdleConns` | 0 to 64, at most `maxConns` |
| `maxConnLifetime`, `maxConnIdleTime` | 1s to 24h |
| `maxConnLifetimeJitter` | 0 to 1h |
| `healthCheckPeriod` | 1s to 1h |
| `connectTimeout` | 1s to 1m |
| `runtimeParams` | only `application_name` (printable text, 63 bytes), `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout` (a number of milliseconds, or a number with `ms`, `s`, `min` or `h`) |

- Not keys, so refused: the host, port, database, user and password, TLS, the fallback hosts, the target session
  attributes (a replica can answer with an older state), the Kerberos name and every function. They belong to `uri`
  and `tls`.
- Any other session parameter (`role`, `search_path`, `default_transaction_read_only`) is refused.
- The section is applied after the `uri`: a value here replaces the same parameter of the `uri`.
- A connection pooler that does not pass startup parameters (PgBouncer) needs `ignore_startup_parameters` for them.

## MongoDB

```yaml
version: 2
connections:
  flags-mongo:
    type: mongodb
    database: flags
    uri: {fromEnv: MONGODB_URI}
    client:
      maxPoolSize: 16
      minPoolSize: 2
      connectTimeout: 5s
      compressors: [zstd]
```

| Key | Range | Meaning |
|---|---|---|
| `maxPoolSize` | 1 to 256 (driver default 100) | maximum connections in one pool |
| `minPoolSize` | 0 to 256, at most `maxPoolSize` | minimum connections in one pool |
| `maxConnecting` | 1 to 64 (driver default 2) | connections opened at once |
| `maxConnIdleTime` | 0 to 24h | idle lifetime before closing a connection |
| `connectTimeout` | 1s to 1m (driver default 30s) | dial and handshake timeout |
| `heartbeatInterval` | 1s to 1h (driver default 10s) | pause between server checks |
| `compressors` | `snappy`, `zlib`, `zstd` (no duplicates) | wire compressors to negotiate |

- Not keys, so refused: hosts, credentials, TLS, `readPreference` and hooks. They belong to `uri` and `tls`.
- The section is applied after the `uri`: a value here replaces the same parameter of the `uri`.

## Google Cloud Storage and Azure

```yaml
version: 2
connections:
  flags-azure:
    type: azureBlobStorage
    accountName: acme
    container: flags
    client:
      maxIdleConnsPerHost: 4
      responseHeaderTimeout: 30s
```

- The keys are the HTTP table above, plus `tlsHandshakeTimeout` and `responseHeaderTimeout` (0 to 1m each).
- The proxy of an `https` endpoint stays what the environment says, and a cleartext endpoint is never proxied. No
  key changes either.
- The retries are not settable: the relay owns them for every store.

## Pinned library versions

The keys of a kind are the fields of the version that the relay is built with:

- valkey-go v1.0.80 and go-redis v9.24.1 (the options structs);
- the `Transport` of the Go standard library;
- AWS SDK for Go v2 v1.49.0 (S3 v1.117.1);
- pgx v5.13.0;
- mongo-driver v2.10.1.

## What was verified

- Every kind: the refusals, the ranges (a client is built and serves with the smallest and the largest value of each),
  the start check and the guards, in the unit tests, against fakes.
- A setting that reaches the client: connections of an HTTP server for `disableKeepAlives`, the host of the request for
  the endpoint variants, the start message of the session for `runtimeParams`.
- Against real services (the integration tests): Valkey and Redis, PostgreSQL, the Gopherstack AWS emulator and
  Azurite.
- Not verified: Google Cloud Storage against an emulator (a fake of the service is used), and the effect of the
  endpoint variants against real AWS.
