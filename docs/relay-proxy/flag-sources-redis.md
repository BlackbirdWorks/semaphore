# Flag sets from Redis

The relay can read its flag set files and flag files from the string keys of a Redis server. Use a connection of type
`redis` (or `valkey`, see [Valkey](#valkey)): the one that serves [dynamic segments](../configure-flags/segments-redis.md).
How the relay serves the flags is the same as for S3: see [flag sets from your buckets](flag-sources.md). The Go module retriever and the `evaluate` command are another thing: see
[the Redis retriever](../integrations/retrievers/redis.md).

- You change a flag set by writing a key (`SET`). No restart.
- The relay asks the server at every poll. It does not subscribe to anything, so a change reaches the relay at the next
  poll: see `flagSets.pollInterval`.
- A value that did not change is never loaded twice, even when it is written again.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads Redis again.

## Example

One key for each flag set file and one for each flag file. The relay lists the prefix `flagsets/`:

```yaml
version: 2
connections:
  redis:
    type: redis
    addresses: ["redis.internal:6379"]
    username: semaphore
    password: {fromEnv: REDIS_PASSWORD}
    tls: {enable: true, caBundleFile: /etc/semaphore/redis-ca.pem}
    maxRequestsPerSecond: 20                    # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: redis, prefix: flagsets/}
```

Load the keys with `redis-cli`, with the address, login and TLS settings of the connection (`-x` reads the value from
the standard input):

```shell
redis-cli -h redis.internal -p 6379 --tls --cacert redis-ca.pem --user writer -x SET flagsets/checkout.yaml < flagset-checkout.yaml
redis-cli -h redis.internal -p 6379 --tls --cacert redis-ca.pem --user writer -x SET flags/checkout.yaml < flags-checkout.yaml
```

The user `writer` is a user that may `SET` the keys (the user of the relay only reads, see the ACL below). `redis-cli` reads its password from the `REDISCLI_AUTH` variable.

The flag set file names its flag file by key (`flags/checkout.yaml`), the same way as in a bucket:

```yaml
apiKeys: [<your-api-key>]
flags:
  - key: flags/checkout.yaml
```

- The format of a key comes from its extension: `.yaml`, `.yml` or `.json` (`.toml` for a flag file). A key without
  one, such as `flags`, is refused.
- A key is a clean relative name of at most 1024 bytes. A key with a slash is in a folder, as in a bucket.
- Keys that are not strings (a set of the segments, for example) are not flag files and are left out of a listing.
- To name each flag set file, give the source a `key` instead of a `prefix`: `{connection: redis, key: flagsets/checkout.yaml}`.
  Then a flag set file that disappears keeps its flags, and a new one needs its line and a `SIGHUP`.

## A layout of GO Feature Flag: one flag for each key

GO Feature Flag keeps one flag in each key: the key is the flag name (after a prefix) and the value is the flag as
JSON. You can keep that layout. Name the keys under the prefix as a flag file in the connection (`flagFiles`), and
read that name from a source:

```yaml
version: 2
connections:
  redis:
    type: redis
    addresses: ["redis.internal:6379"]
    flagFiles:
      - {key: goff-flags.json, prefix: "goff:"}   # a name for the flag file; the keys under goff: are its flags
flags:
  sources:
    - {connection: redis, key: goff-flags.json}
  apiKeys: [<your-api-key>]
```

Write the flags as before:

```shell
redis-cli -h redis.internal -p 6379 SET goff:new-checkout '{"variations":{"enabled":true,"disabled":false},"defaultRule":{"variation":"disabled"}}'
```

The relay reads every key that starts with `goff:` and serves them as one flag file.

- The flag name is the key without the prefix, once. The flags are sorted by name.
- `goff-flags.json` is a name, not a key of the server: it ends in `.json`, and it stands in front of a key of the same name.
- The prefix is taken as it is: `*`, `?` and `[` in it are not patterns (GO Feature Flag passes them to the server as patterns).
- A value that is not JSON fails the whole flag file, as in GO Feature Flag: the flags of the last good read stay.
- A key that is deleted is a flag that is gone. When the last key under the prefix is deleted, the flag file is empty
  (`{}`) and the relay stops serving those flags at the next poll: the newest state wins, and GO Feature Flag serves an
  empty file too.
- A prefix may be empty (`prefix: ""`): every key of the database is a flag, as in GO Feature Flag.
- A change of one key is a new flag file with that flag changed. The relay serves it at the next poll.

The relay reads the keys one after the other while they may change. It does not read a snapshot: a flag changed while
a poll runs is read as it is at that moment, and the next poll reads the settled state. A document is never served
half-parsed.

## One connection for the segments and the flags

The connection you use for [dynamic segments](../configure-flags/segments-redis.md) can be a flag source too: the
address, the login, TLS and the timeouts are the same settings, and the relay opens a client of its own for each use.

```yaml
version: 2
connections:
  redis:
    type: redis
    addresses: ["redis.internal:6379"]
    password: {fromEnv: REDIS_PASSWORD}
    keyPrefix: "acme:segment:"                  # the segments, see the segments page
flagSets:
  sources:
    - {connection: redis, prefix: flagsets/}
```

Every `redis` connection of the bootstrap can be read as a flag source, because a flag set file may name it. The client sends no command before the first read, so a connection that only serves segments costs nothing.

## A read-only user

The relay reads with `STRLEN`, `GETRANGE`, `EXISTS` and `SCAN`. This user can do that on the keys of the examples above, and it needs no
other permission (the handshake of the client works with it):

```shell
redis-cli ACL SETUSER semaphore on '><password>' '~flagsets/*' '~flags/*' '~goff:*' -@all +getrange +strlen +exists +scan
```

- Verified against a real Redis 7 and a real Valkey 8: this user reads the keys of those patterns, and a key outside
  them, a missing `+scan`, a wrong password and a user that does not exist are all `the store refuses the object (denied)`.
- Keep a `prefix` (or a flag file prefix) inside the patterns. A listing reads every value under its prefix: one outside
  the patterns fails the whole listing.

## What the relay reads

| Step | Command |
|---|---|
| A flag set file or a flag file by `key` | `STRLEN <key>`, then `GETRANGE <key> 0 <length>` |
| A `prefix`, one page of at most 1000 keys | `SCAN 0 MATCH <prefix>* COUNT 1000` to the end of the cursor, then `STRLEN` and `GETRANGE` of each key of the page, each as one pipeline (a longer listing scans again for each further page) |
| A flag file of `flagFiles` | `SCAN` of its prefix, then `STRLEN` and `GETRANGE` of its keys, 1000 keys in one pipeline |

- `SCAN` goes through the whole keyspace, whatever the prefix: keep the database small, or give the flags a database of
  their own (`db`). A `flagFiles` prefix that has the sorted set `<prefix>:updated` is the exception: its full read takes
  the flag keys from the members of the set; one `SCAN` (the drift scan) runs at the start and then at most once each
  hour to find keys the set does not list, which are served (up to one hour and ten minutes after they were written, with a warning).
  Without the set the relay logs once that it scans the whole database.
- Redis keeps no version of a key: the change is found by a SHA-256 of the value. A listing therefore reads every value
  under the prefix at every poll. Keep the prefix to flag files, and `maxRequestsPerSecond` and `pollInterval` in mind.
- The length of the values is asked first (`STRLEN`, one pipeline for 1000 keys) and added up: when the values of a read together pass the size limit of the relay, see [flag sources](flag-sources.md#limits), the read is refused before any value is asked for. A value is then read with `GETRANGE key 0 <its length plus its share of the room that is left>`, so the server never sends more than that, whatever happens to the value in between. A value that grew a little is read whole; one that grew past its share makes the relay ask the lengths again (the first try and three more by default; `retry.attempts` and `retry.backoff` on the connection change that, from 0 to 10 retries and a pause up to 10s) and then fail until the next poll. A read receives at most the size limit plus one byte for each key, and at most four times that (one more for each retry) when the values keep growing while it reads. The ETag of a refused value is not known, so an unchanged oversized value is refused again at each poll. `EXISTS` tells an empty value from a key that is gone, and is sent only for an empty answer.
- Redis keeps no time for a key, so the relay has none for a flag set file (its modification time is left empty). Changes
  are found by content, so every edit is served.
- With a cluster (`cluster: true`, or several `addresses`) every master is scanned and each pipeline goes to the node of
  each key. A listing that does not cover all 16384 slots fails (see the cluster notes below). GO Feature Flag has no cluster support. Verified against a stub cluster only: no real Redis Cluster was run.
- Redis Sentinel is supported by the `sentinel` section: see [Redis Sentinel and Valkey Sentinel](#redis-sentinel-and-valkey-sentinel).
- A `type: valkey` connection is a flag source too: see [Valkey](#valkey).

## Valkey

A `type: valkey` connection serves flags and segments, so one connection holds both:

```yaml
version: 2
connections:
  valkey:
    type: valkey
    addresses: ["valkey.internal:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
    tls: {enable: true, caBundleFile: /etc/semaphore/valkey-ca.pem}
flagSets:
  sources:
    - {connection: valkey, prefix: flagsets/}
```

- **The client is the connection's.** A connection is defined once, with its settings, and the flag sources and the
  segments each point at a connection. The flag source reads through the valkey-go client that the settings of the
  connection make, by the same code that makes the client of its segments: `addresses`, `username`, `password`, `tls`,
  `timeouts`, `pipelining`, `blockingPipeline`, `forceSingleClient` and `retry` apply to the flags as they do to the
  segments. The flag source has no setting of its own: whether commands are pipelined is the connection's `pipelining`
  (`auto`, the default, or `always`). A read of several keys is handed to the client as one batch. To read flags with
  another client behaviour than the segments, define a second connection entry with those settings and point the flag
  source at it. The relay opens one client for the flag source and one for the segments of a connection, as it does for
  `redis`.
- **Visible on upgrade:** every `valkey` connection now resolves its secrets and reads its CA bundle when the relay
  starts, because a flag set file may name any connection. A `valkey` connection that only serves segments, with a
  `password` that is not set or a `tls.caBundleFile` that cannot be read, now stops the start with
  `connections.<name>` where it used to start and show an error state. The `redis`, `http`, `googleStorage` and
  `azureBlobStorage` connections already do this. A login that the server refuses is now
  logged with the cause `valkey: the store refused the credentials` for a valkey segment store, where it was logged as a
  store that cannot be reached; `/info` shows the same `error` state, and the store is dialled again, as before.
- **The layout is the one of the `redis` connection.** A server that is filled for `type: redis` reads the same through
  `type: valkey` (and the other way round): a flag set file or a flag file is a string key, a listing is `SCAN` on the
  prefix, the change is found by the SHA-256 of the value, and `flagFiles` lays out the keys of GO Feature Flag. The
  commands, the limits, the answers and the table above are the same. The valkey connection takes `flagFiles` and
  `maxRequestsPerSecond` like the redis one.
- **A cluster** (valkey-go finds out whether the addresses are one) is scanned on every primary, and the reads go to
  the node of each key. A listing fails when the cluster does not name a primary for every one of its 16384 slots, as
  with a shard that has no primary or that is down for good: the flags keep what they served, and the listing is tried
  again at each poll. A listing that reaches no primary (a cluster in a failover) fails and is tried again at the next
  poll: the flag sets keep what they served, they are never taken as deleted.
- `keyPrefix` and `atomic` are settings of the segments: a flag source does not use them. `lookupTimeout` is the
  segments' lookup bound, but it also sets the default read and write timeout of the connection's client (ten lookup
  timeouts, at least 1s), which the flag source uses unless `timeouts.io` is set.
- Without a `retry` block, a read that was cancelled while it waited can leave a connection that the next read
  finds cut: that read fails once and the poll that follows reads again. A `retry` block (even `retry: {}`; `retry: {attempts: 0}` is off) lets valkey-go send it again, and
  also makes it try again while the server answers `LOADING`, on the backoff of the library (from a microsecond up to
  a second), for at most the smaller of one second and half of `timeouts.io` or `lookupTimeout` when the connection sets
  them. Then the answer of the server comes back and the poll fails with the class `error` (not a timeout), tried again
  at the next poll.
- A `valkey` connection has no `db` (the database is 0), `cluster`, `maxRetries` or `poolSize`.

Verified against a real Valkey 8 and a real Redis 7 (the `docker` tests: the conformance suites, the layout of GO
Feature Flag, an ACL user, one valkey connection serving flags and segments through the bootstrap file) and a real Valkey
cluster of three primaries; TLS, a login that is refused and timeouts against a stand-in server only.

## Redis Sentinel and Valkey Sentinel

A connection finds its master through Sentinel when it has a `sentinel` section instead of `addresses`. It works the same
for `type: redis` and `type: valkey`, for the flags and for the segments of the connection.

```yaml
version: 2
connections:
  cache:
    type: valkey            # or: type: redis
    sentinel:
      masterName: mymaster
      addresses: ["s1.internal:26379", "s2.internal:26379", "s3.internal:26379"]
      username: sentinel-reader            # optional: the ACL user of the sentinels
      password: {fromEnv: SENTINEL_PASSWORD}   # optional
    password: {fromEnv: VALKEY_PASSWORD}   # the master's own password
    db: 0
flagSets:
  sources:
    - {connection: cache, prefix: flagsets/}
```

- `sentinel.masterName` and `sentinel.addresses` are required. Give three sentinels or more, so that a failover is still
  possible when one is down.
- `sentinel` and `addresses` exclude each other, and `sentinel` is not a cluster: it refuses `cluster: true` (redis) and
  `forceSingleClient` (valkey). `db` works.
- The sentinels have their own login (`sentinel.username`, `sentinel.password`). The `username` and `password` of the
  connection are the ones of the master. A password is always a secret reference, never inline.
- `tls` is one setting for both: the sentinels and the master are dialled with it.
  - The master is dialled at the address the sentinels return, usually an IP.
  - Without `tls.serverName` the certificate is checked against that address. Set `tls.serverName`, or make the
    sentinels announce host names.
- The `client:` section cannot set these keys; its error says `use sentinel`.

What happens in a failover:

- **Reads and writes go to the master**, never to a replica.
- While there is no master, the reads fail as an unavailable store. The relay keeps serving the last good flags and
  removes nothing. The polls that follow read again as soon as the sentinels have promoted a replica, with no restart,
  and the next change you write to the new master is served.
- Replication is asynchronous: a write that the old master acknowledged just before the failover can be lost. Check the
  flags you wrote shortly before a failover, and write them again if they are gone.
- A relay that starts when no sentinel answers, or with a wrong `masterName`, behaves as one that starts with an
  unreachable server: it is not ready, tries again at each poll, and the start fails when `startTimeout` passes with
  the source still unread.
- A wrong sentinel password fails the connection as a store that cannot be reached, and never prints a password or an
  address. The status text differs by kind: `valkey` says the store refused the credentials, `redis` says the store is
  unavailable (go-redis hands over the answers of all sentinels in one error).

How each kind follows a failover, and the longest it can keep an old master:

| Kind | It follows the failover by | Longest on an old master |
|---|---|---|
| `valkey` | the `+switch-master` message, a `ROLE` check when it switches, and a check of the sentinels every 5 seconds | about 5 seconds |
| `redis` | the `+switch-master` message; every connection is also closed after 30 seconds, and the next one asks the sentinels for the master again | 30 seconds (by default) |

- In a healthy failover both kinds switch as soon as the message arrives.
- The bounds matter only when a message is lost, or when an old master stays alive and still thinks it is the master.
- `redis` takes `client: {connMaxLifetime: ..., connMaxLifetimeJitter: ...}` to change the 30 seconds. go-redis closes a
  connection at the lifetime plus or minus a random jitter, so the oldest connection that can serve a read is the
  lifetime plus the jitter: that sum is at most 5 minutes with a sentinel connection, and a larger one is refused at the
  start. The jitter is 0 unless you set it.
- Traces: the data commands name the node that was dialled. go-redis does not trace its own calls to the sentinels.

Verified against a real deployment (one master, one replica, three sentinels, run by the `docker` tests) for both
connection types: the flags and the segments served through the sentinels, a failover with the master stopped, a
sentinel login, a wrong sentinel password and a wrong master name. TLS to the sentinels is verified by the options that
the relay hands to the client only. A lost failover message was not reproduced against a real deployment: the 30
seconds of `redis` are verified as the option that the relay hands to the client, and in the go-redis source.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| The value | It is read. An unchanged value is not loaded again |
| No such key | A flag set file that was served keeps its flags; one that was never there is not served yet |
| `NOAUTH`, `WRONGPASS`, `NOPERM` | Refused (`denied`): a flag set file that was served keeps its flags |
| A certificate that is not trusted | Refused (`denied`) |
| A timeout, a lost connection, `LOADING`, `READONLY`, `CLUSTERDOWN` | The flag sets keep what they served and the relay tries again at the next poll |

## Client settings of a connection

A `valkey` or `redis` connection takes any other option of its client library in a `client` section. The rules that
every kind shares (strict, bounded, checked at start, no duplicate of a typed setting) are on
[Client settings of a connection](connection-client-settings.md). The keys are the field names of the options struct of
the library, written as the library spells them (`MaxFlushDelay`) or in lowerCamel form (`maxFlushDelay`; a leading run
of capitals is lowered, so `SelectDB` is `selectDB` and `DB` is `db`).

```yaml
connections:
  flags-valkey:
    type: valkey
    addresses: ["valkey.internal:6379"]
    password: {fromEnv: VALKEY_PASSWORD}
    pipelining: auto
    client:
      maxFlushDelay: 20us
      blockingPoolSize: 32
  segments-valkey:
    type: valkey
    addresses: ["valkey.internal:6379"]
    password: {fromEnv: VALKEY_PASSWORD}
    client:
      connLifetime: 10m
      clientName: semaphore-segments
```

The second entry is how a different behaviour is made: a second connection, never a setting of one store. Point a flag
source or a segment at the entry by name.

The kind-specific parts:

- **Refused keys.** Each refusal names the reason and, where there is one, the setting to use.
  - Duplicates a setting of the connection: `InitAddress` and `Addrs` (`addresses`), `SelectDB` and `DB` (`db`),
    `Username`, `Password`, `TLSConfig` (`username`, `password`, `tls`), `IsClusterMode` (`cluster`), `MaxRetries`,
    `PoolSize`, `DialTimeout`, `ReadTimeout` and `WriteTimeout` (`maxRetries`, `poolSize`, `timeouts.*`) for `redis`;
    `AlwaysPipelining`, `BlockingPipeline`, `DisableRetry`, `ForceSingleClient`, `ConnWriteTimeout` and
    `Dialer.Timeout` (`pipelining`, `blockingPipeline`, `retry`, `forceSingleClient`, `timeouts.io`,
    `timeouts.connect`) for `valkey`; `ContextTimeoutEnabled` and, for `valkey`, `RetryDelay` (the bound on `LOADING` above) and `DisableCache` are fixed by the relay.
  - Credentials: every key that carries one (`Password`, `Username`, `AuthCredentialsFn`, the credential providers,
    sentinel credentials). An inline secret in the bootstrap file stays impossible: use `password`, a secret reference.
  - Changes where or how it connects, or the topology (the master set and the sentinels have the `sentinel` section): `Sentinel` and `Standalone` (valkey), `MasterName`,
    `SentinelUsername`, `SentinelPassword` and `MaintNotificationsConfig` (redis; a server could hand the client
    another endpoint).
  - Replica reads: `ReplicaOnly`, `SendToReplicas`, `ReplicaSelector`, `ReadNodeSelector` (valkey), `ReadOnly`,
    `RouteByLatency`, `RouteByLatencyTolerance` and `RouteRandomly` (redis). Why: a lagging replica serves an older flag
    state, which the relay would deliver as a change, and the relay keeps the newest state.
  - Client-side caches (redis `ClientSideCache*`): a cached read can be older than the server state.
  - Unsafe sizes: `AutoPipelineOptions` and `CommandMetadata` (redis).
- **Ranges** (the full tables are in `valkeydial.ClientPolicy` and `redisdial.ClientPolicy`), for example valkey
  `RingScaleEachConn` 8 to 14 (the library default is 10), `PipelineMultiplex` 0 to 4, `ReadBufferEachConn` and
  `WriteBufferEachConn` 1 KiB to 1 MiB, `BlockingPoolSize` 1 to 256; redis `MinIdleConns` 0 to 64,
  `MaxIdleConns` and `MaxActiveConns` 0 to 256, `ReadBufferSize` and `WriteBufferSize` 1 KiB to 1 MiB. Why: the
  buffers of the largest allowed pool stay at 512 MiB.
- **A bad value can still fail later.** The relay cannot tell what the server accepts: a client name with a space, a
  `db` that the server does not have or `db` with a cluster endpoint fail when the client connects. The status then
  reads "store unavailable", with the cause in the log.
- **Pipelining.** `pipelining` is the setting for it. `disableAutoPipelining: true` is not "no pipelining": each call
  takes a connection of its own from the pool and behaves like `auto` when a connection fails. No key gives a client
  without background pipelining; `auto` is the least the library does.
- **Client-side caching.** The relay turns the valkey-go cache off (`DisableCache: true`: the lookups are never
  cached). `disableCache: false` needs a server with RESP3 and client tracking; with `alwaysRESP2` or without tracking
  the client refuses it.
- **The valid keys** are the fields of the pinned library version: [valkey-go v1.0.80 `ClientOption`](https://pkg.go.dev/github.com/valkey-io/valkey-go@v1.0.80#ClientOption)
  and [go-redis v9.24.1 `UniversalOptions`](https://pkg.go.dev/github.com/redis/go-redis/v9@v9.24.1#UniversalOptions).
  The schema describes the section as an open mapping; the decoder is the guard.
- **Verified** against the options that the relay hands to the client, against a client dialled with the smallest and
  the largest value of every range, and against a real Valkey and Redis in the integration tests.

## Connection settings

The settings of the `redis` connection are in [the configuration reference](bootstrap-config.md). A flag source adds two:

| Key | Default | Meaning |
|---|---|---|
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit). A read is one request and a listing is one request, whatever number of commands it sends |
| `flagFiles[].key`, `flagFiles[].prefix` | none | A flag file of the layout of GO Feature Flag: its name (ends in `.json`) and the prefix of its keys |

`keyPrefix`, `atomic`, `script` and `lookupTimeout` are for the segments only. `timeouts.connect`, `timeouts.read` and
`timeouts.write` bound each command. Each read and each listing is bounded at 30 seconds in all.

## If it does not work

Read the log of the relay, in this order:

1. `the store refuses the object (denied)`: the server refused the login or the command. It is `NOAUTH` (no password
   sent), `WRONGPASS` (a wrong password or user), `NOPERM` (the ACL of the user), or a certificate that is not trusted.
   Check, in this order:
   - the `password` and the `username` of the connection, and `tls` (a wrong CA is also this line);
   - the ACL of the user: `redis-cli ACL GETUSER <user>` shows the commands and the key patterns;
   - that the `prefix` is inside the key patterns of the user.
2. `the store could not be read now (error)` at every poll: the relay got no answer (a timeout or a lost connection), or the server answered `READONLY` or `CLUSTERDOWN`. The log does not say which. Two causes have a line of their own, on `redis` and on `valkey`:
   - `the server is still loading its dataset`: the server answered `LOADING`; wait for it to finish.
   - `the key kept changing while it was read`: a value changed at each read of one poll (four by default, `retry.attempts` on the connection); the writer is faster than the read, and the next poll tries again.

   Check that the `addresses` can be reached from the relay (`redis-cli -h <host> PING`), then that the server is up.
3. For a flag file of `flagFiles`, `flags redis/goff-flags.json: the store could not be read now (error)`: the same
   line, and also a value under the prefix that is not JSON. Look at the values: `redis-cli --scan --pattern 'goff:*'`,
   then `redis-cli GET <key>` for each.
4. A flag file of `flagFiles` that serves no flag: no key starts with the prefix, and the file is empty (`{}`), which is a valid state. Check the `prefix` and the database (`db`) with `redis-cli --scan --pattern 'goff:*'`.
5. Nothing is logged and the flag set never appears: its key is not in Redis, so the relay waits for it. Check the name
   with `redis-cli --scan --pattern 'flagsets/*'`, and the extension of the key.

A refused read is reported: the relay logs `the pass failed` with a reason, keeps the last good flag sets and tries
again at the next poll. The password, the user name and the content of a value are never written to a log, an error,
`/info`, `/readyz`, `/metrics` or a trace.

See the [runbook](runbook.md) for a store outage.

## Verified

- Against a real Redis 7 and a real Valkey 8 (the `docker` tests): the conformance suites of the object store and of the
  listing, the layout of GO Feature Flag with a prefix that holds glob characters, the ACL user of this page, and a
  password that changes while the relay runs.
- Against a stand-in for the protocol only: TLS (a trusted and an untrusted CA), a cluster, timeouts, `LOADING`, a
  server that closes the connection, and the relay as a whole (OFREP answers, a new key, a changed value, a key that goes
  away, the change stream).

## If you come from GO Feature Flag

The `redis` retriever of GO Feature Flag scans the keys under `redisPrefix` and builds one flag file from them, where
each key is a flag. Here that is `flagFiles`; and a plain key can hold a whole flag set file or flag file instead.

| `GO Feature Flag` | Semaphore |
|---|---|
| `kind: redis` | `connections.<name>.type: redis` |
| `redisOptions.addr` | `connections.<name>.addresses` (a list) |
| `redisOptions.username`, `redisOptions.password`, `redisOptions.db` | `username`, `password` (a secret), `db` |
| `redisOptions.tlsEnabled` | `tls.enable`, with `tls.caBundleFile` and `tls.serverName` |
| `redisPrefix` | `flagFiles[].prefix`, and `flagFiles[].key` for the name the source reads |

The relay differs from GO Feature Flag in these points:

- The prefix is literal (GO Feature Flag passes it as a pattern to the server).
- A key that is deleted while the relay reads is a flag that is gone (GO Feature Flag fails the read): the document is
  then the state after the delete.
- A key under the prefix that holds no string (a hash, a set) is left out (GO Feature Flag fails the read). The reason:
  the connection can serve the segments too, and the segments are kept in sets. A flag is always a string.
- A value is read in batches of 1000 keys, bounded as above. GO Feature Flag reads one key
  after the other and has no size limit.
- A value is compacted, and its fields keep their order (GO Feature Flag decodes it and encodes it again, which sorts the fields).
- The read stops after the time bound of one poll, and a value larger than the size limit of the relay is refused.

See [the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources) for every
key.
