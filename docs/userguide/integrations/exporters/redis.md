# Redis

Counts the use of each flag in Redis: a count for each flag and hour, a count for each flag and day, and the time of
the last use. Use it to find flags that nobody asks for any more.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  usage-store:
    type: redis
    addresses: ["redis.internal:6379"]
    password: {fromEnv: REDIS_PASSWORD}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  usage:
    kind: redis
    connection: usage-store
    eventType: usage
```

`eventType: usage` is required. The connection takes the options of the
[Redis flag source](../retrievers/redis.md#options).

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts of the window to the keys below
`keyPrefix`, in UTC. For a flag set `default`:

```text
semaphore:usage:{default}:h:2026-12-09T10     hash: flag key -> count of the hour
semaphore:usage:{default}:d:2026-12-09        hash: flag key -> count of the day
semaphore:usage:{default}:last                sorted set: flag key -> time of last use, in unix seconds
```

Several relay replicas add to the same keys, so the counts are the sum over all replicas. The keys are the same as
those of the [Valkey exporter](valkey.md).

## Read-only server and transaction size

- A flush is cut into transactions of at most 500 flags, each with its own marker. See [transaction size](valkey.md#transaction-size). Redis takes each transaction in its own round trip.
- A server that refuses writes with `READONLY` (a replica) puts the exporter in a read-only state, as on [a Global Datastore](valkey.md#global-datastore-multi-region): one warning, then one small transaction for each flush until a write works. A single-server or sentinel client also reads `ROLE` at the first connection: on a replica the first flush sends one transaction before the rest, and the read-only state and its warning come only when a write is refused with `READONLY` (a replica that accepts writes logs nothing); a cluster client does not read `ROLE`. `/info` shows `readOnly` and the metric `semaphore_exporter_read_only` is `1`. Point the connection at the primary and restart the relay.

## Reading it back

The usage routes of the relay read a `redis` exporter, and so does the Go package: see
[Reading usage](../../tracking/reading-usage.md). A relay reads with the connection of the exporter, so its user also
needs `HMGET`, `HSCAN`, `ZMSCORE`, `ZSCAN`, `ZSCORE`, `ZRANK`, `ZCOUNT`, `ZRANGE`, `ZRANGEBYSCORE` and `PING` on the
keys of `keyPrefix`. Reading needs Redis 6.2 or later (`ZMSCORE`).

- One read of the usage routes ends after 30 seconds at the latest, with the deadline error, whatever the server does. The bound is not a setting.
- The password is read when each connection is made, so a rotated password is picked up when a connection is made again. A `password` that reads as blank is refused with `password: secret cannot be resolved: the value is empty`.
  - With a `sentinel` section both passwords (the server's and the sentinel's) are read once, when the exporter is built.

In Go, the adapter `redisstore` makes the store for the `usage` package (it never closes the client; the calls are in [Reading usage](../../tracking/reading-usage.md#from-go)):

```go
import (
	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
)

func newReader(client redis.UniversalClient) (*usage.Client, error) {
	store, err := redisstore.New(client, redisstore.WithKeyPrefix("semaphore")) // the keyPrefix of the entry; without the option, the default
	if err != nil {
		return nil, err
	}
	return usage.New(store), nil
}
```

`redisstore.WithReadTimeout(d)` bounds each call of the store, all its round trips together; zero or less sets no bound. The relay uses 30 seconds. The bound reaches a read blocked in the socket only when the client was made with `ContextTimeoutEnabled: true`:

```go
client := redis.NewUniversalClient(&redis.UniversalOptions{
	Addrs:                 []string{"redis.internal:6379"},
	ContextTimeoutEnabled: true,
})
```

A client without it ends such a read at its own `ReadTimeout` (3 seconds by default), and with a `ReadTimeout` of `-1` never.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `redis` |
| `connection` | string | required | A `redis` connection; the exporter writes through it |
| `readConnection` | string | `connection` | A second `redis` connection that the usage routes of the ops port read through, for example a read-only replica; the same type is required, and a change shows in `pendingRestart` like one of `connection` |
| `eventType` | string | required | `usage` |
| `keyPrefix` | string | `semaphore:usage` | Starts every key; no braces |
| `hourlyBuckets` | boolean | `true` | `false` turns the hourly counts off |
| `dailyBuckets` | boolean | `true` | `false` turns the daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after its last use a flag stays in the last-use set; `0` never removes it |

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. The exporter also takes the
[settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

- Writes usage counters and expirations with `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE`, and `PERSIST`.
- Wraps each flag set in a transaction and checks transaction support with `MULTI`, `EXEC`, and `DISCARD`.
- Tracks lost transaction replies with short-lived delivery markers using `SET` and `GET` on `<keyPrefix>:v1:{<flagSet>}:m:*`.
  - If `SET` or `GET` is denied, the exporter logs a warning once and continues without delivery markers.
- Restrict the ACL user to the keys of `keyPrefix`.

## Limits

- Redis 6.2 or later is needed: `ZADD` with `GT` fails with `ERR syntax error` on older servers.
- Each flag set runs in its own transaction, sharing one cluster slot via `{flagSet}`.
  - When some flag sets fail transiently, committed sets are remembered so resends do not double-count them.
  - After 65,536 written records are remembered across retries, flag sets that fail three flushes in a row over at least a minute are dropped and counted in `Dropped`.
- Permanent per-command refusals (`NOPERM`, `WRONGTYPE`, `ERR`) drop only the refused command or flag set and increment `Dropped`. A use counts once in `Dropped` (and in `usageLost`), though it is in an hourly and a daily count: when only one of the two counts is refused (a key of another type), the use is still lost for that count and is counted once; when both are refused, it is counted once too.
  A refused command that carries no count (the expiry, the last-use key, the marker) loses nothing: the relay logs "the usage exporter runs without a command that the store refuses for good: no count is lost" with the command name, and `Dropped` stays as it was.
- A flush attempt the server does not answer ends at the attempt timeout (`30s` by default); the manager's retry budget and flush interval do not extend an individual attempt timeout.
- The connection must not set `maxRetries` (leave it out, or set `-1`): the exporter never lets the client send a transaction again, because a repeat after a read timeout would count twice. A lost answer is settled by the delivery marker. A connection with `maxRetries` of `0` or more is refused when the relay builds the exporter, with the key `connection.maxRetries` in the message.
- A connection of type `valkey` needs `kind: valkey`, and a connection of type `redis` needs `kind: redis`.

Next: [Notifiers](../notifiers/README.md).
