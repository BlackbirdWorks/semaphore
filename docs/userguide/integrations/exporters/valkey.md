# Valkey

Counts the use of each flag in Valkey or Redis: a count for each flag and hour, a count for each flag and day, and the
time of the last use. Use it to find flags that nobody asks for any more.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  usage-store:
    type: valkey
    addresses: ["valkey.internal:6379"]
    password: {fromEnv: VALKEY_PASSWORD}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  usage:
    kind: valkey
    connection: usage-store
    eventType: usage
```

`eventType: usage` is required. The connection takes the options of the [Valkey flag source](../retrievers/valkey.md#options).

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts of the window to the keys below
`keyPrefix`, in UTC. For a flag set `default`:

```text
semaphore:usage:{default}:h:2026-12-09T10     hash: flag key -> count of the hour
semaphore:usage:{default}:d:2026-12-09        hash: flag key -> count of the day
semaphore:usage:{default}:last                sorted set: flag key -> time of last use, in unix seconds
```

Replicas add to the same keys, so the counts are the sum over all replicas. Read them through the usage routes of the ops
port and the `sdk/v1/usage` Go package: see [reading usage](../../tracking/reading-usage.md).

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `valkey` |
| `connection` | string | required | A `valkey` connection |
| `eventType` | string | required | `usage` |
| `keyPrefix` | string | `semaphore:usage` | Starts every key; no braces |
| `hourlyBuckets` | boolean | `true` | `false` turns the hourly counts off |
| `dailyBuckets` | boolean | `true` | `false` turns the daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after its last use a flag stays in the last-use set; `0` never removes it |

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. See [the settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The relay sends `MULTI`, `EXEC`, `DISCARD`, `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE`, `PERSIST`, `SET` and
`GET` (a marker key for each flag set and relay). This user may run only these, on the default `keyPrefix` keys:

```text
ACL SETUSER relay on >change-me ~semaphore:usage:* -@all +multi +exec +discard +hincrby +expireat +zadd +zremrangebyscore +persist +set +get
```

- `MULTI` and `DISCARD` run once per flush first; a server that refuses `MULTI` gets nothing. Upgrading from a version without markers: grant `SET` and `GET`, or the relay can count twice after a lost answer.
- Tested with Valkey 9 and Redis 8 (the line above runs on Valkey 9). `ZADD ... GT` needs Redis 6.2 or newer.

## Password

- The password file is read again at every new connection, so a rotated password is picked up on reconnect. With
  `sentinel` set the passwords are read once, at start: a rotation needs a restart. An empty password file is an error.

## Limits

- A failed login (`WRONGPASS`, `NOAUTH`), a refused `MULTI` or `EXEC`, a full store and any unknown error fail the
  flush. The relay keeps the counts and tries again. A password rotation can lose counts if `retry.onExhausted` is
  `drop`, if the outage fills the event store, or if a failing set is dropped at the memory limit (below).
- A command refused for good before the set runs (a missing permission, an unknown command) drops all counts of that
  flag set in that flush; a key of another type loses only that command's count. A warning gives the error code.
- The `MULTI` check goes to one node. If a node refuses `MULTI` later (another node, or a permission change), its set
  runs without a transaction: applied commands count once, failed ones are lost and counted.
- A flush the server does not answer ends at its deadline: `30s`, or the flush interval or retry budget if longer. A stop of
  the relay can end it sooner. That set goes last in the next flush. One flag set is one cluster slot: a busy set loads one node.

## After a failed flush

- A failed flush is sent again whole, skipping written records. A batch the relay ends (`onExhausted: drop`) is forgotten.
- It remembers up to 65,536 written records. A set that failed stays for the resend until it failed three flushes in a
  row, the first over a minute ago. A flush that ended before it sent a set does not count against it. Over that memory
  such a set is dropped: its counts go to `Dropped` and a warning logs it. Healthy sets are never held back. The memory
  may pass the limit, but not the batch (`MaxQueuedEvents`); a record that left the queue is forgotten.
- If `MULTI` is refused after the first check, the commands run without it; the third flush over the limit ends the batch.
- Counts can be too high after a transaction the server runs late (its marker was read as absent), a restart or reload
  between a failed flush and its resend, or a server that evicts markers early: use `noeviction`.
- A lost `EXEC` answer whose marker is read as absent more than 110 minutes after the send (the marker lives 2 hours), or a
  set dropped at the limit, may be on the server: it is not sent again, goes to `Dropped`, and the warning counts it.

Next: [Notifiers](../notifiers/README.md).
