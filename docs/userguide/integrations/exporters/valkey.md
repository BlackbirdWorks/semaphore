# Valkey

Counts the use of each flag in Valkey or Redis: a count for each flag and hour, a count for each flag and day, and
the time of the last use. Use it to find flags that nobody asks for any more.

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

`eventType: usage` is required. The connection takes the options of the
[Valkey flag source](../retrievers/valkey.md#options).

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

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. See also the
[settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The relay sends these commands: `MULTI`, `EXEC`, `DISCARD`, `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE` and
`PERSIST`. Restrict the user to the keys of `keyPrefix`.

- `MULTI` and `DISCARD` run once per flush, before any count is sent. Without `MULTI` the flush fails and sends
  nothing; the relay logs a warning and keeps the counts for the next flush.
- Tested with Valkey 9 and Redis 8. `ZADD ... GT` needs Redis 6.2 or newer, so an older server cannot be used.

## Password

- The password file is read again at every new connection, so a rotated password is picked up on reconnect.
- With `sentinel` set the passwords are read once, at start: a rotation needs a restart.
- An empty password file (or only spaces) is an error, not "no password".

## Limits

- Each flag set is written in one `MULTI`/`EXEC`; a committed set is not sent again. A set that fails in a way that
  may pass is sent again once in the same flush.
- A failed login (`WRONGPASS`, `NOAUTH`), a refused `MULTI` or `EXEC`, a full store and any unknown error fail the
  flush. The counts stay with the relay and go out with the next flush, so a password rotation loses nothing.
- A set that the server refuses for good is dropped as a whole and counted.
  - Refused for good: a missing permission on a command, a key of another type, a command the server does not know
    (a server that is too old). All counts of that flag set in that flush are lost, not one command's.
  - A warning with the error code tells when it starts; the exporter counts what it lost.

- A flush that the server does not answer ends after `30s`.
- The keys of one flag set share one cluster slot, so a very busy flag set loads one node.

## After a failed flush

- A flush that fails after some sets were committed is sent again whole; the relay skips the records already written,
  so they count once.
- It remembers up to 65,536 written records. Past that it holds the next flag sets back (not written, the flush
  fails) until a clean flush clears the memory. Nothing counts twice; counts arrive later. A warning and a note log it.
- Two cases can count too high:
  - A connection breaks while the server runs `EXEC` (the relay cannot know if it applied).
  - The relay restarts, or a configuration reload rebuilds the exporter, between a failed flush and its resend: the
    memory is gone and the part that was written counts again.

Next: [Notifiers](../notifiers/README.md).
