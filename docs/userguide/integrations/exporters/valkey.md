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

Several relay replicas add to the same keys, so the counts are the sum over all replicas. The counts are read through
the usage routes of the ops port and the `sdk/v1/usage` Go package: see [reading usage](../../tracking/reading-usage.md).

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

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. The exporter also takes the
[settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The relay writes with `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE` and `PERSIST`. Restrict the user to the keys of
`keyPrefix`.

## Password

- The password file is read again at every new connection, so a rotated password is picked up on reconnect.
- With `sentinel` set the passwords are read once, when the client starts: a rotation needs a restart.
- An empty password file (or one with only spaces) is an error, not "no password".

## Limits

- Each flag set is written in one `MULTI`/`EXEC`, and a set that the server committed is not sent again. A set that
  fails in a way that may pass is sent again once in the same flush.
- A failed login (`WRONGPASS`, `NOAUTH`), a refused `MULTI` or `EXEC`, a full store and any error the relay does not
  know fail the flush. The counts stay with the relay and go out with the next flush, so a password rotation loses
  nothing.
- A command on a key that the server refuses for good (a key of another type, a missing permission) is dropped, not sent
  again; its counts are lost, a warning with the error code tells when it starts, and the exporter counts them.
- A flush that fails after some sets were committed is sent again whole; the relay skips the records that were
  written, so they count once (the relay keeps up to 65,536 records for that, and forgets them when it restarts). A case left is a connection that breaks while the server runs `EXEC` (the relay
  cannot know if it applied): counts can then be too high.
- A flush that the server does not answer ends after `30s`.
- All the keys of one flag set are in one cluster slot, so a very busy flag set loads one node.

Next: [Notifiers](../notifiers/README.md).
