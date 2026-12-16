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

The exporter also writes one small key, `semaphore:usage:v1:retention`, once when the exporter starts (once for each
exporter instance, not again after a reconnect), never in a flush. It holds a JSON note with the version, the retention
of each kind in seconds and the time of writing (UTC). A reader that is told to use it learns how long counts are kept;
see [reading usage](../../tracking/reading-usage.md). A failed write (for example on a read-only replica) is one warning
in the log and the export goes on; the note then stays missing until the relay restarts, and a reader behaves as without
a note. If two relays with different retentions use one `keyPrefix`, the last writer wins. Turning the exporter off
leaves the note in place. The key is under `keyPrefix`, so the key pattern of the ACL below covers it (the exporter
needs `SET`, the reader `GET`).

Replicas add to the same keys, so the counts are the sum over all replicas. Read them through the usage routes of the ops
port and the `sdk/v1/usage` Go package: see [reading usage](../../tracking/reading-usage.md).

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `valkey` |
| `connection` | string | required | A `valkey` connection; the exporter writes through it |
| `readConnection` | string | `connection` | A second `valkey` connection that the usage routes of the ops port read through; see [Global Datastore](#global-datastore-multi-region) |
| `eventType` | string | required | `usage` |
| `keyPrefix` | string | `semaphore:usage` | Starts every key; no braces |
| `hourlyBuckets` | boolean | `true` | `false` turns the hourly counts off |
| `dailyBuckets` | boolean | `true` | `false` turns the daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after its last use a flag stays in the last-use set; `0` never removes it |

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. See [the settings every exporter takes](README.md#settings-every-exporter-takes).

## Global Datastore (multi-region)

On an ElastiCache Global Datastore only the primary region's cluster takes writes. A cluster in another region is a
read-only replica and refuses every write with `READONLY`.

- Reads (flags, segments) use the cluster of the region of the relay, through their own connection.
- The usage exporter writes, so its connection must name the primary region's endpoint.

```yaml
version: 2
connections:
  local-valkey:
    type: valkey
    addresses: ["local.example.internal:6379"]
    tls: {enable: true}
    password: {fromEnv: LOCAL_VALKEY_PASSWORD}
  primary-valkey:
    type: valkey
    addresses: ["primary.example.internal:6379"]
    tls: {enable: true}
    password: {fromEnv: PRIMARY_VALKEY_PASSWORD}
flags:
  sources:
    - {connection: local-valkey, prefix: flags/}
exporters:
  usage:
    kind: valkey
    connection: primary-valkey
    eventType: usage
```

By default the usage routes of the ops port read with the connection of the exporter too, so a relay in a secondary
region reads usage from the primary region. Name the cluster of the region of the relay in `readConnection` to read
the counters locally, and keep `connection` for the writes:

```yaml
exporters:
  usage:
    kind: valkey
    connection: primary-valkey       # the exporter writes here
    readConnection: local-valkey     # the usage routes read here
    eventType: usage
```

- `readConnection` must name a connection of the same type (`valkey` for this kind). Unset, or the name of `connection`, keeps the single connection.
- The reader sends read commands only (`GET` of the retentions note, `HMGET`, `HSCAN`, `ZMSCORE`, `ZSCAN`, `ZRANGEBYSCORE`, `ZRANGE`, `ZCOUNT`, `ZSCORE`, `ZRANK`), so a read-only replica answers it. The reader has its own client, closed when the reader closes; the exporter's client is separate.
- A change of `readConnection` is a change of the `exporters` setting: it shows in `pendingRestart` in `/info` and applies at the next start, like a change of `connection`.
- Verified against a real Valkey primary with a read-only replica: the exporter wrote to the primary, and the reader answered from the replica while the primary was not asked for the counts. How long the replica takes to hold a write is not tested here.

### When the connection is read-only

The relay finds out in one of two ways:

- At the first connection: it sends one `ROLE` and a reply of `slave` or `replica` makes the first flush send one transaction before the rest. A replica can accept writes (`replica-read-only no`), so the exporter is read-only, with its warning, only when that transaction is refused with `READONLY`; if it commits, the rest goes at once and nothing is logged. A real read-only replica costs one transaction and the warning comes before the full flush.
  - It skips this check on a cluster-mode client: the node that answers is not the node a key goes to. There it finds out at the first refused write.
  - A store that refuses `ROLE` (`NOPERM`, a managed service without the command) is not an error: the check is skipped, and the first refused write tells.
- At a write: the server answers `READONLY`. The check that runs first (`MULTI`) also works on a replica.

What it does while the connection is read-only:

- One warning from the exporter: the connection points at a read-only endpoint. One line when a write works again.
- The pipeline logs one line for the failure (`class=readOnly`) when it starts and one when the exporter exports again, not one for each flush.
- Each flush sends one small transaction (the first 500 flags of one flag set) and stops if it is refused again.
- The first write that the server accepts ends the state. Then the flush goes on as usual.
- The relay stays ready and serves flags: a read-only exporter does not make it unready.

What you see:

- `/info`, `events.exporters[]`: `"readOnly": true` and `"lastError": "readOnly"`, with `queued` growing.
- `/metrics`: `semaphore_exporter_read_only{exporter="...",kind="valkey"}` is `1`.

The counts wait in the queue of the exporter:

- It holds `4 x maxEventInMemory` events (400,000 by default, one event for each flag and window, so about 40 windows of 10,000 flags). Past that, `overflowPolicy` decides (`dropNewest` by default) and the dropped events are counted in the dropped events of the exporter.
- With `retry.drop: true` nothing waits: the batch is dropped as `retry_exhausted` after the attempts of each flush. A read-only period then loses counts at once. Keep the default (`retry.onExhausted: keep`) for this exporter.

After a promotion, the old primary is a replica: the exporter reports it as above. Change `addresses` of the exporter's
connection to the new primary and restart the relay. A reload (`SIGHUP`) does not apply a changed connection or
exporter: the change shows in `pendingRestart` in `/info`. Connections that serve reads need no change.

## Transaction size

A flush is cut into transactions of at most 500 flags each (about 1,000 commands with hourly and daily counts). The
server serves other clients between two transactions, so no flush blocks it for long.

- A flag set of 10,000 flags is 20 transactions, sent eight to a round trip.
- Each transaction has its own marker, so a lost answer is settled for each transaction alone and no count is added twice.
- A transaction that failed is sent again; the ones that were applied are not.
- Several marker keys exist for a big flag set (one for each transaction and relay); they expire after 2 hours.

## Credentials and permissions

The relay sends `MULTI`, `EXEC`, `DISCARD`, `HINCRBY`, `EXPIREAT`, `ZADD`, `ZREMRANGEBYSCORE`, `PERSIST`, `SET` and
`GET` (a marker key for each flag set and relay). This user may run only these, on the default `keyPrefix` keys:

```text
ACL SETUSER relay on ><password> ~semaphore:usage:* -@all +multi +exec +discard +hincrby +expireat +zadd +zremrangebyscore +persist +set +get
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
  flag set in that flush; a key of another type loses only that command's count. A use is in an hourly and a daily count and
  is lost once in `Dropped` (and `usageLost`) when either count, or both, is refused. A warning gives the error code.
  A refused command that carries no count (the expiry, the last-use key, the marker) is skipped and logs "the usage exporter runs without a command that the store refuses for good: no count is lost", with the command name and the error code; "drops counts" is logged only when counts were lost (`exporter/kvusage/state.go:370`).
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
