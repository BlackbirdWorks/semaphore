# Redis

Reads flag files from the string keys of a Redis server. The same connection can also serve
[dynamic segments](../../configure-flags/segments-dynamic.md).

## Example

```yaml
version: 2
connections:
  redis:
    type: redis
    addresses: ["redis.internal:6379"]
    username: semaphore
    password: {fromEnv: REDIS_PASSWORD}
flags:
  sources:
    - {connection: redis, prefix: flags/}
```

## What the server holds

One string key for each flag file. The key ends in `.yaml`, `.yml`, `.json` or `.toml`; the value is the file.

```shell
redis-cli -x SET flags/checkout.yaml < checkout.yaml
```

```yaml
# checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

To store one flag in each key instead, give the connection `flagFiles: [{key: flags.json, prefix: "flag:"}]` and read
`flags.json` with `key`. The flag name is the key without the prefix; the value is the flag as JSON.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `redis` |
| `addresses` | list of strings | required unless `sentinel` | `host:port`; several addresses make a cluster |
| `sentinel.masterName`, `sentinel.addresses` | string, list | none | Redis Sentinel instead of `addresses` |
| `username` | string | none | The login |
| `password` | secret | none | `fromEnv` or `fromFile` |
| `db` | integer | `0` | The database; not with a cluster |
| `cluster` | boolean | `false` | Marks a single address as a cluster endpoint |
| `tls.enable` | boolean | `false` | Turns TLS on |
| `tls.caBundleFile` | string | system roots | A PEM file; needs `tls.enable` |
| `tls.serverName` | string | none | Needs `tls.enable` |
| `timeouts.connect` | duration | `5s` | Time for one dial, at least `1s` |
| `timeouts.read` | duration | `3s` | At least `1s` |
| `timeouts.write` | duration | same as `read` | At least `1s` |
| `flagFiles[].key`, `flagFiles[].prefix` | string | none | One flag for each key, see above |
| `retry.attempts` | integer | `3` | Times a read of the keys is repeated after the first try when a value grew while it was read; `0` to `10` |
| `retry.backoff` | duration | none | Pause between two tries, up to `10s`; the pause ends when the pass is cancelled or out of time |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

`keyPrefix`, `atomic`, `script` and `lookupTimeout` are for segments only.

## When a value changes during a read

The relay asks for the length of the values first and then reads them. A value that grew in between makes it read the
keys again. By default it does that up to three more times, one after the other, and then the pass fails and the next poll
tries again. The `retry` block changes this on the connection:

```yaml
connections:
  cache:
    type: redis
    addresses: ["cache.internal:6379"]
    retry:
      attempts: 2     # tries after the first one; 0 turns them off
      backoff: 50ms   # pause between two tries; leave it out for none
```

The pause comes before each new try of a batch of up to 1000 keys, so the most it adds is the number of batches times `attempts` times `backoff`.
A pause ends at once when the pass is cancelled or runs out of time, and no new try starts after that. A read that is
already running ends at the deadline of the pass; a cancellation alone does not interrupt it, only the connection read
timeout does. Segments do not read this way and ignore `attempts` and `backoff`. The block is that re-read only: the retries of the client after a network error are `maxRetries`, a separate setting.

Two counters show it: `semaphore_flagsource_rereads_total` counts the reads that were repeated, and `semaphore_flagsource_rereads_exhausted_total` counts the reads that gave up after the last try (the log line `the key kept changing while it was read`, described under "How changes are picked up"). A rising `semaphore_flagsource_rereads_total` means writers change the flag set faster than the relay reads it: raise `attempts` or add `backoff`.

## Credentials and permissions

The relay only reads, with `SCAN`, `STRLEN`, `GETRANGE` and `EXISTS`, and for a `flagFiles` entry also with `MULTI`, `EXEC`, `ZCARD`, `ZRANGEBYSCORE`, `TIME` and `ROLE` (it reads the sorted set `<prefix>:updated`, which the key pattern must cover):

```shell
redis-cli ACL SETUSER semaphore on '><password>' '~flags/*' -@all +ping +getrange +strlen +exists +scan +multi +exec +zcard +zrangebyscore +time +role
```

Without `+multi +exec +zcard +zrangebyscore +time` a flag file is still read, in full at every poll, and the relay logs an error once; it does not send the refused commands again for 10 minutes. Without `+role` the index still works, but the relay cannot tell a primary from a replica: [every read may lag](#a-replica-that-lags).

Keep every `prefix` inside the key patterns of the user. A single server needs nothing more. For a cluster, add
`+cluster|slots` to the line.

## How changes are picked up

The relay scans the prefix at every `flagSets.pollInterval`; it does not subscribe to anything. A value is
loaded again only when its content changed.

A server that answers `LOADING` (it is still loading its dataset after a restart) is not an error of your setting: the
relay logs that the server is still loading its dataset, keeps the flags it serves and reads again at the next poll. A key that changes at every read of a poll (four by default, see `retry.attempts`) is logged as
`the key kept changing while it was read`: the flags stay as they were and the next poll reads it again.

### Read only what changed

A `flagFiles` entry is read faster when its prefix has a sorted set `<prefix>:updated`, which a writer keeps. It works as for [Valkey](valkey.md#how-changes-are-picked-up), and the same code reads both:

- With the set, a poll where nothing changed is one small transaction on the set, and only keys whose time changed are read.
- A full read takes the keys from the members of the set, at the start and every 10 minutes. A key under the prefix that the set does not list is still served (found by a `SCAN` once at the start and then once each hour, with a warning).
- Without the set, the relay logs once that it scans the whole database, and reads every value at every poll.
- The key `<prefix>:updated` is never a flag. A string at that key is no set: the file is read in full at every poll and one error is logged until the key is removed.

### Writing the index

The relay never writes the set: the writer keeps it. Give the member the time of the server (`TIME`) as score, in milliseconds. Two ways, both with the prefix `{goff}:` in this example (the flag key is `{goff}:new-checkout`, the set is `{goff}::updated`).

One script, atomic. The hash tag keeps the key and the set in one slot of a cluster; without it the script fails with `CROSSSLOT`. On a cluster, run the command with `-c` so the CLI follows a `MOVED` answer:

```lua
-- KEYS[1] flag key, KEYS[2] set key (prefix .. ":updated"), ARGV[1] value ("" deletes), ARGV[2] member (the key)
if ARGV[1] == "" then
  redis.call("ZREM", KEYS[2], ARGV[2]); redis.call("DEL", KEYS[1])
else
  local t = redis.call("TIME")
  redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2])
  redis.call("SET", KEYS[1], ARGV[1])
end
return 1
```

```shell
redis-cli --eval write.lua '{goff}:new-checkout' '{goff}::updated' , "$(cat new-checkout.json)" '{goff}:new-checkout'
```

Or two commands, always in this order:

- Write: `ZADD` the member (score from `TIME`), then `SET` the key.
- Delete: `ZREM` the member, then `DEL` the key.

The other order (`SET` then `ZADD`, or `DEL` then `ZREM`) is not supported: a poll does not see the change until the next full read, up to 10 minutes later.

A writer that stops between the two commands leaves one of two states:

- A member with no key: a new flag is not served, and the relay logs a warning once.
- A key with no member: a deleted flag is gone at once.

Do not give the flag keys a TTL, and use `noeviction` (or a volatile policy with no TTL on them). A key that disappears while its member stays is seen at the next full read, up to 10 minutes later.

### A replica that lags

The relay asks the server for its role in the same transaction as the read (`ROLE`, no extra round trip).

- **A primary answers:** the read is the current state. A flag deleted on the primary is gone at the next poll.
- **A replica answers (or the user may not run `ROLE`):** a read that is older than what the relay already serves never takes flags back. This is a replica that lags, or a failover to a node that is behind.
  - The flags the relay holds stay served; nothing is removed or reverted on the word of such a read, and newer flags are added.
  - A flag the relay removed does not come back from such a read at the version it had, or an older one. A flag written again after the delete (a newer update time) is served at once. The relay remembers up to 10,000 removed flags per flag file, and forgets each one after the 30 seconds below.
  - Every poll reads the whole prefix until the server has caught up. The relay logs one warning at the start of the episode and one line at its end.
  - After 30 seconds of such reads the relay takes the state of the server as it is. This is the way out for a store that was reset on purpose (a restored backup), and for a deleted flag that was the newest one: behind a replica it is gone after 30 seconds.
- **A relay that always reads from a replica** (a reader endpoint) never gets a primary read, so a deleted flag goes by these rules:
  - Deleting a flag that is not the newest one: gone at the next poll.
  - Deleting the newest flag: gone about 30 seconds later (plus one poll). A write of any newer flag ends the wait at once.
  - The 30 seconds are fixed; they cannot be set.
  - During them every poll reads the whole prefix, so a large prefix costs a full read for each poll for that time.
- A replica that is promoted (or detached with `REPLICAOF NO ONE`) answers as a primary: the relay takes its state at once, even if it lacks writes the old primary had. That is a loss of writes in the server, not something the relay can see.
- `/info` shows it for each `flagFiles` entry: `staleFullReads` counts the reads that were older, and `lagging` is `true` while an episode lasts.

### What `/info` shows

For each `flagFiles` entry that was read, `/info` lists under `incremental` the counters of its reads, with no keys and no flag content:

| Field | Meaning |
|---|---|
| `fullReads`, `deltaReads` | Reads of the whole prefix, and reads of only the changed keys |
| `lastFullReason` | Why the last full read happened: `first`, `mismatch`, `noUpdateTime`, `backstop`, `reconcile`, `noCount` or `deltaUnavailable` |
| `deltaUnavailable` | `true` while the server cannot answer the delta (the index is missing or refused): every read is a full read |
| `countOffset`, `unreconciled` | The set and the keys differ by a constant (a member with no key): `unreconciled` is `true` and the flags served are the keys that exist |
| `unreadableItems` | Keys whose value cannot be read as a flag now; the flag keeps its last good definition |
| `staleFullReads`, `lagging` | Full reads that were older than what the relay holds, and `true` while the last one was (see above) |
| `fullRereads` | Full reads done again because the keys and the set disagreed while it read; a count that keeps rising is a store whose keys and members differ |

### What is not verified

- Verified against real servers:
  - Valkey 8 and Redis 7: one node, a user with the restricted ACL, a concurrent writer, a string at the set key.
  - Redis 8 and Valkey 9 with the go-redis store.
  - A real Valkey cluster of three primaries: a prefix with a hash tag by script, one without by two commands.
- Not verified on a real server: eviction under `maxmemory` (only a manual `DEL`), a failover with asynchronous replication, a slot migration during a full read.

## Limits

- A listing reads every value under its prefix at each poll: keep the prefix to flag files and the database small.
- A key without one of the four extensions is refused.

Next: [Valkey](valkey.md).
