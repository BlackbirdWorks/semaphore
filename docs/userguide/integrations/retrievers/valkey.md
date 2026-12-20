# Valkey

Reads flag files from the string keys of a Valkey server. It works like [Redis](redis.md). The same connection can also serve
[dynamic segments](../../configure-flags/segments-dynamic.md).

## Example

```yaml
version: 2
connections:
  valkey:
    type: valkey
    addresses: ["valkey.internal:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
flags:
  sources:
    - {connection: valkey, prefix: flags/}
```

## What the server holds

One string key for each flag file. The key ends in `.yaml`, `.yml`, `.json` or `.toml`; the value is the file.

```shell
valkey-cli -x SET flags/checkout.yaml < checkout.yaml
```

```yaml
# checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

`flagFiles` stores one flag in each key, as for Redis.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `valkey` |
| `addresses` | list of strings | required unless `sentinel` | `host:port`; a cluster is found by the client |
| `sentinel.masterName`, `sentinel.addresses` | string, list | none | Valkey Sentinel instead of `addresses` |
| `username` | string | none | The login |
| `password` | secret | none | `fromEnv` or `fromFile` |
| `db` | integer | `0` | The database; not with a cluster |
| `tls.enable` | boolean | `false` | Turns TLS on |
| `tls.caBundleFile` | string | system roots | A PEM file; needs `tls.enable` |
| `tls.serverName` | string | none | Needs `tls.enable` |
| `timeouts.connect` | duration | `5s` | Time for one dial |
| `timeouts.io` | duration | `1s` | Read and write timeout, `1s` to `1m` |
| `pipelining` | string | `auto` | `auto` or `always` |
| `forceSingleClient` | boolean | `false` | One address only; skips the cluster probe |
| `retry` | block | absent | A block that is present, even `retry: {}`, lets the client send a failed read again after a network error, for every use of the connection; `retry: true` and `retry: false` are refused. The two keys below set the re-read of the flag keys only; `attempts: 0` turns both off |
| `flagFiles[].key`, `flagFiles[].prefix` | string | none | One flag for each key |
| `retry.attempts` | integer | `3` | Times a read of the keys is repeated after the first try when a value grew while it was read; `0` to `10`; `0` also turns off the client's retry of a failed read |
| `retry.backoff` | duration | none | Pause between two tries, up to `10s`; the pause ends when the pass is cancelled or out of time |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## When a value changes during a read

The relay asks for the length of the values first and then reads them. A value that grew in between makes it read the
keys again. By default it does that up to three more times, one after the other, and then the pass fails and the next poll
tries again. The `retry` block changes this on the connection:

```yaml
connections:
  cache:
    type: valkey
    addresses: ["cache.internal:6379"]
    retry:
      attempts: 2     # tries after the first one; 0 turns them off
      backoff: 50ms   # pause between two tries; leave it out for none
```

The pause comes before each new try of a batch of up to 1000 keys, so the most it adds is the number of batches times `attempts` times `backoff`.
A pause ends at once when the pass is cancelled or runs out of time, and no new try starts after that; a read that is
already running ends with the pass as well. Segments do not read this way and ignore `attempts` and `backoff`.

Two counters show it: `semaphore_flagsource_rereads_total` counts the reads that were repeated, and `semaphore_flagsource_rereads_exhausted_total` counts the reads that gave up after the last try (the log line `the key kept changing while it was read`, described under "How changes are picked up"). A rising `semaphore_flagsource_rereads_total` means writers change the flag set faster than the relay reads it: raise `attempts` or add `backoff`.

The `retry` block has three states:

| You write | Client retry after a network error | Re-read of changed values |
| --- | --- | --- |
| no `retry` (or `retry:` with no value) | off | 3 tries, no pause |
| `retry: {}` or any block with `attempts` above 0 | on | `attempts` tries (default 3), `backoff` between them |
| `retry: {attempts: 0}` | off | none |

The client retry covers every use of the connection: flags, segments and exporters. valkey-go takes no count and no
pause for it, so `attempts` and `backoff` govern the re-read above only. `retry: true` and `retry: false` are refused:
write a block, or leave it out.

## Credentials and permissions

The relay only reads, with `SCAN`, `STRLEN`, `GETRANGE` and `EXISTS`, and for a `flagFiles` entry also with `MULTI`, `EXEC`, `ZCARD`, `ZRANGEBYSCORE`, `TIME` and `ROLE` (it reads the sorted set `<prefix>:updated`, which the key pattern must cover):

```shell
valkey-cli ACL SETUSER semaphore on '><password>' '~flags/*' -@all +ping +getrange +strlen +exists +scan +multi +exec +zcard +zrangebyscore +time +role
```

Without `+multi +exec +zcard +zrangebyscore +time` a flag file is still read, in full at every poll, and the relay logs an error once; it does not send the refused commands again for 10 minutes. Without `+role` the index still works, but the relay cannot tell a primary from a replica: [every read may lag](#a-replica-that-lags).

A single server needs nothing more. For a cluster, add `+cluster|slots` to the line.

## How changes are picked up

The relay reads the prefix of a `flagFiles` entry at every `flagSets.pollInterval`. A value is loaded again only when its content changed.

A key that changes at every read of a poll (four by default, see `retry.attempts`) is logged as `the key kept changing while it was read`: the flags stay as they were and the next poll reads it again.

A server that answers `LOADING` (it is still loading its dataset after a restart) is not an error of your setting. `/info`
says `the store could not be read now (the server is still loading its dataset)`. The relay keeps the flags it serves and
reads again at the next poll.

### The index: a sorted set `<prefix>:updated`

A prefix that has the sorted set `<prefix>:updated` (a writer keeps it: its members are the flag keys, its scores the time of the change) is read from that set:

- A poll where nothing changed is one small transaction on the set.
- A full read (at the start, and every 10 minutes as a backstop) takes the flag keys from the members of the set and reads those keys, in batches. It costs the number of flags, not the number of keys of the database. Segments of the `keys` layout (one key for each member, possibly millions) can share the database.
- **A key the set does not list is still served.** Once at the start and then once each hour the relay runs one `SCAN MATCH <prefix>*` over the database (the drift scan) to find keys under the prefix with no member. It serves them, and it logs a warning with their number (`keys under the prefix have no member in the sorted set`). Add them to the set (`ZADD`) so that a poll sees their changes; until then every poll reads the whole file.
  - A key that the writer lists is seen within a poll.
  - A key that nobody lists is seen at the next full read after the hour of the last drift scan: up to one hour plus the interval between full reads (10 minutes) after it was written.
  - A deleted key is gone at the next read, listed or not. A member whose key is gone is not served, and the relay logs once that the set and the keys differ.
  - To add a flag, add its member first (with the time of the server), then its key (the writer rule is in the package documentation of `keysync`).
- Every command of the read is a read command, so a read-only replica serves it (the secondary region of a Global Datastore).

The key `<prefix>:updated` is never a flag. A flag that once had that name (a string at the key) is no flag any more, and
the string is no set: the file is read in full at every poll and one error is logged until you remove the key. Check for
such a key before you add the set to a prefix that is in use.

A value that is not JSON keeps the last good definition of its flag (a flag with none is absent on a cold start). The relay
serves the rest of the file, logs one warning with the number of such keys and one info line when they read well again.
A rewrite is seen at the first poll that runs after its `SET` and no more than 2 minutes after its `ZADD`.

- A `SET` that lands within 2 minutes of its `ZADD`, with a poll in that time after it, shows at that poll.
- A rewrite that misses this (the `SET` is later, or no poll runs in the 2 minutes after it) waits for the next full read.
  - Why: a poll skips a key whose score is more than 2 minutes old and did not change since the last read.

### A prefix with no index

A prefix without the set is found by `SCAN MATCH <prefix>*` over the **whole database**, at every poll, and every value under it is read again. The relay says so once in the log (`the prefix has no sorted set <prefix>:updated ... by a SCAN of the whole database`). The cost is every key of the database, every poll: keep such flags in a database of their own (`db`), or let the writer keep the sorted set. Verified against a real Valkey: with 200 flags and 100,000 other keys the first read of an indexed prefix sent the `SCAN` of the drift scan (at least 100 calls, one for each 1,000 keys) and a full read 10 minutes later sent none, and the read with no index sent that many at every full read.

The relay does not build the index. There is no command that builds it from existing keys: have the writer keep it, or add the members once with `ZADD <prefix>:updated <unix milliseconds> <flag key>` for each key.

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
valkey-cli --eval write.lua '{goff}:new-checkout' '{goff}::updated' , "$(cat new-checkout.json)" '{goff}:new-checkout'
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

- A listing reads every value under its prefix at each poll: keep the prefix to flag files.

Next: [Flag file format](../../configure-flags/create-flags.md).
