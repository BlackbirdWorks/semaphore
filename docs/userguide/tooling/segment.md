# Segment

`semaphore-cli segment` writes the members of a [dynamic segment](../configure-flags/segments-dynamic.md) in a Valkey,
Redis or DynamoDB store. The relay only reads them. It reads the connection from the bootstrap file and the key and version key
from the segment definition, so you do not type them again.

`relay.yaml` is the bootstrap file with a `redis` or `valkey` connection, and `segments.yaml` holds the definition. Both
are shown in [dynamic segments](../configure-flags/segments-dynamic.md). `vip-ids.txt` has one id for each line.

```shell
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment vip --from vip-ids.txt
```

Write only what differs, and see the plan first:

```shell
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment vip --from vip-ids.txt --diff --dry-run
```

```text
segment: vip
operation: import
read: 3
accepted: 3
added: 2
removed: 1
unchanged: 1
duplicates: 0
dry run: nothing written
```

## Commands

| Command | What it does |
|---|---|
| `import` | Make the members the ids of a file, standard input (`-`) or S3. See [Import](#import) |
| `sync` | Keep the segment in step with an S3 object or prefix. It imports when the source changes. Takes `--diff` |
| `add <id>...` | Add ids. Ids can also come from `--from` |
| `remove <id>...` | Remove ids |
| `stat` | Show whether the segment exists, its member count, version, time to live and the metadata |
| `bump` | Announce the segment again: write its version key (relays read the set, or drop cached answers) and count the metadata up |

`add` and `remove` read a big `--from` file as a stream: batches of `--batch-size` ids, `--concurrency` of them at once,
and no lock while they run. Run the command again after a failure, every batch can be repeated.

```shell
semaphore-cli segment add --config relay.yaml --segments segments.yaml --segment vip --from vip-ids.txt --batch-size 5000 --concurrency 8 --verbose
```

`add`, `remove` and `bump` follow the mode of the segment, as the [Go package](../configure-flags/segments-sdk.md) does:

- A `snapshot` segment with `version.key` is announced after the change: the version key gets a new value.
- A `lookup` segment never gets a version key written by `add`, `remove` or `import`. The change raises the metadata
  version, and a relay on Valkey or DynamoDB whose definition declares no `version` drops the cached answers of that segment within one
  interval. A relay that watches a `version.key` of the segment does not see the change until `bump` writes it, and
  waits for the cache time (`lru.ttl`) until then.
- Each change records the metadata (see `stat` below).

`bump` is an explicit action and has its own rules:

- A `snapshot` or `lookup` segment with `version.key`: it writes the version key (a relay that watches it drops its
  cached answers at once) and counts the metadata up.
- A `lookup` segment without `version.key`: no relay watches a key for it. `bump` then only repairs the metadata, when
  a change was left pending, no record exists or the record cannot be read (it is rewritten). Otherwise the CLI refuses it: nothing to write. After a hand edit of
  such a segment, call `Writer.Bump` of the [Go package](../configure-flags/segments-sdk.md): it counts the metadata up
  and the relays that follow the metadata (Valkey, DynamoDB) drop their cached answers; Redis relays wait for the cache time.
- A `snapshot` segment without `version.key`: it counts the SDK metadata version up (a new `updatedAt`) and prints a note.
  Relays that follow the metadata version of such a segment pull its members again within their refresh interval. Use it
  after a hand edit of the members (an `SADD` by an operator).

## Import

| Segment | Command | What it does |
|---|---|---|
| `set` layout | `import` | Replaces the whole set in one atomic step (a temporary key, then `RENAME`). The version key, when the definition has one, is written once |
| `set` layout | `import --diff` | Reads the store, writes only the difference. `lookup`: in place. `snapshot`: in place, or the atomic swap when half or more of the ids change, then one announcement |
| `keys` layout | `import` | Always the difference, in place (there is no set to swap) |

- `--dry-run` with the difference (`--diff`, or a `keys` layout) prints the planned `added`, `removed`, `unchanged` and
  `rejected` counts and writes nothing.
- `--dry-run` is the CLI form of `Diff` in the [Go package](../configure-flags/segments-sdk.md): it prints counts, never ids.
- A difference import of the same input writes no member and sends no announcement. It writes only these keys:
  - the lock of the segment, taken and released;
  - for an S3 source, its current fingerprint (a local file has none, and the fingerprint that was there stays);
  - the metadata record, once, only when it is missing, does not match the members, or a pending mark is left (the
    announcement that an earlier call left is then sent too).
- A difference import that changes a member removes the fingerprint before its first write and records the new one
  after the last (an S3 source), so a failed import is never skipped by a later `sync`.
- An `import` without `--diff` of a `set` layout segment always signals: every run, also one with the same input, writes the version key and counts the metadata up. Use `import --diff` for a repeat that stays quiet. A `keys` layout segment always imports the difference, so a repeat with the same input changes no member, counts no metadata version and sends no signal (it writes only what the list above names).
- The swap import sets its pending mark once it holds the lock of the segment, so a `bump` or another writer cannot end the mark of a swap that has not yet run. When the import changes nothing and the mark cannot be cleared, the error says that a mark is left and that the next call announces it.
- The atomic swap of `import` without `--diff` records the metadata after the swap: the version counts up, the member
  count is the true one and a pending mark is cleared. A difference import after it, with the same input, writes
  nothing. The fingerprint of an S3 source is the last write of a swap round, after the metadata: a round whose record
  failed leaves no fingerprint, so the same command again does the round.
- `sync --diff` imports a changed S3 source with the difference. The fingerprint of the source is recorded after the
  members are written.
- The fingerprint is stored with the epoch and the version that the metadata had when the run finished (the ones its own
  record produced, or, for a difference import that changed nothing, the ones it read under its lock), as
  `epoch|version|fingerprint`. The epoch is the random id of the metadata record (see `stat`): a record that was lost and
  written again has another one, so a segment that was rebuilt by another writer up to the same version number is not
  mistaken for the one that was imported. `sync` skips a source only when the stored epoch and version are still the
  current ones and the metadata holds no pending mark. A segment whose record was written before the epoch existed has
  none: the first `sync` after an upgrade imports once more, and that write sets the epoch. A writer of an older release that creates a record writes none, so `sync` imports on every round until a writer of this release writes the segment: upgrade every writer before relying on `sync` skipping. Any later change by any writer
  (the SDK, `add`, `remove`, another import, `bump`) moves the version, and a writer that began a change and died leaves
  its pending mark: either way the next `sync` of the source does its work again. The only cost is one unneeded import.
- After a store was wiped (a flush, or a failover to an empty node) the next `sync` imports the source again, even
  when the fingerprint key is still there:
  - `stat` then shows `meta version: 1` and a new `meta epoch`, because the record is created again.
  - A fingerprint that was stored with the old epoch no longer matches, so it is never mistaken for the new segment.
  - Nothing is needed from you: the import writes the members and records the new stamp.
- A difference import reads the whole input before its first write. An input that reports a read error (a connection
  that breaks, an S3 object that changes) changes no member and keeps the fingerprint. A file that is cut cleanly at a
  line end looks like a short file: the tool cannot tell. The atomic swap writes a temporary key while it reads and
  leaves the live members untouched until the end.

## Stat

`stat` also prints the metadata that the Go package, `import --diff`, `add`, `remove` and `bump` record, when there is
any:

```text
meta version: 3
meta updatedAt: 2026-12-10T12:00:00Z
meta epoch: <epoch>
meta members: 120
meta layout: set
meta mode: snapshot
```

`meta pending: <id>` is shown when a change was begun and not announced yet. Without a recorded change there are no
`meta` lines.

## When a command fails

The command prints what state the segment is in and what to run next (with the `--config` and `--segments` it was given),
and exits with a non-zero code (`4` when the store failed, `3` for a lock).

| Failure | State | Next |
|---|---|---|
| The change was applied in part | Some of the ids may be written | Run the same command again |
| The version key was not written | The members were changed, relays were not told | `semaphore-cli segment bump` with the same `--config`, `--segments` and `--segment` |
| The metadata record was not written | The record is not up to date, and the members may be changed | Run the same command again: it records the change. The hint adds `semaphore-cli segment bump` only where `bump` runs (a swap import sets a pending mark before it swaps, so `bump` can repair it) |
| The lock was not released | The members were changed | Nothing: the lock ends by its ttl (`stat` shows it) |
| The store failed while the fingerprint was recorded (exit `4`) | The members, the version key and the metadata are written, the fingerprint is not | Run the same command again. A difference import writes nothing and records the fingerprint; a swap import replaces the members and signals the relays once more |
| The metadata record could not be read (exit `4`) | The command wrote nothing after the failed read (a swap import that was done says that its members and version key are written, and names `bump`) | Run the same command again; for a damaged record (for example a `version` that is not a number) run `semaphore-cli segment bump`: it rewrites the record and signals once |
| The metadata key holds a value that is not a hash (exit `1`) | Nothing was written: not the members, not the version key, not the record | Check what the key holds, remove it by hand (`DEL`), then run `semaphore-cli segment bump`. The tool never overwrites it |
| An empty `import` could not take its pending mark away | A mark is left on the segment | `semaphore-cli segment bump` with the same `--config`, `--segments` and `--segment`: the same command is refused as empty again |

## DynamoDB

A segment on a `dynamodb` connection takes every command above. The client is built from the connection like the
relay's (region, endpoint, credentials, timeouts, retry), and the table is the connection's `table`.

- `import` always writes the difference, with or without `--diff`: a `snapshot` `set` segment that changes much is
  replaced in one write, any other change goes in place (removes first), a `keys` segment item by item. There is no temporary key, so `--temp-ttl` does not apply.
- `--dry-run` writes nothing, not even the metadata.
- `sync` keeps the fingerprint of the source in the segment's own item of the table, and skips a round only when no
  writer has changed the segment since the import that stored it.
- `stat` shows the count (`--scan-limit` bounds it), the version and the metadata. It has no lock or ttl lines.
- A `set` segment that does not fit in one item is refused before any write: exit code `2`, "nothing was written" and
  the hint to use `layout: keys`.
- A streamed `add` that fills the item half way ends with exit code `4`: the ids before the limit were written (the
  message gives the count) and the hint says so.
- The IAM policy of the writer is in [the Go package page](../configure-flags/segments-sdk.md#dynamodb).

## Writer user ACL

The line that gives a Valkey or Redis user exactly what the commands send (placeholders; adapt the key patterns):

```text
ACL SETUSER segwriter on ><password> ~semaphore:segment:* ~{semaphore:segment:* ~audiences:* resetchannels -@all +ping +hello +client +cluster|slots +cluster|shards +cluster|nodes +role +eval +evalsha +get +set +sadd +srem +scard +exists +rename +persist +pexpire +pttl +scan +unlink +del +script|load +hset +hget +hdel +hgetall +sscan +smismember
```

- A test runs every command of this page as a user made from the line, against a single Valkey and a single Redis node,
  and removes the commands one at a time: each one makes a command fail. Redis Cluster and Sentinel are not tested.
- `+cluster|...` and `+role` are for a cluster client, `+script|load` for the Valkey client only.
- `+cluster|nodes` is used by reads of a `keys` layout on a cluster. Without it:
  - `stat`, the difference (`import`, `sync`) and the member listing fail with a permission error, before any write.
  - `add` and `remove` succeed. The metadata of their change has no member count; a run that changes nothing, with no
    change left pending, writes none.
  - `bump` succeeds too and writes no count, but on a `lookup` segment without `version.key` it is refused unless a
    change is pending or no record exists (see [Commands](#commands)).
- A command that the ACL refuses, also inside a script (`+persist` and `+del` of the swap script, for example), is
  reported as "the user of the store may not run the command", followed by the text of the server that names the
  command. Add the command to the user; running the import again does not help. The swap script runs the commands that
  the ACL can refuse (`+persist`, `+pexpire`, `+del`) before it changes the live segment, so a refusal leaves the live
  segment as it was, with no expiry. A refused `+del` also keeps the lock: it ends by itself after `--lock-ttl` (one
  minute by default), and the report of the run says why it was left.

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `--config`, `-c` | path | `SEMAPHORE_CONFIG` | Bootstrap file with the connections |
| `--segments` | path | required | Segments file that defines the segment |
| `--segment` | string | required | Segment name |
| `--from` | string | none | A file, `-` for standard input, or `s3://bucket/key` (`s3://bucket/prefix/` for all objects under it) |
| `--format` | `lines` or `csv` | `lines` | Input format (`import`, `sync`) |
| `--column` | int | `1` | CSV column of the id |
| `--source-connection` | string | none | S3 connection to read from, when there is more than one |
| `--max-objects` | int | `1000` | Most objects under an S3 prefix. More is an error |
| `--batch-size` | int | `1000` | Ids in one write |
| `--concurrency` | int | `4` | `add`, `remove`: batches written at once (not DynamoDB) |
| `--verbose` | bool | `false` | `add`, `remove`: print counts for each batch before the totals (not DynamoDB) |
| `--max-line-bytes` | int | `65536` | Longest line |
| `--temp-ttl` | duration | `1h` | Life of the temporary key (the atomic swap); every batch renews it. The writer lock has its own life, see `--lock-ttl` |
| `--lock-ttl` | duration | `1m` | `import`, `sync`, `add`, `remove`: life of the writer lock. The command renews it while it reads and writes, so a killed command blocks the segment for this long at most. One second or more: a smaller value is refused with `segments.ErrBadOptions` and nothing is written. The SDK option is `segments.WithLockTTL` |
| `--allow-empty` | bool | `false` | Accept an input with no id. The segment is then emptied |
| `--diff` | bool | `false` | `import`, `sync`: write only the difference (always so for a `keys` layout) |
| `--dry-run` | bool | `false` | `import`: read and check the input, write nothing. With the difference, print the planned counts |
| `--interval` | duration | `1m` | `sync`: time between checks |
| `--once` | bool | `false` | `sync`: check once and exit |
| `--scan-limit` | int | `100000` | `stat`: most keys counted for a `keys` layout |

### Read-only endpoints and the cost of a full read

- A write against a read-only endpoint (a replica, or the secondary region of a global datastore) fails with one line
  ("the store is read-only (a replica): point the segment at the writable endpoint") and exit code 4. Nothing is
  written. Point the segment at the primary's endpoint. In the SDK the error matches `segments.ErrReadOnly` and
  `segments.ErrStore`.
- A change of the whole list (`import --diff`, `Set`) reads the whole segment: a `set` layout with `SSCAN` pages of
  10,000 members, a `keys` layout with `SCAN` over every key of the database (on a cluster, the primaries at the same
  time). For a `keys` layout the cost grows with the number of keys in the database, not only with the segment, because
  the layout has no index of its members. Keep a `keys` segment in a database of its own when it is large.
- On a cluster, a read of a `keys` layout fails while a slot migrates, or when the owners of the slots change during it
  (after 3 tries). A command that needs the read to plan its changes writes nothing: call again.
  - `add`, `remove` and `bump` need no such read. The metadata they write has no member count.
  - A run of `add` or `remove` that changes nothing, with no change left pending, writes no metadata.
  - `bump` is refused on a `lookup` segment without `version.key` when nothing is pending and the record exists and can be read (see
    [Commands](#commands)).
  - A proxy or serverless service whose `CLUSTER NODES` does not name the server's own slots cannot be checked: the
    reads fail with an error that says so. Use the `set` layout, or connect to the cluster itself instead of the
    proxy.

## Limits

- `import` refuses an input with no valid id unless you pass `--allow-empty`, so a bad file cannot wipe a segment.
- Only one writer of a segment can run at a time (an import, `add`, `remove` or the Go package). A second one fails.
- A `snapshot` segment is seen by relays within one `version.interval`. A `lookup` segment that declares no `version` is
  seen within one interval too on Valkey and DynamoDB: the relay drops its cached answers when the metadata version changes (Redis: when the cache entry expires). A `lookup`
  segment with a `version.key` is seen when `bump` writes the key, or when the cache entry for the id expires.
- MongoDB segments are not written by this tool.
- With a Redis connection the tool is verified against a single Redis node. Redis Cluster and Redis Sentinel are not
  tested.

Next: [dynamic segments](../configure-flags/segments-dynamic.md).
