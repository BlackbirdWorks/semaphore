# Segment

`semaphore-cli segment` loads and edits the members of a [dynamic segment](../configure-flags/segments-dynamic.md) in its
Valkey, Redis or DynamoDB store. The relay only reads membership; this is the write side.

- The segment is named by its definition (`--segments` and `--segment`): the key, the layout, the connection
  and the version key come from it. Nothing that the definition says is typed again.
- The connection comes from the [bootstrap file](../relay-proxy/bootstrap-config.md) (`--config`, or `SEMAPHORE_CONFIG`),
  with its secrets resolved from `fromEnv` and `fromFile`. The key prefix, the `normalize` setting and the longest id
  (`segments.resolver`) are read from it too, so the tool writes what the relay looks up.
- `--segments` is a file (YAML or JSON) of kind `Segments`. It is the same file that a flag set file names in its `segments` list. The command needs it.

```yaml
version: 2
connections:
  audiences:
    type: valkey
    addresses: ["valkey.internal:6379"]
    username: segwriter
    password: {fromEnv: SEGMENT_WRITER_PASSWORD}
segments:
  resolver:
    default: {normalize: trimLower}
```

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: vip
    connection: audiences
    mode: lookup
    version: {key: "audiences:vip:version"}
```

## Import

```shell
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment vip --from vip-ids.txt
cat ids.csv | semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment vip --from - --format csv --column 2
```

Replaces the members of the segment by the ids of the input, one id for each line (`--format lines`, default) or one
column of a CSV line (`--format csv --column n`; a quoted field cannot hold a line break).

- Each id is normalised as the relay normalises a lookup (`normalize` and `maxIdBytes` of the bootstrap `segments`
  section, or the relay defaults: none and 512). There is no hashing: the member is the normalised id.
- A line that is not an id is rejected and counted, never printed: `empty`, `tooLong` (a line over `--max-line-bytes`,
  default 64 KiB, or an id over `segments.resolver.maxIdBytes`), `invalid` (not valid UTF-8 under `trimLower`) and
  `column` (CSV).
- `--dry-run` reads and validates the input and writes nothing.
- An input with no valid id is an error (exit code 2), because swapping it in would wipe the segment. `--allow-empty`
  accepts it.
- `--batch-size` (default 1000, at most 100000) is the ids of one `SADD`; `--temp-ttl` (default 1h) is the life of the
  temporary key.
- The `keys` layout has no swap: its import writes only the difference between the store and the input, as `--diff` does.

The import builds the new set under a temporary key and swaps it in with one server-side step. A second import of the
segment fails at once (exit code 3) while one runs; the lock of a dead run expires after one minute (the lock is renewed by every batch). Until a relay sees
the new version key (one `version.interval` at most), it can serve a mix of old and new members.

To replace a segment without a swap, see [a new key](#a-new-key-instead-of-a-swap).

## S3 source

```shell
semaphore-cli segment import --config relay.yaml --segment vip --from s3://ids-bucket/lists/vip.txt
semaphore-cli segment import --config relay.yaml --segment vip --from s3://ids-bucket/lists/vip/ --max-objects 200
```

- `--from s3://<bucket>/<key>` reads one object.
- `--from s3://<bucket>/<prefix>/` (a slash at the end) reads every object under the prefix, in key order, as one input: a line break is put between two objects, so the last line of one never joins the first of the next.
- The formats, the normalisation, the limits and the counts are the ones of a file.

- The S3 client is the one of the `s3` connection of the bootstrap file. `--source-connection <name>` names it; with
  exactly one `s3` connection that is the default. The bucket of the URL must be
  the `bucket` of the connection.
- The role needs `s3:GetObject` on the objects and `s3:ListBucket` on the bucket, limited to the prefix.
- An object is streamed, never held whole in memory. A gzip object (`Content-Encoding: gzip`, or a name ending in `.gz`)
  is decompressed on the fly.
- A source that changes during the read aborts the import before the swap (exit code 3), and the live set is untouched.
  The store must return an ETag for each object.
- A listing holds at most `--max-objects` objects (default 1000): more is an error (exit code 2). A prefix with no
  object is an empty input: an error unless `--allow-empty`.

## Sync

```shell
semaphore-cli segment sync --config relay.yaml --segment vip --from s3://ids-bucket/lists/vip/ --once
semaphore-cli segment sync --config relay.yaml --segment vip --from s3://ids-bucket/lists/vip/ --interval 5m
```

Keeps the segment in step with an object or a prefix: it checks the source and runs an import when the source is not the one that the live set came from.

- A fingerprint (SHA-256 over key, ETag and size of each object) of the source is stored with the set. A round compares
  it with the source: equal is `unchanged` with no write, different or none is imported. The stored value carries the version of the metadata
  at the end of the import (`<version>|<fingerprint>`): it counts only while that version is the current one and no pending mark
  is set, so a change by any other writer, finished or dead half way, makes the next round import again.
- An import without a source fingerprint (a file, standard input) removes the record, so the next sync imports again.
- Another import holds the lock: `skipped`, logged as a warning, and the next round tries again. `segment stat` shows the
  lock and its ttl.
- A failed round keeps the previous set and is retried at the next interval; after repeated failures the pause doubles up
  to 16 intervals (never above 24 h).
- Each round logs one line to standard error with the outcome (`changed`, `unchanged`, `skipped`, `failed`, `stopped`),
  the counts and the duration. No id is ever logged.
- The first SIGINT or SIGTERM stops the import in flight before its swap. A second signal ends the process at once.
- `--once` runs one round and exits `0` when the source was unchanged, imported or skipped, or with the exit code of
  the import when it failed. `--interval` is 1 s to 24 h.
- `add` and `remove` do not touch the record of the source: a manual edit survives while the source is unchanged, and
  the next import of a changed source replaces the whole set.
- The import options apply (`--format`, `--column`, `--batch-size`, `--temp-ttl`, `--max-line-bytes`, `--allow-empty`,
  `--max-objects`, `--source-connection`).

Run it as a Kubernetes `CronJob` with `--once` (recommended: one short process, the schedule is the interval, a failure is a failed job with its exit code), or as a long-running process with `--interval` (default 1m).

```yaml
apiVersion: batch/v1
kind: CronJob
metadata: {name: segment-sync-vip}
spec:
  schedule: "*/5 * * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: sync
              image: semaphore-cli
              args: [segment, sync, --once, --config, /etc/semaphore/relay.yaml, --segment, vip, --from, "s3://ids-bucket/lists/vip/"]
```

## A new key instead of a swap

The other way to replace a segment: build the new list under a new key, then save the definition file with that key in the bucket.

```shell
semaphore-cli segment import --config relay.yaml --segments segments-v2.yaml --segment vip --from vip-ids.txt   # key: audience:vip-v2
aws s3 cp segments-v2.yaml s3://acme-flags/segments/segments.yaml                                               # the file now says key: audience:vip-v2
```

The relay picks up the definition and reads the new key: no version bump and no version key is needed.

- A snapshot segment pulls the new set at once on the reload, not after an interval.
- A lookup segment does not serve the answers that it cached for the old key.
- The old list stays where it was until you remove it, so going back is saving the old definition again.

Choose the in-place import when the key must not change and a short mixed read (see above) is fine. Choose the new key when readers must see the old list or the new one with no mix, or when you want to keep the old list for a rollback.

If the swap gets no answer, the command exits 6 with `swap state unknown: run semaphore-cli segment stat, then import
again`. If the set was replaced but the version could not be bumped, it exits 1 with
`set replaced, version not bumped: run semaphore-cli segment bump`. A failure before the swap leaves the live set
untouched.

## Add and remove

```shell
semaphore-cli segment add --config relay.yaml --segments segments.yaml --segment vip alice@example.com bob@example.com
semaphore-cli segment remove --config relay.yaml --segments segments.yaml --segment vip --from remove.txt
```

Small edits of the live key (`SADD` and `SREM` for the `set` layout, `SET NX` and `UNLINK` of `<key><id>` for `keys`),
then, for a snapshot segment, the version bump. A lookup segment is changed in place and its version key is not
written. It raises the metadata version: a relay on Valkey or DynamoDB whose definition declares no `version` drops the cached answers of the
segment within one interval, and one that watches a `version.key` sees the change when its cached answers expire.

- The ids are normalised like an import.
- An edit is refused while an import of the segment holds the lock (exit 3), and the lock is taken at the start and at
  the end only. An import that swaps the set while the batches run can drop the ids that were written before the swap,
  and the edit still reports success. Edit the segment before or after an import, not during one.
- On Valkey and Redis the ids are read as a stream and written in batches (`--batch-size`, default 1000), with
  `--concurrency` batches at once (default 4). The command never holds the file in memory, and holds no lock while the
  batches run: two writers on one segment at the same time each leave the members as the last of them wrote them.
  If a batch fails the command stops and exits `4`; run it again, every batch can be repeated. `--verbose` prints one
  block of counts (`batch`, `size`, `present`, `missing`, `failed`) for each batch before the totals. DynamoDB keeps the
  locked write of one id after the other, and takes neither flag.
- Without `--from`, the ids are the arguments. Each argument is one id (an id with a line break or another control
  character is rejected and counted, as in a file).
- If a batch fails after it was sent, the command announces what was applied (a snapshot segment) and exits non-zero with
  `partially or possibly applied: N added and M removed were confirmed`. Run the same command again with the same input:
  it finishes the work. `bump` announces what was applied but does not apply ids that were never sent.

## Stat

```shell
semaphore-cli segment stat --config relay.yaml --segments segments.yaml --segment vip
```

Prints whether the segment exists, its members (`SCARD`; for `keys`, distinct keys counted by `SCAN` up to `--scan-limit`, default 100,000, printed as `at least N` when it is hit; memory is bounded by that limit),
the version token, the ttl of the set when it has one, and the import lock with its ttl when an import (or a dead run) holds it.

## Bump

```shell
semaphore-cli segment bump --config relay.yaml --segments segments.yaml --segment vip
```

Writes a new version to the version key of the definition and counts the metadata up (three tries). Use it when an import or an edit reports that the version was not bumped. A snapshot segment without `version.key` is bumped through the metadata version, which relays that follow it read. A lookup segment without `version.key` has no key to write: it is refused, except when its metadata needs repair (a pending mark or no record), then only the metadata is written. A lookup segment with a `version.key` is bumped: relays drop their cached answers at once.

## DynamoDB

A segment on a `dynamodb` connection takes the same commands, through the writer. The client is built from the
connection like the relay's, and the table is the connection's `table`. `import` always writes the difference (no
temporary key, so `--temp-ttl` does not apply), `--dry-run` writes nothing, `sync` keeps the fingerprint in the
segment's own item of the table, and a `set` segment that does not fit in one item fails with exit code `2` and the hint
to use `layout: keys`. The IAM policy is in the user guide page on writing segments from Go.

## Output and exit codes

- Counts only: no id is printed, logged (`--debug` logs the steps to stderr) or put in an error.
- Exit codes:
  - `0` done.
  - `1` failure (also: the set was replaced and the version could not be bumped; the metadata key holds a value that
    is not a hash: nothing was written, remove the key by hand).
  - `2` invalid input: empty input, bad options such as `--max-line-bytes` under 16, a prefix over
    `--max-objects`, a source URL or connection that cannot be resolved.
  - `3` conflict: another import holds the lock, the source changed while it was read, or the swap condition did not
    hold (nothing changed).
  - `4` the store failed.
  - `6` the outcome is not known (no answer from the swap: look with `stat` before repeating).

## Data contract

Key layouts (see [Redis](../configure-flags/segments-redis.md) and [Valkey](../configure-flags/segments-valkey.md)):

| Layout | Key | Members |
| --- | --- | --- |
| `set` (default) | `key` of the definition, or `<keyPrefix>{<name>}` (prefix `semaphore:segment:`) | one set |
| `keys` | `key` of the definition (a prefix), or `<keyPrefix><name>:` | one key `<prefix><id>` for each member |

- Keep the version key outside the prefix of a `keys` segment, or `stat` counts it.
- The tool refuses (exit code 2) a segment whose keys can meet those of another segment of the same document on the same
  connection. It removes only keys that it created under its own token.
- The live key has no ttl.

ACL of the relay (read only) and of the writer, side by side. The writer line lists every command the tool sends:

```text
ACL SETUSER relay on ><password> ~semaphore:segment:* resetchannels -@all +ping +hello +client +smismember +exists +get +sscan +scard +hmget +multi +exec
ACL SETUSER segwriter on ><password> ~semaphore:segment:* ~{semaphore:segment:* ~audiences:* resetchannels -@all +ping +hello +client +cluster|slots +cluster|shards +role +eval +evalsha +get +set +sadd +srem +scard +exists +rename +persist +pexpire +pttl +scan +unlink +del +script|load +hset +hget +hdel +hgetall +sscan +smismember
```

- The ACL does not change for the S3 source and for sync. `+eval` and `+evalsha` run the scripts; the commands inside
  them are checked against the user too (`+script|load` is sent by the Valkey client only). `+cluster|...` and `+role`
  are for a cluster client. Adapt the key patterns to your keys.
- `+hset +hget +hdel +hgetall` keep the metadata record and the pending mark of the writer; `+sscan` and
  `+smismember` read the members for a diff import, a dry run, `add` and `remove`; `+del` releases a lock.
- `~{semaphore:segment:*` covers the lock and import keys of a `keys` layout segment, which sit in a hash tag.
- A test runs every path of the tool as a user made from this line, on a single Valkey and a single Redis node, and
  removes the commands one at a time: each one fails a path. A cluster was tested for the older commands only.
- Memory: during a rebuild the store holds the old set and the new set. Plan for about old plus new.
