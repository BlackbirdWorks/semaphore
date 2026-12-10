# Segment

`semaphore-cli segment` writes the members of a [dynamic segment](../configure-flags/segments-dynamic.md) in a Valkey
or Redis store. The relay only reads them. It reads the connection from the bootstrap file and the key and version key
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
| `bump` | Announce a `snapshot` segment again, so relays read the set again |

`add`, `remove` and `bump` follow the mode of the segment, as the [Go package](../configure-flags/segments-sdk.md) does:

- A `snapshot` segment with `version.key` is announced after the change: the version key gets a new value.
- A `lookup` segment never gets a version key written. Relays see the change when their cache entry for the id
  expires. `bump` refuses a `lookup` segment.
- Each change records the metadata (see `stat` below).

## Import

| Segment | Command | What it does |
|---|---|---|
| `set` layout | `import` | Replaces the whole set in one atomic step (a temporary key, then `RENAME`). The version key, when the definition has one, is written once |
| `set` layout | `import --diff` | Reads the store, writes only the difference. `lookup`: in place. `snapshot`: in place, or the atomic swap when half or more of the ids change, then one announcement |
| `keys` layout | `import` | Always the difference, in place (there is no set to swap) |

- `--dry-run` with the difference (`--diff`, or a `keys` layout) prints the planned `added`, `removed`, `unchanged` and
  `rejected` counts and writes nothing.
- A difference import of the same input writes no members and announces nothing. It can still write the metadata
  once, or send an announcement that an earlier call left pending.
- The atomic swap of `import` without `--diff` does not write the metadata. Use `--diff` when `stat` should show it.
- `sync --diff` imports a changed S3 source with the difference. The fingerprint of the source is recorded after the
  members are written.

## Stat

`stat` also prints the metadata that the Go package, `import --diff`, `add`, `remove` and `bump` record, when there is
any:

```text
meta version: 3
meta updatedAt: 2026-12-10T12:00:00Z
meta members: 120
meta layout: set
meta mode: snapshot
```

`meta pending: <id>` is shown when a change was begun and not announced yet. Without a recorded change there are no
`meta` lines.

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
| `--max-line-bytes` | int | `65536` | Longest line |
| `--temp-ttl` | duration | `1h` | Life of the temporary key (the atomic swap) |
| `--allow-empty` | bool | `false` | Accept an input with no id. The segment is then emptied |
| `--diff` | bool | `false` | `import`, `sync`: write only the difference (always so for a `keys` layout) |
| `--dry-run` | bool | `false` | `import`: read and check the input, write nothing. With the difference, print the planned counts |
| `--interval` | duration | `1m` | `sync`: time between checks |
| `--once` | bool | `false` | `sync`: check once and exit |
| `--scan-limit` | int | `100000` | `stat`: most keys counted for a `keys` layout |

## Limits

- `import` refuses an input with no valid id unless you pass `--allow-empty`, so a bad file cannot wipe a segment.
- Only one writer of a segment can run at a time (an import, `add`, `remove` or the Go package). A second one fails.
- A `snapshot` segment is seen by relays within one `version.interval`. A `lookup` segment is seen when the relay's
  cache entry for the id expires.
- MongoDB segments are not written by this tool.

Next: [dynamic segments](../configure-flags/segments-dynamic.md).
