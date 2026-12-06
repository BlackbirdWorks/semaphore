# Segment

`semaphore-cli segment` writes the members of a [dynamic segment](../configure-flags/segments-dynamic.md) in a Valkey
or Redis store. The relay only reads them. It reads the connection from the bootstrap file and the key and version key
from the segment definition, so you do not type them again.

`relay.yaml` is the bootstrap file with a `redis` or `valkey` connection, and `segments.yaml` holds the definition. Both
are shown in [dynamic segments](../configure-flags/segments-dynamic.md). `vip-ids.txt` has one id for each line.

```shell
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment vip --from vip-ids.txt
```

## Commands

| Command | What it does |
|---|---|
| `import` | Replace all members from a file, standard input (`-`) or S3. The old members are replaced in one step |
| `sync` | Keep the segment in step with an S3 object or prefix. It imports when the source changes |
| `add <id>...` | Add ids and bump the version key (the key the relay watches for changes). Ids can also come from `--from` |
| `remove <id>...` | Remove ids and bump the version key |
| `stat` | Show whether the segment exists, its member count, version and time to live |
| `bump` | Bump the version key only, so relays read the set again |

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
| `--temp-ttl` | duration | `1h` | Life of the temporary key |
| `--allow-empty` | bool | `false` | Accept an input with no id. The segment is then emptied |
| `--dry-run` | bool | `false` | `import`: read and check the input, write nothing |
| `--interval` | duration | `1m` | `sync`: time between checks |
| `--once` | bool | `false` | `sync`: check once and exit |
| `--scan-limit` | int | `100000` | `stat`: most keys counted for a `keys` layout |

## Limits

- `import` refuses an input with no valid id unless you pass `--allow-empty`, so a bad file cannot wipe a segment.
- `import` does not work with the `keys` layout. Use `add` and `remove`.
- Only one import of a segment can run at a time. A second one fails.
- Relays see a change within one `version.interval`.
- MongoDB segments are not written by this tool.

Next: [dynamic segments](../configure-flags/segments-dynamic.md).
