# Two ways to run

A relay gets its flags in one of two ways. You pick one in the [bootstrap file](bootstrap-config.md); a relay never
runs both.

- **Direct**: the relay reads flag set files from your buckets and computes what to serve itself. You write files; the
  relay finds them. See [flag sets from your buckets](flag-sources.md).
- **Published**: `semaphore-cli publish` checks your files and writes a manifest. The relay reads that manifest. See
  [publish](../tooling/publish.md).

The bootstrap file shows the difference:

```yaml
# direct
flagSets:
  sources:
    - {connection: flags, prefix: flagsets/}
```

```yaml
# published
controlPlane:
  connection: flags
  manifest: {key: manifests/stable.yaml}
```

Setting both is a start error.

## Compared

| | Direct | Published |
|---|---|---|
| Publish step | None: write the file, the relay sees it | `semaphore-cli publish` |
| Several relays change at the same moment | No: each relay looks on its own, so relays can differ for up to one poll interval | Yes: the manifest is written last and switches all relays at once |
| History, rollback, promote between channels | No: use the versioning of your bucket | Yes: [history](../tooling/publish.md#history), [rollback](../tooling/publish.md#rollback), [promote](../tooling/publish.md#promote) |
| Check before it goes live | The relay checks what it reads; a bad file is kept out of service | `publish` and `publish verify` check everything before the write |
| Signing | No | [Manifest signing](manifest-signing.md) |
| Requests to the bucket | A list per source on each poll, plus a conditional request per flag file | One request for the manifest on each poll |
| Flag set file format | A small YAML file, named after the flag set | A `FlagSet` document with an `apiVersion` |

## When to choose which

Choose **direct** when:

- You want the quickest way to run, or you come from GO Feature Flag.
- Several teams each own a bucket or a prefix and add flag sets themselves.
- A short difference between relays is fine.

Choose **published** when:

- You need one release that every relay switches to together, with history and rollback.
- You sign manifests, or a pipeline must approve a change before it goes live.
- You want the fewest requests to the bucket.

## Moving between the ways

From direct to published:

1. In `GET /info` (see [what the relay holds](flag-sources.md#see-what-the-relay-holds)) read the manifest the relay
   computed: the flag sets and flag files it serves now.
2. Write a publish directory: your flag files under `flags/`, and one `FlagSet` document under `flagsets/` for each
   flag set file, with the same name, the same `apiKeys` and the flag files as `sources`.
3. Run `semaphore-cli publish --dry-run`, then `semaphore-cli publish`.
4. Replace `flagSets.sources` in the bootstrap file by `controlPlane.connection` and `controlPlane.manifest`, and restart.

From published to direct:

1. Put a flag set file in the bucket for each flag set of the manifest: its name, its `apiKeys` and its flag files.
2. Replace `controlPlane.connection` and `controlPlane.manifest` by `flagSets.sources`, and restart.
3. Check `/info` that every flag set is there.

- Restart one relay first and compare its flag sets with the others before you move the rest.
