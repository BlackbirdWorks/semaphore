# Publish

`semaphore-cli publish` is the reference publisher of the [control plane documents](../go-module/controlplane.md). It
reads a directory of flag files and flag-set documents, builds the manifest and writes both to S3 or to a directory
([file store](#file-store)), so that a relay polling the manifest never sees a half-written state. An external control
plane uses the same [`s3publish`](../go-module/s3publish.md) package.

> **You do not need to publish.** The relay can read flag set files straight from your buckets, with no publish step:
> see [flag sets from your buckets](../relay-proxy/flag-sources.md). Publish when you want one release that every
> relay switches to together, with history, rollback and signing: see [two ways to run](../relay-proxy/direct-or-published.md).

## Example

```shell
mkdir -p flags-repo/flags flags-repo/flagsets
cat > flags-repo/flags/checkout.yaml <<'YAML'
checkout-new:
  variations: {"on": true, "off": false}
  defaultRule: {variation: "off"}
YAML
cat > flags-repo/flagsets/checkout-sets.yaml <<'YAML'
apiVersion: semaphore/v1
kind: FlagSet
flagSets:
  - name: checkout
    sources: [checkout]
    apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
YAML

semaphore-cli publish flags-repo --config bootstrap.yaml --dry-run   # plan, no write
semaphore-cli publish flags-repo --config bootstrap.yaml             # generation 1
semaphore-cli publish flags-repo --config bootstrap.yaml             # no change, nothing written
semaphore-cli publish verify --config bootstrap.yaml                 # exit 0
```

```text
published generation 1 (was 0) to manifests/stable.yaml, channel stable
objects: 2 uploaded, 0 already present, 225 bytes uploaded
requests: 1 get, 2 head, 4 put
manifest etag: "c9d96062-3"
  uploaded      checkout  objects/sha256/85/8500b7b2...c9f7.yaml (96 bytes)
  uploaded      checkout-sets  objects/sha256/c4/c4ef2631...eb5a.yaml (129 bytes)
```

The output lists names, keys, sizes and counts. It never prints API keys, credentials or document content.

> [!WARNING]
> API keys in flag-set documents are plain strings. Protect the bucket with access control and encryption at rest.

## Source directory

One document per file. The kind comes from the directory, the object name from the file name, the format from the
extension.

```text
flags/<name>.yaml|yml|json      a flag file
flagsets/<name>.yaml|yml|json   a flag-set document
segments/<name>.yaml|yml|json   a segments document
```

- Names match `^[a-z][a-z0-9-]{0,62}$` and are unique in the whole tree.
- Flag-set documents name flag files in `sources` and segments documents in `segmentSources`, see
  [the document format](../go-module/controlplane.md#segments-document).
- Names that start with a dot are ignored. Any other file or directory that is not a document is an error that names
  it. A symbolic link, a named pipe, a device or a socket is an error.
- A directory named `verify`, `rollback`, `promote` or `keygen` is taken as the subcommand: write `./verify`.

## Where to publish

Use the control-plane connection of a [bootstrap file](../relay-proxy/bootstrap-config.md) (`--config`), or explicit
flags. They do not mix, except `--channel` and `--prefix`.

| Flag | Meaning |
|---|---|
| `--config`, `-c` | Bootstrap file: `controlPlane.connection` is an `s3` connection or a `file` connection, `controlPlane.manifest.key` and `channel` name the manifest, `maxObjects` is the limit |
| `--bucket`, `--region` | Without `--config`. Both are required. Credentials come from the AWS default chain |
| `--endpoint` | Without `--config`: an emulator or S3 compatible store (path-style addressing) |
| `--channel` | The channel to write. Default `stable`, or the channel of `--config`. See [Channels](#channels) |
| `--connection` | Without `--config`. The connection name written in the manifest. Default `control` |
| `--manifest-key` | Without `--config`. Default `<prefix>manifests/<channel>.yaml`. A key ending in `.json` is written as JSON |
| `--prefix` | Put before every object key and the default manifest key |

| Publish flag | Meaning |
|---|---|
| `--dry-run` | Validate and compute the plan: the same reads, no write |
| `--generation N` | The generation to write. Default: the one in the bucket plus one. It must be higher than the one in the bucket |
| `--replace-invalid-manifest` | Replace a manifest that cannot be read or is invalid as a whole. Needs `--generation`, see [Recovery](#recovery-from-an-invalid-manifest) |
| `--output`, `-o` | `text` (default) or `json` |

With `--output json` a failure writes one JSON object on stdout and exits with the usual code:

```json
{"error": {"code": "invalid", "message": "...", "details": ["bad.variations: is required"]}}
```

`code` is `usage`, `failure`, `invalid`, `conflict`, `transport` or `bad-state`. `details` lists the individual
problems, never a secret.

## What the publisher guarantees

- Everything is validated first: documents, source references, duplicate names and API keys across documents, the
  [limits](#limits) and the [engine check](#what-is-checked-in-a-flag-file). A failure writes nothing.
- Objects are written first under content-addressed keys `objects/sha256/<2 hex>/<hex>.<ext>` and are never overwritten.
  The manifest is written last, with a conditional write. A relay never sees a manifest that lists a missing object.
- Two publishers that write different manifests cannot both win. The other gets a conflict (exit code 3) and changes
  nothing visible. The command does not retry: with no `--generation`, running it again publishes over the winner's
  manifest with the next generation.
- The generation strictly increases. Publishing identical documents writes no manifest. A missing listed object is
  uploaded again.
- A transient store failure (a timeout, a 5xx) is safe to repeat.
- No `LIST` and no `DELETE` is ever sent. After an interrupted publish some unreferenced objects may remain: they are
  harmless and reused by the next publish. Old objects are not collected.
- A `--manifest-key` that equals the key of one of the objects is refused before any call.
- The `connection` in the manifest must be the control-plane connection name of the relay's bootstrap file. `--config`
  mode takes it from the file.

### Permissions

| Command | IAM actions |
|---|---|
| `publish`, `publish rollback`, `publish promote` | `s3:GetObject`, `s3:PutObject` |
| `publish verify` | `s3:GetObject`, plus `s3:GetObjectVersion` for a manifest entry that pins a `versionId` |

Grant `s3:ListBucket` too, for the first publish of a channel and for new objects. Without it S3 answers `403` for a key
that does not exist, the tool cannot tell that from a real access error, and the publish stops with exit code 4 and a
message that names `s3:ListBucket`. Nothing is written.

## Limits

The publisher refuses what the relay would reject, before any call (exit code 2, naming the object):

| Limit | Value |
|---|---|
| Size of one object | 1 byte to 16 MiB |
| Sum of the sizes of the distinct objects | 1 GiB |
| Marshalled manifest | 16 MiB |
| Entries in the manifest | `controlPlane.manifest.maxObjects` in `--config` mode, else 20000 |

## What is checked in a flag file

Every flag file goes through the engine of the relay, as `semaphore-cli lint` does. It rejects, for example, a query
that does not parse, a rule that names no variation or percentage, a variation that is not declared, and percentages
that sum to zero. The error names the file and the flag, and never repeats a value, an API key or the text of a query.

## Flag sets without API keys

A flag set with no `apiKeys` is [public](../relay-proxy/bootstrap-config.md#public-flags): the relay merges all of them
into one namespace and rejects a generation in which two of them define the same flag key. `publish` and
`publish verify` check this before any upload and name the flag key, the flag sets and the flag objects. `publish`
uploads nothing and exits with 2; `publish verify` exits with 5. Give the flags different keys, or give one flag set an
API key.

## Recovery from an invalid manifest

A manifest in the bucket that cannot be read, is invalid as a whole or is over the limits blocks the channel: `publish`
and `verify` report it (exit code 5) and nothing overwrites it. To replace it on purpose:

```shell
semaphore-cli publish flags-repo --config bootstrap.yaml --replace-invalid-manifest --generation 42
```

Pick a generation higher than any a relay may have seen. The write is still conditional, so a manifest that someone
wrote in between is not overwritten (exit code 3). A manifest that only lists a bad entry (a size of 0, a size over the
limit) is valid: `publish` writes the next generation over it with no flag.

## Verify

```shell
semaphore-cli publish verify --config /etc/semaphore/bootstrap.yaml
```

Reads the manifest and every listed object of the connection, with reads only, and checks the limits, the size and
sha256, the content of each document, and that every flag-set source resolves.

- Problems are listed per object with a stable code: `missing`, `unreadable`, `invalid-entry`, `size-mismatch`,
  `checksum-mismatch`, `invalid-content` (or the code of a validation problem such as `unresolved-source`),
  `manifest-invalid`.
- An entry with a size of 0, a size over the limit or a leading slash is `invalid-entry` and the others are still
  checked. Any other manifest problem is `manifest-invalid` and nothing is read.
- A manifest entry with a `versionId` is read at that version.
- Objects of other connections are listed as skipped. A clean report says nothing about them.
- It lists at most 20 cross-document problems, then one problem that counts the others.

## History

Every manifest that goes live is also kept, write-once, as `<prefix>manifests/history/<channel>/<generation>.yaml` (or
`.json` when the manifest key ends in `.json`). The copy has the exact bytes of the live manifest. A copy that exists
with other bytes is an error (exit code 5).

- If the copy cannot be written after the manifest went live, the manifest stays live and the command exits with code 4
  and `generation N is live; only its history copy failed`. Run the same command again: it writes the missing copy.
- Generations written before this feature have no copy and cannot be rolled back to.
- The tool never lists or deletes copies. Keep them as long as you want to be able to roll back.

## Rollback

```shell
semaphore-cli publish rollback --to 3 --config /etc/semaphore/bootstrap.yaml
```

Writes a new generation, higher than the one in the bucket, whose objects equal the ones of generation 3. Relays treat
it like any new generation: a relay never goes back to a lower generation. Nothing is uploaded.

| Flag | Meaning |
|---|---|
| `--to N` | Required. The generation to restore. It must have a history copy |
| `--dry-run` | Do all reads and checks, write nothing |
| `--generation N` | The new generation. Default: the one in the bucket plus one |
| `--output`, `-o` | `text` (default) or `json` |

The target flags are the ones of `publish`. `--replace-invalid-manifest` does not apply (exit code 1).

- Every object of the copy must exist in the bucket with the listed size and sha256. Objects of other connections are
  not checked: they are listed as skipped, with a `warning: ... NOT checked` line on stderr. Make sure they exist.
- If the bucket already lists the objects of generation `N`, the result is `no change`, with exit code 0.
- Exit code 2: `--to 0`, `--to` above the generation in the bucket, or a `--generation` that does not increase.
- Exit code 5: no manifest in the bucket, no history copy of generation `N`, a copy that is unusable, or a listed object
  that is gone or has another size or sha256.
- Exit code 3: another publisher changed the manifest first. Run it again.
- Retention: do not expire `objects/` and `manifests/history/` earlier than the oldest generation you want to restore.

## Channels

A channel is a manifest of its own, with its own generations, for example `stable` and `canary`.

```shell
semaphore-cli publish ./flags-repo --config bootstrap.yaml --channel canary   # writes manifests/canary.yaml
```

- Without `--channel` the channel is `stable`, or the one of `--config` (`controlPlane.manifest.channel`).
- The manifest key follows the channel: `<prefix>manifests/<channel>.yaml`.
- A channel name must not be empty, contain a slash or a backslash, or be `.` or `..` (exit code 2).
- The publisher refuses to write a manifest to a key that holds a manifest of another channel (exit code 2).
- Generations, [history](#history) and [rollback](#rollback) are per channel: `rollback --channel canary --to 2`.
- A replica group chooses its channel through `controlPlane.manifest.key` and `channel` (see
  [bootstrap](../relay-proxy/bootstrap-config.md#controlplane)). A replica that finds another channel in the manifest it
  reads rejects it, keeps its last good content and reports `channel-mismatch`.

## Promote

```shell
semaphore-cli publish promote --from canary --to stable --config /etc/semaphore/bootstrap.yaml
```

Writes a new generation of channel `--to` whose objects equal the ones that channel `--from` lists now. Nothing is
uploaded and the source channel is never written.

| Flag | Meaning |
|---|---|
| `--from CHANNEL` | Required. The source channel |
| `--to CHANNEL` | Required. The target channel. It gets the new generation |
| `--create-target` | Allow the first manifest of `--to` (generation 1). Without it, a target without a manifest is an error |
| `--dry-run` | Do all reads and checks, write nothing |
| `--generation N` | The new generation of the target. Default: the one of the target plus one |
| `--output`, `-o` | `text` (default) or `json` |

`--channel`, `--manifest-key` and `--replace-invalid-manifest` do not apply (exit code 1).

- The new generation is the one of the target plus one, whatever the generation of the source is.
- Objects are checked as for a rollback, and objects of other connections are skipped with a warning.
- If the target already lists the objects of the source, the result is `no change`, with exit code 0.
- Exit code 2: `--from` and `--to` are the same channel, a key holds another channel, or a generation that does not
  increase.
- Exit code 5: the source has no manifest, the target has none without `--create-target`, or a listed object is gone or
  damaged.
- Exit code 3: another publisher changed the target first. Run it again.

## Signing

`publish`, `publish rollback` and `publish promote` sign the manifest they write when given `--signing-key-id` and one of
`--signing-key-file` and `--signing-key-env`. `publish keygen --private-key FILE` creates a key pair. `--trusted-key
ID=FILE` adds a public key to trust. See [Manifest signing](../relay-proxy/manifest-signing.md), and
[What the publisher signs](../relay-proxy/manifest-signing.md#what-the-publisher-signs).

## Streams

- stdout carries results only: the command output and the reports. With `--output json` it is exactly one JSON value:
  the result, the `verify` report, or the error object.
- stderr carries every diagnostic: usage and parse errors, and the final `error executing command` line.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success (also `no change` and a dry run) |
| 1 | Every other failure: bad usage, an unreadable file, an interrupted wait for the lock of a file store |
| 2 | Invalid input: a document, a limit, the source layout, the bootstrap file, a generation that does not increase, a key a file store refuses |
| 3 | Conflict: another publisher changed the manifest first. Nothing visible changed; run again |
| 4 | A call to the store failed (network, access, throttling). Safe to repeat |
| 5 | The bucket holds a bad state: `verify` found problems, there is no manifest, the manifest or an object does not match, or a rollback or promote cannot find what it needs |

## File store

With `--config`, a `controlPlane.connection` of type `file` is a directory (`path`, which must exist). The explicit flags
(`--bucket`, ...) always mean S3. Every command and flag works as for S3, with the same exit codes.

```yaml
connections:
  control: {type: file, path: ./store}
controlPlane: {connection: control}
```

```shell
semaphore-cli publish ./flags-repo --config bootstrap.yaml
```

- Objects are written first and the manifest last. A reader sees the old file or the new one, never a partial file. A killed publish leaves at most a `.tmp-*` file,
  which is safe to delete.
- A key that is empty, absolute, has a `..` element or leaves the directory through a symbolic link is refused (exit
  code 2). So are the names `.semaphore-publish.lock` and `.tmp-*`, Windows device names (`CON`, `NUL`, `COM1`, ...),
  names ending with a dot or a space, and the characters `< > : " | ? *`.
- Keys that differ only by letter case name the same file on a case-insensitive file system: do not rely on case.
- Of two concurrent publishers exactly one wins, through an exclusive lock on `.semaphore-publish.lock`. The other
  fails with exit code 3. A busy lock is tried again every 50 ms and the command prints
  `waiting for the publish lock <path>` after 2 seconds. A stopped publisher that holds the lock keeps the others
  waiting: stop it.
- The lock is advisory, holds on one host, and is not reliable on network file systems without lock support (NFS before
  version 4, or mounted without locks): publish to such a store from one host only.
- On a platform that is neither Linux, macOS, a BSD nor Windows a write fails with a "not supported" error (exit code 2).
- The publisher needs read, write and create in the directory; `publish verify` needs read only.
