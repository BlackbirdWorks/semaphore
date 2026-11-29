# Publish

`semaphore-cli publish` is the reference publisher of the [control plane documents](../go-module/controlplane.md).

- It reads a directory of flag files and flag-set documents, builds the manifest and writes both to S3 or to a directory ([file store](#file-store)) with the [`s3publish`](../go-module/s3publish.md) package, so that a relay polling the manifest never sees a half-written state.
- An external control plane uses the same package.

## Source directory

One document per file. The kind comes from the directory, the object name from the file name, the format from the extension.

```text
flags/<name>.yaml|yml|json      a flag file (kind flags)
flagsets/<name>.yaml|yml|json   a flag-set document (kind flagSets)
segments/<name>.yaml|yml|json   a segments document (kind segments)
```

- Names match `^[a-z][a-z0-9-]{0,62}$` and are unique in the whole tree (a flag file, a flag-set document and a segments document cannot share one).
- Flag-set documents name flag files in `sources` and segments documents in `segmentSources` (the object names). A segments document defines static and dynamic [segments](../configure-flags/segments.md); see [the document format](../go-module/controlplane.md#segments-document).
- Names that start with a dot are ignored. Any other file or directory is an error that names it, so a typo is not skipped.
- Only regular files are read. A symbolic link, a named pipe, a device or a socket is an error that names it: nothing is
  followed and nothing that could block is opened.
- A file larger than 16 MiB is refused from its size, before it is read. More files than the limit, or more than 1 GiB in
  distinct documents, stop the loading as soon as the limit is crossed (equal documents count once). An empty document is
  refused by the publisher (an object must have at least one byte).
- A directory that holds no document is an error.
- A directory named `verify`, `rollback`, `promote` or `keygen` is taken as the subcommand: write `./verify` or `./rollback`.

## Where to publish

Either the control-plane connection of a [bootstrap file](../relay-proxy/bootstrap-config.md) (the version 2 format the relay reads), or explicit flags. They do not mix, except for `--channel` and `--prefix`, which work in both modes (see [Channels](#channels)).

| Flag | Meaning |
|---|---|
| `--config`, `-c` | Bootstrap file: `controlPlane.connection` is an `s3` connection (bucket, endpoint, region and credentials) or a `file` connection (see [file store](#file-store)), `controlPlane.manifest.key` and `channel` the manifest, `maxObjects` the limit. Secrets are read from `fromEnv` and `fromFile` references. |
| `--bucket`, `--region` | Without `--config`. Both are required. Credentials come from the AWS default chain. |
| `--endpoint` | Without `--config`: an emulator or S3 compatible store (path-style addressing is used). |
| `--channel` | The channel to write. Default `stable`, or the channel of `--config`. See [Channels](#channels). |
| `--connection` | Without `--config`. The connection name written in the manifest. Default `control`. |
| `--manifest-key` | Without `--config`. Default `<prefix>manifests/<channel>.yaml`. A key ending in `.json` is written as JSON. |
| `--prefix` | Both modes. Put before every object key (and before the default manifest key). |

## Publish

```shell
semaphore-cli publish ./flags-repo --config /etc/semaphore/bootstrap.yaml
```

| Flag | Meaning |
|---|---|
| `--dry-run` | Validate and compute the plan: the same reads, no write. |
| `--generation N` | The generation to write. Default: the one in the bucket plus one (1 for the first manifest). It must be higher than the one in the bucket. |
| `--replace-invalid-manifest` | Replace a manifest in the bucket that cannot be read, is invalid or is over the limits. Needs `--generation`. See [Recovery](#recovery-from-an-invalid-manifest). |
| `--output`, `-o` | `text` (default) or `json`. |

With `--output json` a failure writes one JSON object on stdout and exits with the usual code. The final `error executing command` line of the process goes to stderr, so stdout is one JSON document.

A missing or extra argument and a flag that does not parse are reported the same way, whatever the order of the flags (JSON mode is read from the raw arguments, the last `-o`/`--output` wins):

```json
{"error": {"code": "invalid", "message": "...", "details": ["bad.variations: is required"]}}
```

`code` is `usage`, `failure`, `invalid`, `conflict`, `transport` or `bad-state`; `details` lists the individual problems
(never null, never a secret). `publish verify` is the exception: a failed verification prints its report, which is the
JSON document, and exits with 5. Text mode is unchanged: the error goes to stderr.

Example output:

```text
published generation 1 (was 0) to manifests/stable.yaml, channel stable
objects: 2 uploaded, 0 already present, 225 bytes uploaded
requests: 1 get, 2 head, 4 put
manifest etag: "c9d96062-3"
  uploaded      checkout  objects/sha256/85/8500b7b2...c9f7.yaml (96 bytes)
  uploaded      checkout-sets  objects/sha256/c4/c4ef2631...eb5a.yaml (129 bytes)
```

The output lists names, keys, sizes and counts. It never prints API keys, credentials or document content.

## Upload protocol and guarantees

1. Everything is validated first, with the `controlplane` `Validate...` functions (manifest, flag files, flag-set documents
   taken together, source references, duplicate names and API keys across documents, object limit), the
   [limits](#limits) and the [engine check](#what-is-checked-in-a-flag-file). A failure writes nothing and sends nothing.
2. The current manifest is read (one `GetObject`) with its ETag.
3. Each object gets its content-addressed key `objects/sha256/<2 hex>/<hex>.<ext>` (after the prefix).
   - A `HeadObject` checks it. An absent object is created with `PutObject` and `If-None-Match: *` (and its sha256, so that S3 verifies the upload).
   - An existing object must have the same size and the same sha256. When the store reports no sha256 or a composite one, the object is read and hashed.
   - A mismatch is an error (exit 5). An object is never overwritten, and never accepted on its size alone.
   - Up to 8 objects are handled at a time. The result does not depend on the order of completion, and the first failure cancels the others.
4. Before the manifest is replaced, the [history copy](#history) of the manifest that is being replaced is checked and written
   if it is absent (one `GetObject`, and a `PutObject` only when it is missing).
5. The manifest is written, alone, after every object: `If-Match: <ETag read in step 2>`, or `If-None-Match: *` for the first manifest.
6. The history copy of the manifest just written is created (`If-None-Match: *`).

Guarantees:

- A reader never sees a manifest that lists an object that is not there: objects are written first and are immutable.
- Two publishers that write different manifests over the same one cannot both win: exactly one conditional write succeeds.
  - The other gets a conflict (exit code 3) and changes nothing visible.
  - A `409 ConditionalRequestConflict` and a manifest deleted in between count as a conflict too.
  - After a failed condition the manifest is read once. If it is the whole manifest we tried to write (same channel, generation, entries and `createdAt`), an earlier attempt of ours committed (the SDK retried a request whose answer was lost) and that is success.
  - Two publishers that write the identical manifest both succeed.
- The generation strictly increases. A lower or equal `--generation` is refused.
- After a conflict (exit 3) the command does not retry: you decide. With no `--generation`, running it again reads the
  winner's manifest and publishes over it with the next generation, so the last writer wins, by intent. With an explicit
  `--generation` it fails until the number is higher than the winner's.
- A transient store failure (a timeout, a 5xx) is safe to repeat: the repeat converges. A permanent one (access denied, a
  missing bucket) fails the same way again until the cause is fixed.
- Re-publishing identical documents writes no manifest, not even a new generation, but the listed objects are checked, and
  an object that is missing is uploaded again (the output says so). `--generation` higher than the one in the bucket writes
  a new generation anyway.
- A manifest that did not go live has no history copy, and a manifest that went live gets its history copy at the latest
  before the next manifest replaces it (see [History](#history)).
- A missing bucket is an error of the store (exit 4), never "no manifest" and never a conflict.
- No `LIST` and no `DELETE` is ever sent. After an interrupted publish some objects may exist that no manifest lists: they are
  harmless (immutable, unreferenced, and reused by the next publish of the same content). Old and orphan objects are not
  collected yet; garbage collection is a later change.

## Limits

The reader rejects more than the format does, so the publisher refuses the same before any call (exit 2, naming the object):

| Limit | Value |
|---|---|
| Size of one object | 1 byte to 16 MiB |
| Sum of the sizes of the distinct objects | 1 GiB |
| Marshalled manifest | 16 MiB |
| Entries in the manifest | `controlPlane.manifest.maxObjects` of the bootstrap file in `--config` mode, else 20000 |

## What is checked in a flag file

Beyond the structural rules of `controlplane.ValidateFlags`, every flag file goes through the engine of the relay: the same decoder (`ConvertToFlagStruct`), `DTO.Convert` and `IsValid` that the relay applies when it loads a flag file and that `semaphore-cli lint` applies.

- That compiles the targeting queries and rejects, for example:
  - a query that does not parse
  - a rule that names no variation or percentage
  - a variation that is not declared
  - percentages that sum to zero
- The error names the file and the flag.
- The engine accepts percentages that do not sum to 100; so does the publisher.

The error says where and what kind of failure it is, never what the file holds:

- the file, the flag key, the line, column or byte the decoder gives
- the kind of value found and the type expected
- the category of the engine's reason (for example `invalid query`)

It does not repeat a value, an API key or the text of a query, in text or in JSON output, even when the decoder or the engine would quote them.

## Flag sets without API keys

A flag set with no `apiKeys` is [public](../relay-proxy/bootstrap-config.md#public-flags): the relay merges all of them into
one public namespace and rejects a generation in which two of them define the same flag key.

- `publish` and `publish verify` check this before any upload: every flag key that two or more keyless flag sets define is an error.
  - The error names the flag key, the flag sets and the flag objects whose definition each serves (a later source of a flag set wins on a duplicate key, as in the relay).
  - `publish` uploads nothing and exits with 2.
  - `publish verify` reports one problem for each flag key (`invalid-content`, object `objects`) and exits with 5.
- A flag key shared between a keyless flag set and a flag set with keys is fine.
- Fix it by giving the flags different keys, or by giving one of the flag sets an API key.

```text
engine check: flag shared: defined in the keyless flag sets public-one (flag object public-one) and public-two (flag object public-two); ...
```

## Keys, connection name and permissions

- The `key` of every object in the manifest is the absolute key in the bucket, `--prefix` included. The prefix is applied by
  the publisher only; the relay reads the key as it is and must not add a prefix.
- A `--manifest-key` that equals the key of one of the objects (the key follows from the content) is refused before any
  call: the manifest would overwrite that object.
- The `connection` in the manifest must be the control-plane connection name of the relay's bootstrap file. `--config`
  mode takes it from the file and is recommended; in explicit mode `--connection` must equal that name.
- Permissions, from the calls the tool makes (all on the bucket of the connection):

  | Command | Calls | IAM actions |
  |---|---|---|
  | `publish` | `GetObject` (manifest, history copies, and objects that must be hashed), `HeadObject`, `PutObject` | `s3:GetObject` (also needed by `HeadObject`), `s3:PutObject` |
  | `publish rollback` | `GetObject` (manifest, history copies), `HeadObject`, `PutObject` (manifest and history copy only) | `s3:GetObject`, `s3:PutObject` |
  | `publish verify` | `GetObject` | `s3:GetObject`, plus `s3:GetObjectVersion` for a manifest entry that pins a `versionId` |
  | both | | `s3:ListBucket`, see below |

  No `LIST`, `DELETE` or ACL call is made.

  - `s3:ListBucket` is not called either, but it changes what S3 answers for a key that does not exist: with it S3 answers `404`, without it `403 AccessDenied` (documented S3 behaviour).
  - The tool cannot tell that 403 from a real access error, so it never guesses. A missing manifest or a new object without `s3:ListBucket` stops the publish with exit code 4 and a message that says `S3 also answers 403 for a key that does not exist when the identity lacks s3:ListBucket`.
  - `verify` fails the same way (exit code 4, no report) when it cannot read the manifest, and reports an object that it cannot read as `unreadable` with the same note.
  - Nothing is written and nothing is taken for "present".
  - Grant `s3:ListBucket` for the first publish of a channel and for new objects.
- `caBundleFile` of a connection is not available in `--config` mode yet (the bootstrap file has no such setting): the system
  roots are used.

## Publishing over a manifest with a bad entry

An existing manifest that lists an entry the relay fails alone (a size of 0, a size over the limit) is a valid manifest: `publish` writes the next generation over it with the usual `If-Match`, with no flag.

`--replace-invalid-manifest` is only for a manifest that is invalid as a whole (not readable, wrong header, too many entries, over the total size).

## Recovery from an invalid manifest

A manifest in the bucket that cannot be read, is invalid or is over the current limits blocks the channel: `publish` and
`verify` report it (exit 5) and nothing overwrites it. To replace it on purpose:

```shell
semaphore-cli publish flags-repo --config bootstrap.yaml --replace-invalid-manifest --generation 42
```

`--generation` is required (pick one higher than any generation a relay may have seen). The write still uses `If-Match` on
the ETag that was read, so a manifest that someone wrote in between is not overwritten (exit 3). The flag has no effect when
the manifest in the bucket is valid.

## Verify

```shell
semaphore-cli publish verify --config /etc/semaphore/bootstrap.yaml
```

Reads the manifest and every listed object of the connection (reads only) and checks:

- the limits, the size and the sha256
- the content of each document
- that every flag-set source resolves, the flag-set documents taken together

Problems are listed per object with a stable code: `missing`, `unreadable`, `invalid-entry`, `size-mismatch`, `checksum-mismatch`, `invalid-content` (or the code of a validation problem such as `unresolved-source`), `manifest-invalid`.

- Objects of other connections are listed as skipped, and the text output says so.
- Same `--output` and target flags as `publish`.

`publish verify` lists at most 20 cross-document problems (name collisions and reference errors share the limit), then one last problem that counts the others (`and N more`).

- Like the relay, `verify` fails some entries alone and rejects the manifest for the others (a test pins this table):

  | Problem of an entry | Classification |
  |---|---|
  | size 0 | `invalid-entry` of that entry; the others are checked |
  | size over the object limit (16 MiB by default) | `invalid-entry` of that entry; the others are checked |
  | key with a leading slash | `invalid-entry` of that entry; the others are checked |
  | negative size | `manifest-invalid`: nothing is read |
  | empty key | `manifest-invalid`: nothing is read |
  | bad checksum, bad name, unknown kind or format, any other rule of `ValidateManifest` | `manifest-invalid`: nothing is read |
  | not parseable, wrong header, too many entries, distinct objects over the total limit | `manifest-invalid`: nothing is read |

  In the first three rows the other entries are still read and checked; in the others nothing is read.
- A manifest entry with a `versionId` is read at that version; an absent version is `missing`.
- Flag files also go through the engine check (below), so a stored file that the relay would not load is `invalid-content`
  even when its size and checksum match. A flag file listed with `format: toml` is accepted as far as the structure goes
  and checked by the engine.
- The report lists problems in manifest order (entries are sorted by name), cross-document problems at the position of their entry. A problem that belongs to no entry comes last.
- "checked N objects" (`checked` in JSON) counts the objects whose bytes were read and compared with the listed size and checksum. An object that is missing or cannot be read is a problem and is not counted.
- A clean report is about the objects of the connection that were read. It does not say anything about the objects that
  are skipped.

## History

Every manifest that goes live is also kept, write-once, next to the live one:

```text
<prefix>manifests/history/<channel>/<generation>.yaml
```

- The copy has the exact bytes of the live manifest. Its extension is the format the manifest is written in: `.yaml`, or
  `.json` when the manifest key ends in `.json` (`--manifest-key manifests/stable.json`). The `<generation>` is a decimal
  number without leading zeros.
- It is write-once: the copy is created with `If-None-Match: *` and never overwritten. A copy that exists with the same bytes
  is fine (a repeated publish); a copy that exists with other bytes is an error (exit 5, `the history copy of a generation
  holds other content`).
- The order of a publish is: objects, then the live manifest, then its history copy. The rule it gives:
  - A history copy exists only for a manifest that was live. A failed object upload, a failed or lost manifest write
    (conflict, exit 3) leaves no copy of the generation that did not go live, so no generation is ever mistaken for one
    that was published.
  - If the copy cannot be written after the manifest went live, the manifest stays live and complete.
    - The command fails with exit 4, says `history copy of the manifest could not be written` and prints `generation N is live; only its history copy failed` on stderr (exit 4 here does not mean "nothing was written").
    - Run the same command again: a publish or a rollback first checks the copy of the manifest in the bucket and writes it from the bytes it read, so the live manifest has its copy again.
    - That check also runs when the content has not changed ("no change"), but not with `--dry-run`.
    - A manifest is never replaced before its own copy exists, so at most the newest generation can lack its copy, and only until the next command.
- A manifest written by an earlier version of the tool has no copy; it gets one by the next `publish` or `rollback`.
  Generations before that cannot be rolled back to.
- The copies are never listed or deleted by the tool. Keep them as long as you want to be able to roll back (see
  [Rollback](#rollback)).
- Cost: one more `GetObject` for the check, and one more `PutObject` for the copy (4 `put` instead of 3 in the first example).

## Rollback

```shell
semaphore-cli publish rollback --to 3 --config /etc/semaphore/bootstrap.yaml
```

Writes a new generation, higher than the one in the bucket, whose objects equal the ones of generation 3. Relays treat it
like any new generation, so they converge on the older content with the higher number (a relay never goes back to a
lower generation).

| Flag | Meaning |
|---|---|
| `--to N` | Required. The generation to restore. It must have a history copy. |
| `--dry-run` | Do all reads and checks, write nothing. |
| `--generation N` | The new generation. Default: the one in the bucket plus one. It must be higher than the one in the bucket. |
| `--output`, `-o` | `text` (default) or `json`. |

The target flags (`--config`, `--bucket`, ...) are the ones of `publish`. `--replace-invalid-manifest` does not apply (exit 1).

What it does:

1. Reads the live manifest (`GetObject`, with its ETag) and the history copy of generation `N`.
2. Checks every object that copy lists in the bucket of the connection: it must exist with the listed size and sha256 (the same check as `publish`; an object is read and hashed when the store reports no sha256).
   - Objects of other connections are not checked, and the rollback still writes.
   - The output lists them as skipped, and a `warning: ... NOT checked` line names them on stderr.
   - Make sure those objects exist before you rely on the rollback.
3. Writes the new manifest with the objects of generation `N`, with the conditional write of `publish` (`If-Match` the ETag
   read), then its history copy. Nothing is uploaded: objects are immutable.

Cases:

| Case | Result |
|---|---|
| The bucket already lists the objects of generation `N` (including `N` = the current generation) | `no change`, nothing written, exit 0 |
| `--to 0`, or `--to` above the generation in the bucket, or `--generation` that does not increase | exit 2 |
| `--to` missing, or `--replace-invalid-manifest` | usage error, exit 1 |
| No manifest in the bucket | exit 5 |
| No history copy of generation `N` | exit 5, names the key |
| The history copy does not decode, or holds another generation or channel | exit 5, names the key |
| A listed object no longer exists | exit 5, names the object and its key |
| A listed object has another size or sha256 | exit 5, names the key |
| Another publisher changed the manifest first (`412`, `409`, or the manifest was deleted) | The manifest is read again; unless it is the one this rollback wrote, exit 3 and nothing visible changed. Run it again |
| The history copy of the live manifest has other bytes | exit 5 before anything is written |
| The new manifest is live but its history copy failed | exit 4; the error says the generation is live. Run any publish or rollback to write it |
| A store call fails | exit 4, safe to repeat |

Retention: a rollback needs the objects of the old generation. The tool never deletes an object, but a bucket lifecycle rule
or a manual cleanup can. Do not expire `objects/` and `manifests/history/` earlier than the oldest generation you want to
be able to restore; when an object is gone the rollback fails, names it, and writes nothing.

Output (text):

```text
rolled back to generation 3: wrote generation 5 (was 4) to manifests/stable.yaml, channel stable
checked 2 objects, skipped 0 (other connections)
requests: 3 get, 2 head, 2 put
manifest etag: "..."
history copy: manifests/history/stable/5.yaml
  present       checkout  objects/sha256/85/8500b7b2...c9f7.yaml (96 bytes)
```

With `-o json` the object has `channel`, `manifestKey`, `manifestETag`, `historyKey`, `generation`, `previousGeneration`,
`rolledBackTo`, `changed`, `written`, `dryRun`, `checked`, `skipped`, `requests` and `objects`. Like `publish`, it never prints
API keys, credentials or document content.

## Channels

A channel is a manifest of its own, with its own generations: for example `stable` and `canary`. Each lives at its own key and
has the channel name in its `channel` field.

```shell
semaphore-cli publish ./flags-repo --config bootstrap.yaml --channel canary   # writes manifests/canary.yaml
```

- `--channel` picks the channel. Without it, the channel is `stable` (explicit flags) or the one of `--config`
  (`controlPlane.manifest.channel`), so existing setups do not change.
- The manifest key follows the channel: `<prefix>manifests/<channel>.yaml`.
  - With `--config`, the key of the file belongs to the channel of the file: `--channel` with the same channel keeps that key; another channel gets the default key of that channel (the default is always `.yaml`).
  - Without `--config`, `--manifest-key` overrides the default key.
- A channel name must not be empty, contain a slash or a backslash, or be `.` or `..` (exit 2), because it is a part of the
  history key.
- The publisher refuses to write a manifest to a key that holds a manifest of another channel (exit 2,
  `holds channel "x", want "y"`). It never overwrites it.
- Generations, [history](#history) and [rollback](#rollback) are per channel: `manifests/history/<channel>/<generation>.<ext>`
  and `rollback --channel canary --to 2` act on `canary` only.
- A replica group chooses its channel through `controlPlane.manifest.key` and `controlPlane.manifest.channel` (see
  [bootstrap](../relay-proxy/bootstrap-config.md#controlplane)). A replica that finds another channel in the manifest it
  reads rejects it as a whole, keeps its last known good content and reports `channel-mismatch`.

## Promote

```shell
semaphore-cli publish promote --from canary --to stable --config /etc/semaphore/bootstrap.yaml
```

Writes a new generation of channel `--to` whose objects equal the ones that channel `--from` lists now. Replicas of the
target channel converge on the content that the canary replicas ran.

| Flag | Meaning |
|---|---|
| `--from CHANNEL` | Required. The source channel. Its live manifest is copied. |
| `--to CHANNEL` | Required. The target channel. It gets the new generation. |
| `--create-target` | Allow promote to write the first manifest of `--to` (generation 1). Without it, a target without a manifest is an error. |
| `--dry-run` | Do all reads and checks, write nothing. |
| `--generation N` | The new generation of the target. Default: the one of the target plus one. It must be higher than the one of the target. |
| `--output`, `-o` | `text` (default) or `json`. |

`--channel`, `--manifest-key` and `--replace-invalid-manifest` do not apply (exit 1): the channels are `--from` and `--to`.
The manifest key of a channel is `<prefix>manifests/<channel>.yaml`; with `--config`, the channel of the file has the key of the
file.

What it does:

1. Reads the live manifest of `--from` and of `--to` (`GetObject`, with the ETag of the target).
2. Checks every object of the source manifest in the bucket of the connection: it must exist with the listed size and sha256, as `rollback` does.
   - Objects of other connections (this client reads one bucket) are not checked, but the promote still writes.
   - The output lists them as skipped, and a `warning: ... NOT checked` line on stderr names them.
   - Check them yourself before you promote.
3. Writes the target manifest with the objects of the source, with the conditional write of `publish` (`If-Match` the ETag
   read), then its history copy. Nothing is uploaded, and the source channel is never written.

The new generation is the generation of the target plus one, whatever the generation of the source is: a target at generation 7
promoted from a source at generation 2 becomes 8, and a target at 1 promoted from a source at 9 becomes 2. A generation never
goes down and generation numbers of two channels are not related.

Cases:

| Case | Result |
|---|---|
| The target already lists the objects of the source | `no change`, nothing written, exit 0 |
| `--from` and `--to` are the same channel, share one manifest key, or a name is invalid | exit 2 |
| `--generation` that does not increase | exit 2 |
| `--from` or `--to` missing, or `--channel`, `--manifest-key`, `--replace-invalid-manifest` | usage error, exit 1 |
| The source channel has no manifest | exit 5, names the channel and key |
| The target channel has no manifest, without `--create-target` | exit 5, names the channel and key. This stops a mistyped `--to` from creating a channel; with `--create-target` the target gets generation 1 |
| A manifest key holds another channel than its own | exit 2, nothing written |
| A source manifest that does not decode or is over the limits | exit 5 |
| A listed object no longer exists | exit 5, names the object and its key |
| A listed object has another size or sha256 | exit 5, names the key |
| Another publisher changed the target first (`412`, `409`, or the manifest was deleted) | The manifest is read again; unless it is the one this promote wrote, exit 3 and nothing visible changed. Run it again |
| The history copy of the live target manifest has other bytes | exit 5 before anything is written |
| The new manifest is live but its history copy failed | exit 4; the error says the generation is live. Run any publish, rollback or promote to write it |
| A store call fails | exit 4, safe to repeat |

The source can change between the read and the write: promote copies the manifest it read, and the output names the
generation of the source it copied (`sourceGeneration`).

Output (text):

```text
promoted channel canary generation 3 to channel stable: wrote generation 2 (was 1) to manifests/stable.yaml
checked 2 objects, skipped 0 (other connections)
requests: 4 get, 2 head, 2 put
manifest etag: "..."
history copy: manifests/history/stable/2.yaml
  present       checkout  objects/sha256/85/8500b7b2...c9f7.yaml (96 bytes)
```

With `-o json` the object has `from`, `to`, `manifestKey`, `manifestETag`, `historyKey`, `generation`, `previousGeneration`,
`sourceGeneration`, `changed`, `written`, `dryRun`, `checked`, `skipped`, `requests` and `objects`. It never prints API keys,
credentials or document content.

## Signing

`publish`, `publish rollback` and `publish promote` sign the manifest they write when given `--signing-key-id` and one of `--signing-key-file` and `--signing-key-env` (the key is never a flag value).

- `publish keygen --private-key FILE` creates a key pair: the private key file is written with mode 0600, never printed and never overwritten.
- The publisher signs only what it wrote itself. `rollback` and `promote` refuse (exit 5) a source manifest that no trusted key signed, unless `--sign-unverified-content` says that you inspected it.
- `--trusted-key ID=FILE` adds a public key to trust, for example the one before a rotation.

See [What the publisher signs](../relay-proxy/manifest-signing.md#what-the-publisher-signs).

## Streams

One rule holds for every `semaphore-cli` command:

- **stdout carries results only.** That is the command output and the reports, including a `publish verify` text report that
  lists problems. With `--output json` it is exactly one JSON value: the result, the `verify` report, or the error object.
- **stderr carries every diagnostic.** That is usage and parse errors, and the final `error executing command` line of every command (an unknown flag or subcommand, a bad argument count, `lint`, `evaluate`, `config`, `publish`).
  - With `--output json` the error object is on stdout and the final line is still on stderr, so no other text reaches stdout.

| Case | stdout | stderr | Exit code |
|---|---|---|---|
| Success, text | the result | nothing | 0 |
| Success, `-o json` | one JSON document | nothing | 0 |
| Failure, text | nothing | the diagnostics and the final line | see below |
| Failure, `-o json` | one JSON error object | the final line | see below |
| `publish verify` with problems, text | the report | the final line (`verification failed`) | 5 |
| `publish verify` with problems, `-o json` | the report (one JSON document, `ok: false`) | the final line | 5 |
| Unknown root flag or subcommand | nothing | parse error, usage, and the final line | 1 |
| Argument or flag error of `publish` or `config`, `-o json` | one JSON error object (`usage`) | the final line | 1 |

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success (also `no change` and a dry run) |
| 1 | Every other failure: bad usage (an unknown flag or subcommand, a bad argument count), an unreadable file, an interrupted wait for the lock of a file store, any command that defines no other code |
| 2 | Invalid input: a document, a file that is not regular or is too large, a limit, the source layout, the bootstrap file, a generation that does not increase, a key a file store refuses, or a write to a file store on a platform without a lock |
| 3 | Conflict: another publisher changed the manifest first. Nothing visible changed; run again |
| 4 | A call to the store failed (network, access, throttling). Safe to repeat |
| 5 | The bucket holds a bad state: `verify` found problems, there is no manifest to verify, or the manifest (invalid, over the limits) or an object does not match; for `promote`, also a source or a target channel without a manifest, or a missing or damaged object; for `rollback`, also no history copy of the generation, a history copy that is unusable or differs from the live manifest of its generation, or an object that is missing |

## End to end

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

> [!WARNING]
> API keys in flag-set documents are plain strings until dynamic keys exist. Protect the bucket with access control and
> encryption at rest; the publisher never prints or logs them.

## File store

With `--config`, a `controlPlane.connection` of type `file` is a directory (`path`, which must exist). The explicit flags
(`--bucket`, ...) always mean S3. `publish`, `publish verify`, `--dry-run` and every other flag work as for S3, and the
exit codes are the same.

```yaml
connections:
  control: {type: file, path: ./store}
controlPlane: {connection: control}
```

```shell
semaphore-cli publish ./flags-repo --config bootstrap.yaml
```

The upload protocol is the one above, with files for objects:

- Keys are relative paths below `path`, mapped exactly as the relay maps them. A key that is empty, absolute, has a `..`
  element, or leaves the directory through a symbolic link is refused (exit 2). A key that names a directory or a symbolic
  link that a write would replace is refused too.
- Objects first, manifest last.
  - Every file is written aside under a unique name that starts with `.tmp-`, in the directory of its final name (so on the same file system), flushed with `fsync`, then renamed over the final name.
  - The directory is flushed after the rename, and so is every directory the publish creates.
  - A reader sees the old file or the new one, never a partial file.
  - Missing parent directories are created with mode `0755`, files get `0644` (the umask can only remove bits): nothing is world-writable.
  - On Windows there is no directory flush, and the rename replaces the file. It can fail with an access error while the relay has that file open, and repeating the publish is safe.
- A killed publish leaves at most a `.tmp-*` file. The relay never lists the directory and reads only the keys of the
  manifest, so it ignores them; they are safe to delete.
- Names the store keeps for itself, and names that are not portable, are refused in a key (exit 2), on every platform:
  - a path component that is `.semaphore-publish.lock` or starts with `.tmp-`
  - a Windows device name (`CON`, `PRN`, `AUX`, `NUL`, `COM0` to `COM9`, `LPT0` to `LPT9`, with or without an extension)
  - a name that ends with a dot or a space
  - the characters `< > : " | ? *` and control characters
- The relay itself reads any clean relative key.
- Keys that differ only by letter case name the same file on a case-insensitive file system (the default on macOS and Windows): do not rely on case.
- "Manifest changed since read" is a lock.
  - The conditional write (create only when there is no manifest, else replace only if it still has the content that was read) runs under an exclusive lock on `.semaphore-publish.lock` in the directory (`flock` on Linux, macOS and the BSDs, `LockFileEx` on Windows).
  - Of two concurrent publishers exactly one wins. The other fails with the conflict error and exit code 3, as on S3.
- A busy lock does not hang the command: it is tried again every 50 ms.
  - After 2 seconds the command prints `waiting for the publish lock <path>` once on stderr.
  - It keeps waiting until the lock is free or the command is interrupted (exit 1, the error says the wait for the publish lock ended).
  - A stopped publisher that holds the lock keeps the others waiting: stop it.
  - The system drops the lock when its process ends.
- Limits of the lock: it is advisory (a writer that does not use `semaphore-cli publish` or `s3publish` over this store is not
  excluded), it holds on one host, and it is not reliable on network file systems that do not support these locks (NFS
  before version 4, or mounted without locks): publish to such a store from one host only.
- A body larger than the object limit (the manifest limit for the manifest) is refused (exit 2). On a platform that is
  neither Linux, macOS, a BSD nor Windows, a write fails with a "not supported" error (exit 2); `publish verify` and the relay
  read everywhere.
- Permissions: the publisher needs read, write and create in the directory; `publish verify` needs read only.

## Not yet

Signatures, `--manifest-only`, multiple buckets in one publish and garbage
collection of old objects are separate changes.
