# Publish to S3 (`s3publish`)

`github.com/blackbirdworks/semaphore/controlplane/s3publish` is the upload protocol of the control plane. A control plane
service imports it next to [`controlplane`](controlplane.md) and gets "objects first, manifest last" with conditional
writes. [`semaphore-cli publish`](../tooling/publish.md) is built on it.

- It imports no `internal` package. It needs an `API`: the three calls `GetObject`, `HeadObject` and `PutObject`, which a
  `*s3.Client` of the AWS SDK for Go v2 implements.
- It never sends a `LIST` or a `DELETE`.

## Example

```go
client := s3.NewFromConfig(awsCfg) // your client, region, endpoint and credentials

pub, err := s3publish.New(client, &s3publish.Config{
    Bucket:     "acme-control",
    Channel:    "stable",
    Connection: "control", // the connection name of the relay's bootstrap file
    // ManifestKey defaults to manifests/stable.yaml; Prefix goes before every key.
})
if err != nil {
    return err
}

res, err := pub.Publish(ctx, s3publish.Request{
    Objects: []s3publish.Object{
        {Name: "checkout-flags", Kind: controlplane.KindFlags, Format: controlplane.FormatYAML, Body: flagsYAML},
        {Name: "flagsets", Kind: controlplane.KindFlagSets, Format: controlplane.FormatYAML, Body: setsYAML},
    },
})
switch {
case errors.Is(err, s3publish.ErrConflict):
    // another publisher won; nothing visible changed. Read again and decide.
    return err
case errors.Is(err, s3publish.ErrInvalid):
    // nothing was written; the error wraps the controlplane error.
    return err
case err != nil:
    // a store call failed (*s3publish.OperationError); repeating is safe.
    return err
}

// res is nil whenever err is not nil: use it only here.
fmt.Println(res.Generation, res.Uploaded, res.Present, res.Written)
```

## API

| Name | Meaning |
|---|---|
| `New(api API, cfg *Config) (*Publisher, error)` | No S3 call. `Bucket`, `Channel` and `Connection` are required. |
| `(*Publisher).Publish(ctx, Request) (*Result, error)` | Validate, upload absent objects, write the manifest last. |
| `(*Publisher).Verify(ctx) (*Report, error)` | Read the manifest and every object of the connection; per-object problems in the report. |
| `(*Publisher).Rollback(ctx, RollbackRequest) (*Result, error)` | Write a new, higher generation with the objects of an older one, from its [history copy](#history-and-rollback). Nothing is uploaded. |
| `(*Publisher).Promote(ctx, PromoteRequest) (*Result, error)` | Write a new generation of this channel with the objects that another channel (`From`) lists now. See [Channels and promote](#channels-and-promote). |
| `CheckChannel(name) error`, `ManifestKeyFor(prefix, channel) string` | The rule for a channel name (`ErrConfig`) and the default manifest key of a channel. |
| `(*Publisher).HistoryKey(generation) string` | The key of the history copy of a generation. |
| `Request.DryRun` | The same reads and no write. |
| `Request.Generation` | Zero: the generation in the bucket plus one. An explicit value must be higher. |
| `Request.ReplaceInvalidManifest` | Replace a manifest in the bucket that is unreadable, invalid or over the limits. Needs an explicit `Generation`; still `If-Match`. |
| `Config.Check` | `func(*Object) error`, run for every object before any call, and by `Verify` for every object it read: the hook for validation beyond `controlplane`, such as the engine (see below). |
| `Config.MaxObjectBytes`, `MaxTotalBytes`, `MaxManifestBytes`, `MaxObjects` | The limits of the reader; zero means its defaults (16 MiB, 1 GiB, 16 MiB, 20000). |
| `Config.Concurrency` | Object calls at a time; zero means 8. |
| `Object.Source` | Where a document came from (a path), used only in error messages. |

Errors (test with `errors.Is` and `errors.As`):

- `ErrInvalid` (wraps the `controlplane` error), `ErrConfig`, `ErrConflict`, `ErrGeneration`, `ErrChannelMismatch`, `ErrPreviousManifest`, `ErrObjectMismatch`, `ErrNoManifest`.
- The history errors: `ErrHistory`, `ErrHistoryConflict`, `ErrNoHistory`, `ErrHistoryCorrupt`, `ErrObjectMissing`.
- `ErrNoSource` and `ErrNoTarget` (promote).
- `*OperationError` (operation, key and the client error).

A missing bucket (`NoSuchBucket`, any 404 that is not `NoSuchKey` or `NotFound`) is an `*OperationError`, never "no manifest" and never a conflict.

## Keys and the reader

A manifest key that is also the key of one of the objects (its key is decided by its content) is refused (`ErrManifestKey`): the
manifest would overwrite the object it lists.

The keys written in the manifest are absolute keys of the bucket: `Config.Prefix` is put before them by the publisher and the
reader must not add a prefix. `Config.Connection` must be the control-plane connection name of the relay.

## Limits

Before any call the publisher refuses what the reader rejects, with `ErrInvalid` naming the object (never its content):

- an object of 0 bytes or over `MaxObjectBytes`
- the distinct objects over `MaxTotalBytes`
- a marshalled manifest over `MaxManifestBytes`
- more than `MaxObjects` entries

`Verify` applies the same limits. The defaults are exported by `controlplane` (`DefaultMaxObjectBytes`, `DefaultMaxTotalBytes`, `DefaultMaxManifestBytes`, `DefaultMaxObjects`).

## Publishing to a directory

`API` is the three calls of an S3 client.

- For a file store, `controlplane/filepublish` has a `Store` that implements it over a directory, so the same `Publisher` and the same protocol write a `file` connection: `filepublish.New(dir)` and `s3publish.New(store, &cfg)` (any non-empty `Bucket`).
- The write rules (rename, lock, permissions) are in the [publish page](../tooling/publish.md#file-store).

## Checking flag files with the engine

`s3publish` imports only `controlplane` and the AWS SDK, on purpose. To also run the engine of the relay on every flag file,
pass the `controlplane/flagcheck` package through the hook:

```go
cfg.Check = func(obj *s3publish.Object) error {
    if obj.Kind != controlplane.KindFlags {
        return nil
    }

    return flagcheck.Check(obj.Body, obj.Format) // the loader and IsValid the relay uses; names the flag
}
```

`flagcheck` imports the engine (heavy): only importers of `flagcheck` pull it.

- A refusal is `ErrInvalid` and writes nothing.
- `Verify` runs the same hook, so a stored flag file that the relay would reject is `invalid-content` even when its size and checksum match.
- A flag file that a manifest lists with `format: toml` is not read by the format package. `Verify` accepts it as far as the structure goes and leaves it to the hook (`flagcheck` reads TOML).

A generation of `math.MaxUint64` in the bucket has no successor: a changed publication is refused with `ErrGeneration`.

## History and rollback

Every manifest that goes live is also stored, write-once, at `HistoryKey(generation)`:
`<Prefix>manifests/history/<channel>/<generation>.<ext>`. A copy exists only for a manifest that was live. Copies are
never listed or deleted: keep `objects/` and `manifests/history/` as long as you want to be able to restore.

`Rollback(ctx, RollbackRequest{To: n})` writes a new manifest with the objects of generation `n` and the next generation
(or `RollbackRequest.Generation`). It uploads nothing.

- Every object of the copy in the bucket of `Config.Connection` must still exist with the listed size and sha256
  (`ErrObjectMissing`, `ErrObjectMismatch`). Objects of other connections are in `Result.Skipped`, unchecked.
- When the bucket already lists those objects, `Result.Changed` is false and nothing is written.
- Errors: `n` of 0 is `ErrInvalid`, `n` above the generation in the bucket is `ErrGeneration`, no manifest is
  `ErrNoManifest`, no copy is `ErrNoHistory`, an unusable copy is `ErrHistoryCorrupt`, a lost race is `ErrConflict`.

## Channels and promote

A `Publisher` serves one channel: `Config.Channel`, at `Config.ManifestKey` (default `ManifestKeyFor(Prefix, Channel)`).
A channel name must not be empty, contain a slash or a backslash, or be `.` or `..` (`ErrConfig`). A manifest key that
holds another channel is `ErrChannelMismatch` and nothing is written.

`Promote(ctx, PromoteRequest{From: "canary"})` on the publisher of the target channel writes the target manifest with the
objects that `From` lists now. Objects are checked as for a rollback, and nothing is uploaded.

- The generation is the one of the target plus one (or `PromoteRequest.Generation`, which must be higher), whatever the
  source generation is.
- When the target already lists these objects, `Result.Changed` is false. `Result.PromotedFrom` and
  `Result.SourceGeneration` say what was copied.
- A source without a manifest is `ErrNoSource`. A target without a manifest is `ErrNoTarget`, unless
  `PromoteRequest.CreateTarget` is set.
- `From` equal to `Config.Channel` is `ErrInvalid`.

## Guarantees

- A manifest in the bucket never lists an object that is not there. The generation strictly increases.
- Of two publishers that write different manifests over the same one, exactly one wins and the other gets `ErrConflict`.
  The library does not retry: with `Generation` zero a repeat publishes over the winner's manifest, with an explicit
  generation it fails until the number is higher.
- A transient store failure (a timeout, a 5xx) is safe to repeat. A permanent one (access denied, a missing bucket)
  fails the same way again.
- Old objects are not deleted. Objects left by an interrupted publish are harmless.
- The IAM identity needs `s3:GetObject` and `s3:PutObject`, and `s3:GetObjectVersion` for a manifest that pins a
  `versionId`. Without `s3:ListBucket` S3 answers a missing key with 403: the publisher returns an `*OperationError` that
  names the cause and never takes the object for present or the manifest for absent.

## Verify

`Verify` checks each entry like the relay: some problems fail one entry and the others are still checked, others
reject the manifest (`manifest-invalid`) and nothing is read.

`Verify` reads the manifest and each object of `Config.Connection` (the pinned `versionId` of an entry, when it has one; an
absent version is `missing`) and reports `Problem{Object, Key, Code, Detail}`.

- The codes are: `missing`, `unreadable`, `invalid-entry`, `size-mismatch`, `checksum-mismatch`, `invalid-content`,
  `manifest-invalid`, or the `controlplane` code of a validation problem such as `unresolved-source`.
- Objects of other connections are in `Skipped`. `Problems` is in manifest order.
- `Checked` counts the objects whose bytes were read and compared; `Attempted` counts the reads that were tried.
- `ErrNoManifest` and `*OperationError` are returned as errors.
- The `Detail` never holds document content, so no API key. The text of an error from a `Config.Check` hook is reported
  as given, made single-line and cut to `MaxHookDetail` (200) characters; `controlplane/flagcheck` messages hold no value
  or query text.
