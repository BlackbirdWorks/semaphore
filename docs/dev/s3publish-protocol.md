# s3publish: protocol and verify rules

For people who work on the publisher or on the manifest reader. A user of `s3publish` needs [Publish to S3](../go-module/s3publish.md).

## Protocol

1. Validate the request with the `controlplane` functions (names, kinds, formats, source references, duplicate keys and API
   keys across documents, object limit). No call is made when it fails.
2. `GetObject` the manifest with its ETag. An invalid manifest, one over the limits or of another channel is an error,
   never an overwrite (unless `ReplaceInvalidManifest` with an explicit generation).
3. Upload each absent object: `HeadObject`, then `PutObject` with `If-None-Match: *` and the sha256. An existing object
   must have the same size and sha256, else `ErrObjectMismatch`. At most `Concurrency` at a time; the first error cancels
   the rest.
4. Write the history copy of the manifest being replaced, if it is absent.
5. `PutObject` the manifest, alone and after every object, with `If-Match: <ETag>` (or `If-None-Match: *` for the first).
   A lost race is `ErrConflict`; an identical manifest written by an earlier attempt of yours is success.
6. `PutObject` the history copy of the new manifest, create-only. A failure here is `ErrHistory` with `Result.Written`
   true: the manifest is live, and repeating `Publish` or `Rollback` writes the copy.

The manifest is YAML, or JSON when the manifest key ends in `.json`. A generation of `math.MaxUint64` in the bucket has no
successor: a changed publication is refused with `ErrGeneration`.


## Verify classification

Like the relay, `Verify` fails some entries alone and rejects the manifest for the others (a test pins this table):

| Problem of an entry | Classification |
|---|---|
| size 0 | `invalid-entry` of that entry; the others are checked |
| size over the object limit (16 MiB by default) | `invalid-entry` of that entry; the others are checked |
| key with a leading slash | `invalid-entry` of that entry; the others are checked |
| negative size | `manifest-invalid`: nothing is read |
| empty key | `manifest-invalid`: nothing is read |
| bad checksum, bad name, unknown kind or format, any other rule of `ValidateManifest` | `manifest-invalid`: nothing is read |
| not parseable, wrong header, too many entries, distinct objects over the total limit | `manifest-invalid`: nothing is read |

In the first three rows the entry is a `ProblemInvalidEntry`, it is not read, and the other entries are still checked. In the others the report holds one `ProblemManifestInvalid` and nothing is read.

A publication refuses to write such an entry, but a manifest in the bucket that lists one is a valid manifest to publish over (no `ReplaceInvalidManifest`).

