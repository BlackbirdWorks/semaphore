# Manifest signing

The publisher can sign the manifest with an ed25519 key, and the relay can refuse every manifest that does not carry a
valid signature. Verification is off by default. It works on every control-plane store (S3, file and HTTP), because the
signature is one more object next to the manifest.

## What is signed

The signature covers the exact bytes of the manifest as stored, never a re-marshalled form. The manifest lists the
SHA-256 checksum and the size of every object it names, and the relay checks every download against its entry. Every
object the relay loads from the control plane (flag files, flag-set documents, segment definitions) is named in the
manifest and bound to it by that checksum, and so is every object it restores from the state directory (it hashes the
bytes again). A valid signature over the manifest therefore covers the whole generation.

The signature object is at the manifest key plus `.sig` (`manifests/stable.yaml.sig`). It is a small JSON document:

```json
{
  "version": 1,
  "signatures": [
    {
      "algorithm": "ed25519",
      "keyId": "release-2026",
      "manifestSha256": "9f2c...",
      "signature": "base64..."
    }
  ]
}
```

`manifestSha256` is a lookup hint: the relay always checks the signature over the bytes it read. The document keeps the
signatures of the last 8 manifests (see [Order of writes](#order-of-writes)). The `algorithm` field leaves room for
another algorithm later; the relay trusts `ed25519` only.

## Keys

Create a pair. The private key file is created with mode `0600` and is never printed; an existing file is never
overwritten.

```bash
semaphore-cli publish keygen --private-key release-2026.key --public-key release-2026.pub
```

Keys are PEM: the private key is PKCS#8, the public key is PKIX (`openssl genpkey -algorithm ed25519` makes a
compatible private key). Keep the private key with the publisher only. A key id is 1 to 64 characters of
`A-Z a-z 0-9 . _ -`.

## Publish with a signature

Give the publisher the key id and where the private key is: a file or an environment variable, never a value on the
command line.

```bash
semaphore-cli publish ./flags --config bootstrap.yaml \
  --signing-key-id release-2026 --signing-key-file /run/secrets/release-2026.key
# or: --signing-key-env SEMAPHORE_SIGNING_KEY (the variable holds the PEM text)
```

The flags apply to `publish`, `publish rollback` and `publish promote`; each writes the signature of the exact bytes of
the manifest it writes (a rollback or a promote writes a new generation, so it signs it with the key it is given). The
history copy of every generation (`manifests/history/<channel>/<generation>.yaml`) gets its own signature object
next to it (`<generation>.yaml.sig`). A publication that changes nothing still writes the signature of the live
manifest when it is missing, so adding signing to an existing channel is one publish. From Go, set
`s3publish.Config.Signer` (a `manifestsig.Signer`, package `controlplane/manifestsig`).

## Turn verification on

```yaml
controlPlane:
  connection: control
  manifest:
    key: manifests/stable.yaml
    signatures:
      required: true
      keys:
        - {id: release-2026, publicKeyFile: /etc/semaphore/release-2026.pub}
```

`publicKey` takes the PEM text instead of a file. With `required: false`, or without the `signatures` section, the
relay never requests the `.sig` object: the poll costs what it costs without signing. The keys are checked for form
even then, so a staged key that is wrong is found before the switch.

The section is part of `controlPlane.manifest`, which is read at start: a change on reload is kept out and named in
`pendingRestart` (`controlPlane.manifest`).

With verification on, the relay requests the signature object when it reads a new manifest, and again while the last
manifest it read was rejected for its signature (see below). A steady state costs one request per poll, as before.

## What a relay does

A manifest is accepted only when the signature object holds a signature of its exact bytes by a trusted key id. Every
other case rejects the generation and the relay keeps what it serves, exactly as for an invalid manifest: the rejection
is in `/info` (`config.reader`) and in `semaphore_config_reader_rejections_total`, with one of these reasons. A log line
names the reason and the generation held, never a key or a key id.

| Reason | Case |
|---|---|
| `signature-missing` | the object does not exist or is empty |
| `signature-malformed` | the object is not a valid signature document (or is over 64 KiB) |
| `signature-mismatch` | no signature in the document is for these manifest bytes (for example the signature of another manifest) |
| `signature-unknown-key` | the signature for these bytes names a key id that is not trusted, or another algorithm |
| `signature-invalid` | the key id is trusted and the signature does not verify (the manifest or the signature was changed) |

At start with no state to restore, a relay whose first manifest is rejected behaves as for an invalid manifest today: it
has no content and reports the reason. A manifest restored from the state directory is served at once (it was accepted
by an earlier run, and the directory holds no signature); the relay reads the manifest again on its first poll and
verifies it. If that manifest has no valid signature, the relay keeps serving the restored generation until a manifest
that verifies replaces it.

A manifest that failed only because its signature was not there yet is verified again when the signature object
changes, even though the ETag of the manifest did not: the relay keeps the rejected bytes, and a poll that finds the
manifest unchanged reads the signature object (conditionally) while that rejection stands. A signature object that
cannot be read (a store error) fails the poll, and the manifest is read again on the next one.

## Order of writes

The manifest and its signature are two objects, so a reader can see one of them new and the other old. The publisher
avoids a transient rejection this way: it writes the signature document first, with the signature of the new manifest
added to the signatures of the last manifests, and the manifest after it. A relay that still holds the old manifest, or
reads the new one, finds a signature of the bytes it has. The relay reads the manifest first and the signature after
it, so the signature it reads is at least as new as the manifest. The signature write is conditional (create-only, or on
the ETag read), so two publishers cannot drop each other's entry; the manifest keeps its own conditional write. A
publisher that loses the manifest write leaves a signature entry for a manifest that was never live, which is harmless.

## Rotation

1. Add the new public key to the `keys` of every relay (a restart applies it) while the publisher still signs with the
   old key.
2. Publish with the new key id (`--signing-key-id release-2027 --signing-key-file ...`).
3. Remove the old key from the relays when no manifest signed with it is wanted any more (an old key id left in the
   signature document is ignored). Rolling back to a generation signed with the old key needs the old key trusted, or a
   `publish rollback` signed with the new key, which writes a new signature for a new generation.

## What it protects against, and what it does not

It protects against a manifest that was changed or written by someone who does not hold a trusted private key but can
write to the control-plane store: a tampered manifest, a manifest taken from another system, and a swapped signature.
Objects cannot be swapped under a valid manifest, because their checksums are in it.

It does not protect against:

- **A replay of an old manifest.** An old manifest keeps its valid signature, and so does its signature document entry.
  The relay refuses a lower generation than the one it holds in memory (`lower-generation`), but a restarted relay with
  no state directory has no generation to compare with and accepts whatever verifies. Restrict write access to the store,
  and keep the history copies as they are.
- **A stolen private key**, or a publisher that signs what it should not.
- **A trusted key that stays configured** after it should have been removed.
- **Reading the store.** Documents are not encrypted; a signature is not confidentiality (see [Security](security.md)).
- **An object of a connection that is not the manifest connection.** Such an object is still bound by its checksum in the
  signed manifest; the signature does not authenticate the server that answers for it, only the content.

The legacy retriever kinds that return with issue #57 are outside this page: a retriever that loads a document without a
manifest is not covered by a manifest signature.
