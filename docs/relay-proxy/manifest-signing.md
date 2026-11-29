# Manifest signing

The publisher can sign the manifest with an ed25519 key, and the relay can refuse every manifest that does not carry a
valid signature. Verification is off by default. It works on every control-plane store (S3, file and HTTP), because the
signature is one more object next to the manifest.

## What is signed

The signature covers the exact bytes of the manifest as stored, never a re-marshalled form.

- The manifest lists the SHA-256 checksum and the size of every object it names, and the relay checks every download
  against its entry.
- Every object the relay loads from the control plane (flag files, flag-set documents, segment definitions) is named
  in the manifest and bound to it by that checksum. The reader has one request path for objects and checks size and
  checksum on it.
- Every object it restores from the state directory is bound the same way (it hashes the bytes again).
- A valid signature over the manifest therefore covers the whole generation.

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

`manifestSha256` is a lookup hint: the relay always checks the signature over the bytes it read.

- The document keeps the signatures of the last 8 manifests (see [Order of writes](#order-of-writes)).
- The signature of the manifest that is live is never dropped to make room, so a publish that fails after its
  signature was written leaves the live manifest verifiable.
- The `algorithm` field leaves room for another algorithm later; the relay trusts `ed25519` only.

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

The flags apply to `publish`, `publish rollback` and `publish promote`.

- Each writes the signature of the exact bytes of the manifest it writes. A rollback or a promote writes a new
  generation, so it signs it with the key it is given.
- The history copy of every generation (`manifests/history/<channel>/<generation>.yaml`) gets its own signature object
  next to it (`<generation>.yaml.sig`).
- A publication that changes nothing writes no signature (see [What the publisher signs](#what-the-publisher-signs)).
- From Go, set `s3publish.Config.Signer` (a `manifestsig.Signer`, package `controlplane/manifestsig`).
- A `Signer` never prints its key, by value or by pointer, in `fmt`, JSON, YAML and `slog`.

## What the publisher signs

The publisher signs only bytes that it produced in the run, or that it verified against a key it trusts. It never signs
bytes that it merely read from the store, because anyone who can write the store (the adversary that signatures exist
for) could otherwise put a manifest of their own there and have the next honest command sign it.

| Command | What is signed | What is only copied or verified |
|---|---|---|
| `publish` | the new manifest, and its history copy (the generation is the stored one plus one, so it is read from the store: when the live manifest has no valid signature by a trusted key, a warning names the generation, and `--generation` overrides it) | the manifest it replaces is not signed; its history copy gets the signature entries that the live signature document already holds for exactly those bytes (copied, never made), or stays unsigned with a warning |
| `publish` with no change | nothing: the live manifest also carries a generation and a creation time that came from the store, so it is not bytes the publisher produced | the history copy gets copied entries only; an unsigned live manifest stays unsigned, with a warning; to turn signing on for a channel, publish a change or the same content with an explicit higher `--generation` |
| `publish rollback` | the new manifest, and its history copy | the history copy of `--to` must verify against a trusted key, else exit 5 |
| `publish promote` | the new manifest, and its history copy | the live manifest of `--from` must verify against a trusted key, else exit 5 |

A rollback or a promotion builds its manifest from the object list of the manifest it reads, and signs the result, so
the manifest it reads must itself be verified: a planted history copy or a planted source channel would otherwise turn
into a signed manifest.

- The keys it trusts for that are the signer's own and the ones given with `--trusted-key ID=FILE` (a PEM public key,
  repeatable; Go: `s3publish.Config.TrustedKeys`).
- Add the previous key there to roll back to a generation that was signed before a [rotation](#rotation).
- Copying the signature entries of a predecessor needs no key, so a rotation never loses the signature of a history
  copy.

A history copy that has no valid signature (the channel was published before signing was turned on, or someone
replaced it) stays in the bucket, and a rollback or a promotion from it is refused with exit 5.

- If you inspected the content and want it signed anyway, repeat the command with `--sign-unverified-content` (Go:
  `SignUnverified` of the request).
- It is off by default and the command prints a warning when it is used.
- It is a statement that you checked the manifest and every object it lists: the new signature makes that content
  trusted by every relay that requires signatures.

A command that fails after the manifest was written (the signature of the history copy could not be stored) leaves the
new manifest live and says so (`generation N is live; only its history copy failed`, exit code 4). Repeat the command:
it writes the missing signature before anything else.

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
other case rejects the generation and the relay keeps what it serves, exactly as for an invalid manifest.

- The rejection is in `/info` (`config.reader`) and in `semaphore_config_reader_rejections_total`, with one of these
  reasons.
- A log line names the reason and the generation held, never a key or a key id.

| Reason | Case |
|---|---|
| `signature-missing` | the object does not exist or is empty |
| `signature-malformed` | the object is not a valid signature document (or is over 64 KiB) |
| `signature-mismatch` | no signature in the document is for these manifest bytes (for example the signature of another manifest) |
| `signature-unknown-key` | the signature for these bytes names a key id that is not trusted, or another algorithm |
| `signature-invalid` | the key id is trusted and the signature does not verify (the manifest or the signature was changed) |

At start with no state to restore, a relay whose first manifest is rejected behaves as for an invalid manifest today: it
has no content and reports the reason.

The rule is one sentence: with `required: true` the relay never serves a generation whose manifest bytes were not
verified against a key it trusts now, except content it verified earlier in the same process. For the
[state directory](../concepts/control-plane-polling.md) this means:

- With verification on, the state directory keeps the signature document that verified the saved manifest, next to it.
- At start the relay verifies the saved manifest against the saved signature document and the keys in the bootstrap file,
  offline: a restart with the store unreachable still serves the last generation, as without signing.
- A saved manifest is not restored when it:
  - has no signature (the state was written while verification was off)
  - has a signature that does not fit it (the file was changed)
  - was signed only by a key that is no longer in `keys`

  The relay then starts as if there were no state: it has no content until the first poll reads a manifest that
  verifies. The rejection counts in `semaphore_config_reader_rejections_total` with the signature reason, and a warn
  log line says that the restored state was not signed by a trusted key.
- A name that was served stale when the state was saved (its newest object could not be fetched) is not restored with
  its old content: that content is checked by the checksum of an older manifest that is not saved with a signature. With
  verification on the name has no content until the first poll fetches its object.
- The saved ETag is not covered by the signature, so with verification on it is not sent: the first poll reads the
  manifest without a condition.
  - Why: otherwise someone who can write the state directory could pair an older, validly signed manifest with the
    ETag of the current one and keep the old generation through a 304.
  - Objects are looked up by the checksum of their bytes, so an extra, changed or missing saved object cannot be
    served under another name. A missing one is fetched.
- The state directory is not a trusted place: whoever can write it cannot get a manifest served without a trusted key.
  What is saved is only ever written again from a verified manifest.
- With verification off the signature is neither saved nor checked, and a restored manifest is served as before.

A manifest that failed only because its signature was not there yet is verified again when the signature object
changes, even though the ETag of the manifest did not.

- The relay keeps the rejected bytes.
- A poll that finds the manifest unchanged reads the signature object (conditionally) while that rejection stands.
- A signature object that cannot be read (a store error) fails the poll, and the manifest is read again on the next
  one.

## Order of writes

The manifest and its signature are two objects, so a reader can see one of them new and the other old. The publisher
avoids a transient rejection this way:

- It writes the signature document first, with the signature of the new manifest added to the signatures of the last
  manifests, and the manifest after it.
- A relay that still holds the old manifest, or reads the new one, finds a signature of the bytes it has.
- The relay reads the manifest first and the signature after it, so the signature it reads is at least as new as the
  manifest.
- The signature write is conditional (create-only, or on the ETag read), so two publishers cannot drop each other's
  entry. The manifest keeps its own conditional write.
- An entry that is already stored for the same manifest and key id but with other signature bytes is replaced.
- A document that a relay would reject (one malformed entry) is rewritten from its well-formed entries.
- A publisher that loses the manifest write leaves a signature entry for a manifest that was never live, which is
  harmless.

## Rotation

1. Add the new public key to the `keys` of every relay (a restart applies it) while the publisher still signs with the
   old key.
2. Publish with the new key id (`--signing-key-id release-2027 --signing-key-file ...`).
3. Give the publisher the old public key (`--trusted-key old-id=old.pub`) as long as you want to roll back to, or
   promote, generations that the old key signed. Without it the command is refused with exit 5.
4. Remove the old key from the relays when no manifest signed with it is wanted any more (an old key id left in the
   signature document is ignored). A `publish rollback` to a generation of the old key writes a new generation signed with
   the new key, so the relays need only the new key; only the publisher needs the old one, for step 3.

## What it protects against, and what it does not

It protects against a manifest that was changed or written by someone who does not hold a trusted private key but can
write to the control-plane store: a tampered manifest, a manifest taken from another system, and a swapped signature.
Objects cannot be swapped under a valid manifest, because their checksums are in it.

It does not protect against:

- **A replay of an old manifest.**
  - An old manifest keeps its valid signature, and so does its signature document entry.
  - The relay refuses a lower generation than the one it holds (`lower-generation`).
  - It holds a generation only in memory and, with a state directory, from the last restore.
  - A relay that starts with no verified generation accepts whatever verifies, an old generation included. That is:
    no state directory, an empty one, or one that was not restored because of its signature.
  - The same holds for the history copies, which stay signed.
  - Restrict write access to the store.
- **A manifest of another deployment under the same key.**
  - The signature covers the bytes of the manifest and nothing else: it names no bucket and no manifest key.
  - The channel is inside the signed bytes, and a relay that sets `controlPlane.manifest.channel` refuses a manifest
    of another channel (`channel-mismatch`), so a signed `beta` manifest copied to the `stable` key is refused.
  - A signed manifest of the same channel from another bucket or system that is signed by the same key is accepted.
  - Use one key per deployment and per environment, and never share a signing key.
- **A stolen private key**, or a publisher that signs what it should not.
- **A trusted key that stays configured** after it should have been removed.
- **Segment membership.** Segment definitions are objects of the manifest and are covered. The members of a dynamic
  segment live in the segment stores (Redis or Valkey) named in the bootstrap file, are not part of the manifest and are
  not signed; protect those stores by access control.
- **Reading the store.** Documents are not encrypted; a signature is not confidentiality (see [Security](security.md)).
- **An object of a connection that is not the manifest connection.** Such an object is still bound by its checksum in the
  signed manifest; the signature does not authenticate the server that answers for it, only the content.

The legacy retriever kinds that return with issue #57 are outside this page: a retriever that loads a document without a
manifest is not covered by a manifest signature.
