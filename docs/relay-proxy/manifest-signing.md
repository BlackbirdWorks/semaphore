# Manifest signing

The publisher can sign the manifest with an ed25519 key, and the relay can refuse every manifest that does not carry a
valid signature. Verification is off by default. It works on every control-plane store (S3, file and HTTP), because the
signature is one more object next to the manifest, at the manifest key plus `.sig` (`manifests/stable.yaml.sig`).

The signature covers the exact bytes of the manifest. The manifest lists the checksum and size of every object, so a
valid signature covers the whole generation.

## Example

1. Create a key pair. The private key file is created with mode `0600`, is never printed, and an existing file is never
   overwritten. Keys are PEM (PKCS#8 private, PKIX public). Keep the private key with the publisher only.

   ```bash
   semaphore-cli publish keygen --private-key release-2026.key --public-key release-2026.pub
   ```

2. Publish with the key id and the private key, from a file or an environment variable, never a value on the command
   line:

   ```bash
   semaphore-cli publish ./flags --config bootstrap.yaml \
     --signing-key-id release-2026 --signing-key-file /run/secrets/release-2026.key
   # or: --signing-key-env SEMAPHORE_SIGNING_KEY (the variable holds the PEM text)
   ```

3. Turn verification on in the relay:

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

A key id is 1 to 64 characters of `A-Z a-z 0-9 . _ -`. `publicKey` takes the PEM text instead of a file. The section is
part of `controlPlane.manifest`, which is read at start: a change on reload waits for a restart. With `required: false`
or without the section the relay never requests the `.sig` object.

The signing flags apply to `publish`, `publish rollback` and `publish promote`. A rollback or a promote writes a new
generation and signs it with the key it is given. The history copy of each generation gets its own `.sig` object.

## What the relay does

A manifest is accepted only when the signature object holds a signature of its exact bytes by a trusted key id. Every
other case rejects the generation and the relay keeps what it serves, as for an invalid manifest. The rejection is in
`/info` (`config.reader`) and in `semaphore_config_reader_rejections_total`, with one of these reasons. A log line names
the reason and the generation held, never a key or a key id.

| Reason | Case |
|---|---|
| `signature-missing` | The object does not exist or is empty |
| `signature-malformed` | The object is not a valid signature document (or is over 64 KiB) |
| `signature-mismatch` | No signature in the document is for these manifest bytes |
| `signature-unknown-key` | The signature names a key id that is not trusted, or another algorithm |
| `signature-invalid` | The key id is trusted and the signature does not verify |

A relay whose first manifest is rejected, with no state to restore, has no content and reports the reason.

## Cache directory

With `required: true` the relay never serves a generation whose manifest was not verified against a trusted key, except
content it verified earlier in the same process.

- The cache directory keeps the signature that verified the saved manifest. At start the relay verifies the saved
  manifest offline, so a restart with the store unreachable still serves the last generation.
- A saved manifest is not restored when it has no signature (saved while verification was off), has a signature that
  does not fit it, or was signed only by a key that is no longer in `keys`. The relay then starts with no content until
  a poll reads a manifest that verifies.
- With verification on, the first poll after a restart reads the manifest without a condition.
- The cache directory is not a trusted place: whoever can write it cannot get a manifest served without a trusted key.

## What the publisher signs

The publisher signs only bytes it produced in the run, or that it verified against a key it trusts. It never signs
bytes that it merely read from the store, because anyone who can write the store could otherwise plant a manifest and
have the next honest command sign it.

- `publish`: signs the new manifest and its history copy. When the live manifest has no valid signature by a trusted
  key, a warning names the generation, and `--generation` overrides it.
- `publish` with no change writes no signature. To turn signing on for a channel, publish a change, or the same content
  with an explicit higher `--generation`.
- `publish rollback` and `publish promote` sign the new manifest and its history copy. The history copy of `--to`, or
  the live manifest of `--from`, must verify against a trusted key, else exit code 5.
- Trusted keys are the signer's own and the ones given with `--trusted-key ID=FILE` (a PEM public key, repeatable).
  Add the previous key there to roll back to a generation signed before a [rotation](#rotation).
- A history copy with no valid signature stays in the bucket, and a rollback from it is refused with exit code 5. If
  you checked the manifest and every object it lists, repeat the command with `--sign-unverified-content`. It prints a
  warning: the new signature makes that content trusted by every relay that requires signatures.
- A command that fails after the manifest was written (the signature of the history copy could not be stored) leaves
  the new manifest live and exits with code 4. Repeat the command: it writes the missing signature first.

## Rotation

1. Add the new public key to the `keys` of every relay (a restart applies it) while the publisher still signs with the
   old key.
2. Publish with the new key id (`--signing-key-id release-2027 --signing-key-file ...`).
3. Give the publisher the old public key (`--trusted-key old-id=old.pub`) for as long as you want to roll back to, or
   promote, generations that the old key signed. Without it the command is refused with exit code 5.
4. Remove the old key from the relays when no manifest signed with it is wanted any more. A rollback to a generation of
   the old key writes a new generation signed with the new key, so relays need only the new key.

## What it protects against, and what it does not

It protects against a manifest that was changed or written by someone who can write to the control-plane store but does
not hold a trusted private key: a tampered manifest, one taken from another system, a swapped signature. Objects cannot
be swapped under a valid manifest, because their checksums are in it.

It does not protect against:

- **A replay of an old manifest.** An old manifest keeps its valid signature. A relay refuses a lower generation than
  the one it holds, but a relay that starts with no verified generation (no cache directory, or one that was not
  restored) accepts whatever verifies. Restrict write access to the store.
- **A manifest of another deployment signed with the same key.** The channel is inside the signed bytes and the relay
  refuses another channel, but a signed manifest of the same channel from another system is accepted. Use one key per
  deployment and environment, and never share a signing key.
- **A stolen private key**, or a trusted key that stays configured after it should have been removed.
- **Segment members.** Segment definitions are covered. The members of a dynamic segment live in Redis or Valkey, are
  not signed, and need access control.
- **Reading the store.** Documents are not encrypted, see [Security](security.md).
