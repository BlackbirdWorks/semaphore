# Manifest and document model

The control plane publishes three kinds of document to a store: a manifest, flag-set documents and flags objects. The
relay reads them and builds what it serves. [`semaphore-cli publish`](../tooling/publish.md) writes them, and the
[control plane package](../go-module/controlplane.md) validates them.

## Example

A manifest for the channel `stable` that lists one flags object:

```yaml
apiVersion: semaphore/v1
kind: Manifest
channel: stable
generation: 7
createdAt: 2026-01-02T03:04:05Z
objects:
  - name: checkout-flags
    kind: flags
    connection: flags-eu
    key: objects/sha256/fd/fd6823b78a365e492abfd50adb2f3b2ff1a2a912a3940a038a648e6e6a892993.yaml
    format: yaml
    checksum:
      algorithm: sha256
      value: fd6823b78a365e492abfd50adb2f3b2ff1a2a912a3940a038a648e6e6a892993
    size: 209
```

Do not write manifests by hand: `semaphore-cli publish` computes the checksums and keys.

## The pieces

| Piece | What it is |
|---|---|
| Manifest | One small document per channel. It lists the source objects with a checksum for each. The relay polls it |
| Source object | A stored file the manifest lists: a flags object, a flag-set document or a segments document |
| Flag set | Named flags and API keys, defined by a flag-set document that names the objects holding its flags |
| Object name | The logical name of an object. Flag sets refer to objects by name, never by bucket or key |

A manifest entry names the connection that holds its object. The manifest and the documents never hold a credential,
a server setting or an admin key. The bootstrap file holds those.

## Generation and channel

- A manifest has a `generation`, a whole number that starts at 1 and only grows.
- A lower generation is ignored (`lower-generation`). The same generation with other objects or another checksum is
  rejected (`generation-conflict`). The same generation with the same content changes nothing.
- The manifest `channel` must equal `controlPlane.manifest.channel` of the bootstrap file (default `stable`), or it is
  rejected (`channel-mismatch`).

## Checksums

- The checksum of an object is the sha256 of its exact bytes, in lower-case hex. The relay computes it on every
  download and compares it, and the size, with the manifest. A different checksum or size rejects that object
  (`checksum-mismatch`, `size-mismatch`).
- An object key is not empty and has no leading slash (`invalid-key` otherwise). The format recommends the content
  addressed form `objects/sha256/<2 hex>/<hex>.<ext>`.
- An object whose checksum the relay already holds is not downloaded or built again.

## Order of writing

The publisher writes the objects first and the manifest last, with a conditional write, so a manifest never lists
content that is not readable yet. `semaphore-cli publish` does this.

## Last known good

Each level keeps its own last valid version. A failure at one level never freezes the levels above it.

| Level | Failure | What the relay keeps |
|---|---|---|
| Manifest | Not reachable, not valid, lower generation | The held manifest and everything built from it |
| Source object | Missing, wrong checksum, not parsable | The last valid content of that object; the others apply |
| Flag-set entry | An invalid entry in a valid document | The last valid definition of that flag set |
| Flag | An invalid definition in a valid object | The last valid definition of that flag; the others apply |

An object or flag that a valid manifest removes is not a failure: it disappears. A
[state directory](../relay-proxy/bootstrap-config.md#controlplane) lets a restarted replica serve the last good content
while the store is unreachable. The state of each level is in `/info` under `config`, see the
[runbook](../relay-proxy/runbook.md).
