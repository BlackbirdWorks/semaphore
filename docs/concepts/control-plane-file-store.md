# Control-plane file store

The file store serves the manifest and its objects from a directory of the machine instead of S3. Use it when the
connection of the control plane has `type: file`.

- Development and tests: a directory with a manifest and its objects, no emulator needed.
- A mounted volume that another process fills: a Kubernetes ConfigMap or Secret mount, an NFS or CSI volume.
- Not for production fleets that already have a bucket: S3 is built to spread the load.

## Example

```yaml
version: 2
connections:
  control:
    type: file
    path: /etc/semaphore/control
controlPlane:
  connection: control
  manifest: {key: manifests/stable.yaml, channel: stable, pollInterval: 10s}
```

Keys are relative slash paths under `path`. The manifest key and every object `key` are read as `<path>/<key>`:

```text
/etc/semaphore/control/
  manifests/stable.yaml
  objects/sha256/ab/ab12....json
```

`semaphore-cli publish` can write a file store, see [publish](../tooling/publish.md#file-store). A publisher of your own
writes each file atomically: a temporary file in the same directory, then a rename over the final name.

## Keys and links

- A key is refused (`denied`) when it is empty, starts or ends with `/`, has a `.`, `..` or empty element (`a//b`), or
  contains a backslash or a NUL byte.
- The relay cannot read outside `path`. A symbolic link that stays inside is followed. A link that points outside, an
  absolute link and a link loop are refused (`denied`). A dangling link is a missing file.
- A hard link inside `path` to a file outside it is read like any file, and the store cannot prevent that. Whoever can
  write in the directory is trusted: mount it read-only into the relay.
- Only regular files are served. A directory, device, socket or FIFO is refused (`denied`).
- A file that does not exist is missing, like an S3 `404`. A permission error is `denied`. Any other I/O error, and a
  root directory that is gone (an unmounted volume), is retryable: the relay recovers when the volume is back, without a
  restart.
- An object `a` and an object `a/b` cannot exist together. Keys written by the publisher never clash.
- A manifest that lists a `versionId` for a file connection is not served: a file has no versions.

## Change detection

The relay polls: a change is seen at the next poll, never earlier (there is no file watch). The ETag of a file is the
quoted sha256 of its bytes, and "not modified" is answered only when the digest of the whole current content matches. A
rewrite in place that keeps size, modification time and inode is still seen. The ETag is the same on every machine and
after a restart.

An unchanged poll hashes the manifest file once: about 0.2 ms for a 100 KiB manifest. Objects are not read on a quiet
poll.

## Partial writes

A writer that is not atomic can be caught in the middle by a poll.

- A half-written object is refused (`size-mismatch` or `checksum-mismatch`), the last good content stays, and the next
  poll reads it again.
- A half-written manifest that does not decode is rejected and the previous one stays.
- A manifest cut at a place where it still decodes cannot be told from a complete one: write the manifest atomically.

## ConfigMap and Secret mounts

Kubernetes mounts a ConfigMap as a tree of relative links, swapped atomically on every update. The store follows them.

- A poll that reads while the old directory is removed can find the file missing. It fails once and the next poll
  succeeds.
- A mounted ConfigMap updates after a delay set by the kubelet, with no fixed bound.
- A ConfigMap is limited to 1 MiB.
- A `subPath` mount never updates: mount the whole directory.

## Limits

- Linux, macOS and the BSDs are supported. Windows builds, but names such as `NUL` are refused and a file open for
  writing may be locked. Plan 9 and `js` are not supported.
- A process that runs as root reads a file whatever its mode.
- A network file system that hangs inside a read hangs that poll until the call returns.

See [control-plane polling](control-plane-polling.md) for limits, failures and the state directory.
