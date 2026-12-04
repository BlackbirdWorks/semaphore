# File

> [!NOTE]
> The relay proxy does not run retrievers: it reads flag set files from a bucket or directory, see
> [flag sets from your buckets](../../relay-proxy/flag-sources.md). This page is about the retriever of the Go module.

## Overview

Load flag configurations from a local file on the filesystem.

## Configure the Go module

Add the retriever to `semaphore.Config{}`:

```go
import "github.com/blackbirdworks/semaphore/retriever/fileretriever"
// ...
client, err := semaphore.New(&semaphore.Config{
    PollingInterval: 3 * time.Second,
    Retriever: &fileretriever.Retriever{
        Path: "/semaphore/my-flags.yaml",
    },
})
defer client.Close()
```

| Field      | Mandatory | Description |
|------------|:---------:|-------------|
| **`Path`** | Yes       | Location of your flag file on the filesystem. |

## Rewriting the file in place

A writer that truncates and rewrites the file while the module polls it can expose a half-written file. The module
protects the current flags:

- **Changed during the read**: the retriever compares the size and modification time of the open file before and after
  the read, and the number of bytes read with the size. If they differ, the read fails with `fileretriever.ErrUnstable`.
- **Empty on a refresh**: when a refresh reads zero bytes or only white space, or content that holds no document (YAML or JSON: only comments, `---`, `null`, a byte order mark), the refresh fails with `retriever.ErrEmptyContent`.
  - This applies to every retriever, not only the file one (for example an HTTP 200 with an empty body, an object store object of zero bytes, a Kubernetes ConfigMap key set to an empty string).
  - With several retrievers, the check is made on each result before the merge: one empty retriever fails the whole refresh and the current flags stay.
  - The Redis, MongoDB and PostgreSQL retrievers return `{}` when they find no flag, which is an explicit "no flags".
- In both cases the current flags are kept, no change is notified, and the error is logged like a parse error, on every
  poll until the source is fixed. The next poll tries again.
- **Explicitly empty document**: `{}` (JSON or YAML) is a valid read and means "no flags": the flags are removed and the
  notifiers see the deletions. TOML has no such syntax: a TOML file of only comments means "no flags" on a refresh.
- **First load**: an unstable read fails at start-up as any read error. An empty
  file is not refused: a YAML or TOML file with zero bytes means "no flags" (a JSON one fails to decode). Such a
  deployment logs the empty-content error on each poll until the file has content.
- **Not detected**: a rewrite that keeps the same size and modification time (file systems with a coarse
  modification time make this more likely), a write that starts after the second check, and a truncated document that
  still parses.

To remove every flag on purpose, write `{}` (a comment-only file in TOML), not an empty file.

To save a new version, write it to a temporary file in the same directory and rename it into place.

- On POSIX systems a rename within one file system is atomic, so a reader sees the old file or the new one, never a mix.
- Where the rename is not atomic (some non-Unix platforms and network file systems), the checks above still apply to a read that overlaps the replacement.
