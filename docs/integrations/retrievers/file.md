# File

> [!NOTE]
> The relay proxy does not run retrievers: it reads its control plane from a store connection, see the
> [bootstrap file](../../relay-proxy/bootstrap-config.md). This page is about the retriever of the Go module.

## Overview

Load flag configurations from a local file on the filesystem.

## Configure the Go module

Add the retriever to `ffclient.Config{}`:

```go
import "github.com/blackbirdworks/semaphore/retriever/fileretriever"
// ...
client, err := ffclient.New(&ffclient.Config{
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
- **Empty on a refresh**: when a refresh reads zero bytes (or only white space), the refresh fails with
  `retriever.ErrEmptyContent`. This applies to every retriever, not only the file one.
- In both cases the current flags are kept, no change is notified, and the error is logged like a parse error. The next
  poll tries again.
- **Explicitly empty document**: `{}` (JSON or YAML) is a valid read and means "no flags": the flags are removed and the
  notifiers see the deletions.
- **First load**: an unstable read fails at start-up as any read error. An empty
  file is not refused: a YAML or TOML file with zero bytes means "no flags" (a JSON one fails to decode).
- A rewrite that keeps the same size and modification time is not detected.

To remove every flag on purpose, write `{}`, not an empty file. To publish a new version, write it to a temporary file in the
same directory and rename it into place: the rename is atomic, so a reader sees the old file or the new one, never a mix.
