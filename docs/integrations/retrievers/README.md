# Store Your Flags (Retrievers)

## Overview

Semaphore loads your `YAML`, `JSON`, or `TOML` flag files from wherever you already store config using **retrievers**.

The pages below are about the retrievers of the **Go module**. The relay proxy does not run retrievers: it reads flag set files from a directory or an S3 bucket through a [connection](../../concepts/connections.md). The other retriever kinds return to the relay with issue #57.

## Available retrievers

- [HTTP(S)](http.md): fetch flags from an HTTP(S) endpoint.
- [File System](file.md): load flags from a local file.
- [Kubernetes ConfigMap](kubernetes-configmap.md): load flags from a Kubernetes ConfigMap.
- [AWS S3](aws-s3.md): load flags from an AWS S3 bucket.
- [MinIO](minio.md): load flags from MinIO or any S3-compatible object store.
- [Google Cloud Storage](google-cloud-storage.md): load flags from a GCS bucket.
- [Azure Blob Storage](azure-blob-storage.md): load flags from Azure Blob Storage.
- [GitHub](github.md): load flags from a GitHub repository.
- [GitLab](gitlab.md): load flags from a GitLab repository.
- [Bitbucket](bitbucket.md): load flags from a Bitbucket repository.
- [MongoDB](mongodb.md): load flags from a MongoDB collection.
- [Redis](redis.md): load flags from Redis by key prefix.
- [PostgreSQL](postgresql.md): load flags from a PostgreSQL database.

## Custom retriever

A retriever is any value that implements [`retriever.Retriever`](https://pkg.go.dev/github.com/blackbirdworks/semaphore/retriever/#Retriever), the one method `Retrieve(ctx context.Context) ([]byte, error)` that returns the flag file. Add the lifecycle of [`retriever.InitializableRetriever`](https://pkg.go.dev/github.com/blackbirdworks/semaphore/retriever/#InitializableRetriever) when the source needs a connection:

```go
type InitializableRetriever interface {
  Retriever
  Init(ctx context.Context, flagset *string) error
  Shutdown(ctx context.Context) error
  Status() retriever.Status
}
```

Semaphore calls `Init` once before the first `Retrieve`, `Shutdown` when the client closes, and `Retrieve` only while `Status()` returns `retriever.RetrieverReady`. `logctx.From(ctx)` (package `pkgs/logctx`) gives you the logger of this retriever, already carrying its type (`component=retriever`): log with it, do not take a logger as a parameter. `flagset` is the name of the flag set the retriever loads for, or `nil`; ignore it when the source has no flag sets. A complete example:

```go
// stringRetriever serves a flag file that it holds in memory.
type stringRetriever struct {
	flags string
	ready atomic.Bool
}

// Init prepares the retriever. The flagset is nil when the retriever has none.
func (r *stringRetriever) Init(ctx context.Context, _ *string) error {
	logctx.From(ctx).InfoContext(ctx, "string retriever ready")
	r.ready.Store(true)

	return nil
}

// Retrieve returns the content of the flag file.
func (r *stringRetriever) Retrieve(context.Context) ([]byte, error) {
	return []byte(r.flags), nil
}

// Shutdown releases what Init acquired.
func (r *stringRetriever) Shutdown(context.Context) error {
	r.ready.Store(false)

	return nil
}

// Status tells whether the retriever may be used.
func (r *stringRetriever) Status() retriever.Status {
	if r.ready.Load() {
		return retriever.RetrieverReady
	}

	return retriever.RetrieverNotReady
}
```

Pass it to the client with `Config.Retriever` or `Config.Retrievers`.

> [!NOTE]
> Want to contribute a retriever? Open a [pull request](https://github.com/BlackbirdWorks/semaphore/pulls).

> [!WARNING]
> Custom retrievers plug straight into the Go module, but require rebuilding the relay proxy binary to use them there.
