# Retrievers

A **retriever** loads flag configuration into the Go module (`ffclient`) from a file, URL, bucket, Git repository,
Kubernetes ConfigMap or database. The relay proxy does not run retrievers: it reads
[flag set files](../relay-proxy/flag-sources.md) from a bucket, directory, server, repository, ConfigMap or database
through a [connection](connections.md). Each retriever kind of the Go module has a flag source page there.

## Example

Several retrievers in the Go module; a later retriever wins on a duplicate flag key:

```go
client, err := ffclient.New(&ffclient.Config{
    PollingInterval: 10 * time.Second,
    Retrievers: []retriever.Retriever{
        &fileretriever.Retriever{Path: "flags/base.yaml"},
        &httpretriever.Retriever{URL: "https://flags.example.com/overrides.yaml"},
    },
})
defer client.Close()
```

- The retrievers are fetched in parallel, every `PollingInterval` (default 60 s).
- Loaded flags stay in memory, so evaluations never reach external storage.

Available retrievers: HTTP(S), File System, Kubernetes ConfigMap, AWS S3, MinIO, Google Cloud Storage, Azure Blob
Storage, GitHub, GitLab, Bitbucket, MongoDB, Redis and PostgreSQL. See
[Store your flags](../integrations/retrievers/README.md) for each.
