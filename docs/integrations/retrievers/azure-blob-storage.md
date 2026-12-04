# Azure Blob Storage

> [!NOTE]
> The relay proxy does not run retrievers: it reads flag set files from a bucket or directory, see
> [flag sets from your buckets](../../relay-proxy/flag-sources.md). This page is about the retriever of the Go module.

## Overview

Load flag configurations from Azure Blob Storage.

## Configure the Go module

Add the retriever to `semaphore.Config{}`:

```go
client, err := semaphore.New(&semaphore.Config{
    PollingInterval: 3 * time.Second,
    Retriever: &azblobstorageretriever.Retriever{
        Container:   "your-container",
        AccountName: "your-account-name",
        AccountKey:  "your-account-key",
        Object:      "your_location/feature-flags.json",
    },
})
defer client.Close()
```

| Field             | Mandatory | Description |
|-------------------|:---------:|-------------|
| **`Container`**   | Yes       | Name of the Azure Blob Storage container. |
| **`Object`**      | Yes       | Name of the feature flag file in the container. |
| **`AccountName`** | Yes       | Azure Storage account name. |
| **`AccountKey`**  | No        | Storage account key. |
| **`ServiceURL`**  | No        | Custom service URL _(defaults to `https://<account>.blob.core.windows.net/`)_. |

## Error handling

- `Init` returns an error if `AccountName` is empty or initializing the Azure client fails.
- `Retrieve` returns an error if:
  - The Azure client is not initialized
  - `Container` or `Object` is not specified
  - Downloading or reading the file from Azure Blob Storage fails
