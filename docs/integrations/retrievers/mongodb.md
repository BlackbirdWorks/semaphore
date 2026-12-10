# MongoDB

> [!NOTE]
> The relay proxy does not run retrievers: it reads flag set files from a bucket or directory, see
> [flag sets from your buckets](../../relay-proxy/flag-sources.md). This page is about the retriever of the Go module (and the
> `evaluate` command). To run the relay on a collection, see [flags from MongoDB](../../relay-proxy/flag-sources-mongodb.md).

## Overview

Load flag configurations from a MongoDB collection.

## MongoDB collection format

Store each flag as a JSON document matching the format in [create flags](../../configure-flags/create-flags.md), with an extra `flag` field containing the flag name.

The retriever reads all documents from the collection at once.

### Example

```json
{
    "flag": "new-admin-access",
    "variations": {
        "default_var": false,
        "false_var": false,
        "true_var": true
    },
    "defaultRule": {
        "percentage": {
            "false_var": 70,
            "true_var": 30
        }
    }
}
```

## Configure the Go module

Add the retriever to `semaphore.Config{}`:

```go
client, err := semaphore.New(&semaphore.Config{
    PollingInterval: 3 * time.Second,
    Retriever: &mongodbretriever.Retriever{
        Collection: "featureFlags",
        Database:   "appConfig",
        URI:        "mongodb://root:<password>@127.0.0.1:27017/",
    },
})
defer client.Close()
```

| Field            | Mandatory | Description |
|------------------|:---------:|-------------|
| **`Collection`** | Yes       | Name of the collection where your flags are stored. |
| **`Database`**   | Yes       | Name of the MongoDB database containing the collection. |
| **`URI`**        | Yes       | Connection URI of your MongoDB instance. |
