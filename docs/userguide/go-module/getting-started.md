# Get started with the Go module

The Go module runs the same engine as the relay inside your program. It reads flag files with a retriever and
evaluates flags in memory. Use it when you do not want to run a relay. For the relay, see
[getting started](../relay-proxy/getting-started.md).

```shell
go get github.com/blackbirdworks/semaphore@latest
```

Create a flag file `flag-config.yaml`. See [create flags](../configure-flags/create-flags.md):

```yaml
test-flag:
  variations:
    my-new-feature: true
    my-old-feature: false
  defaultRule:
    percentage:
      my-new-feature: 20
      my-old-feature: 80
```

Start a client and evaluate the flag:

```go
package main

import (
	"log"
	"time"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
)

func main() {
	client, err := semaphore.New(&semaphore.Config{
		PollingInterval: 3 * time.Second,
		Retriever:       &fileretriever.Retriever{Path: "flag-config.yaml"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	user := ffcontext.NewEvaluationContext("user-unique-key")
	enabled, _ := client.BoolVariation("test-flag", user, false)
	log.Println("test-flag:", enabled)
}
```

The last argument is the value returned when the flag is missing or cannot be evaluated.

## Where flags come from

A retriever reads the flag file. Each is a package under `github.com/blackbirdworks/semaphore/retriever/`:

| Package | Reads from |
|---|---|
| `fileretriever` | a local file (`Path`) |
| `httpretriever` | an HTTP URL (`URL`, `Header`) |
| `s3retrieverv2` | Amazon S3 |
| `gcstorageretriever` | Google Cloud Storage |
| `azblobstorageretriever` | Azure Blob Storage |
| `githubretriever`, `gitlabretriever`, `bitbucketretriever` | a file in a repository |
| `k8sretriever` | a Kubernetes ConfigMap |
| `redisretriever` | Redis |
| `mongodbretriever` | MongoDB |
| `postgresqlretriever` | PostgreSQL |

Pass one as `Retriever`, or several as `Retrievers`. Their settings are described with each kind of source in the
integrations pages (not yet in this guide).

## Limits

- Local files suit tests. In production use a remote retriever.
- There is no global client. Create one with `semaphore.New`, pass it where you evaluate, and call `Close` when your
  program stops.
- The Go API can change between versions.
