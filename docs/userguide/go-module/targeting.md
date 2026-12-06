# Evaluate flags and target users in Go

Build an evaluation context and call a typed method of the client. `ffcontext` is
`github.com/blackbirdworks/semaphore/modules/core/ffcontext`.

```go
package main

import (
	"fmt"
	"log"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
)

func main() {
	client, err := semaphore.New(&semaphore.Config{
		Retriever: &fileretriever.Retriever{Path: "flag-config.yaml"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	user := ffcontext.NewEvaluationContextBuilder("user-key").
		AddCustom("email", "john.doe@example.com").
		AddCustom("country", "FR").
		Build()

	enabled, err := client.BoolVariation("test-flag", user, false)
	fmt.Println(enabled, err)
}
```

With the flag file of [get started](getting-started.md) `user-key` gets `false <nil>`: 20% of
users get `true`.

The key is the `targetingKey`. Use a stable id per user. Percentage and progressive rollouts need it unless the flag
sets a [`bucketingKey`](../configure-flags/custom-bucketing.md). Mark an anonymous user with
`AddCustom("anonymous", true)`. Rules are written as in [target with flags](../configure-flags/target-with-flags.md).

## Methods

| Method | Flag type |
|---|---|
| `BoolVariation` | bool |
| `IntVariation` | integer |
| `Float64Variation` | number |
| `StringVariation` | string |
| `JSONArrayVariation` | list |
| `JSONVariation` | object |

Each has a `...Details` form that returns the value and how it was found:

```go
details, err := client.BoolVariationDetails("test-flag", user, false)
fmt.Println(details.Value, details.Reason, details.VariationType, err)
// false SPLIT my-old-feature <nil>
```

| Field | Meaning |
|---|---|
| `Value` | The value |
| `VariationType` | Name of the variation served |
| `Reason` | `TARGETING_MATCH`, `TARGETING_MATCH_SPLIT`, `SPLIT`, `DISABLED`, `DEFAULT`, `STATIC`, `UNKNOWN`, `ERROR` or `OFFLINE` |
| `Failed`, `ErrorCode`, `ErrorDetails` | Set when the evaluation failed |
| `Version` | `version` of the flag |
| `TrackEvents` | Whether the evaluation is exported |
| `Cacheable` | Whether the value can be cached |
| `Metadata` | `metadata` of the flag |

## All flags for one user

```go
state := client.AllFlagsState(ffcontext.NewEvaluationContext("user-key"))
body, err := state.MarshalJSON()
```

This gives every flag value for one user, for example to send to a front end. It does not export evaluation events.

## Segments

Declare the segments and give a provider that holds the members:

```go
catalog, err := segment.NewCatalog(
	segment.Definition{Name: "beta-users"},
	segment.Definition{Name: "churned", OnError: segment.OnErrorNotMember},
)
if err != nil {
	log.Fatal(err)
}

client, err := semaphore.New(&semaphore.Config{
	Retriever: &fileretriever.Retriever{Path: "flags.yaml"},
	Segments:  catalog,
	SegmentProvider: segment.NewMemoryProvider(map[string][]string{
		"beta-users": {"alice", "carol"},
		"churned":    {"carol"},
	}),
})
```

`segment` is `github.com/blackbirdworks/semaphore/modules/core/segment`.

| Item | Meaning |
|---|---|
| `segment.Definition` | `Name` and `OnError` (`OnErrorNotMember`, `OnErrorMember`, `OnErrorUnknown`). It holds no members |
| `segment.Provider` | Answers `Contains(ctx, []segment.Lookup) error`. Write your own to read a database |
| `segment.NewMemoryProvider` | Members in memory, for small lists and tests |

## Limits

- Without a `SegmentProvider` every segment answers "not a member".
- A rule can use at most 32 segment terms and none in the `defaultRule`, see [segments](../configure-flags/segments.md).
- A context attribute named `semaphore` is reserved.

Next: [segments](../configure-flags/segments.md).
