# OpenFeature Go SDK

Uses `github.com/open-feature/go-sdk-contrib/providers/ofrep` v0.1.7 with `github.com/open-feature/go-sdk` v1.20.1. The provider talks to the relay over OFREP.

```shell
go get github.com/open-feature/go-sdk@v1.20.1 github.com/open-feature/go-sdk-contrib/providers/ofrep@v0.1.7
```

## The flag

The snippet evaluates this flag. Put it in a flag file of the relay, see [getting started](../relay-proxy/getting-started.md):

```yaml
static_boolean:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
```

## Evaluate a flag

```go
package main

import (
	"context"
	"fmt"

	"github.com/open-feature/go-sdk-contrib/providers/ofrep"
	"github.com/open-feature/go-sdk/openfeature"
)

func main() {
	// Mirrors openfeature/provider_tests/go-integration-tests/ofrep_test.go.
	provider := ofrep.NewProvider("http://localhost:1031")

	if err := openfeature.SetProviderAndWait(provider); err != nil {
		panic(err)
	}

	client := openfeature.NewClient("shop")
	evalCtx := openfeature.NewEvaluationContext("user-123", map[string]any{"plan": "pro"})

	enabled, err := client.BooleanValue(context.Background(), "static_boolean", false, evalCtx)
	if err != nil {
		fmt.Println("evaluation error, default used:", err)
	}

	fmt.Println(enabled)
}
```

It prints `true`.

## With an API key

Pass a header provider when you create the provider. It sends the key in the `X-API-Key` header.

```go
provider := ofrep.NewProvider("http://localhost:1031", ofrep.WithHeaderProvider(func() (string, string) {
	return "X-API-Key", "<your-api-key>"
}))
```

A flag set without API keys is public and needs no key, see [public flag sets](../relay-proxy/public-flag-sets.md).

## Good to know

- The provider evaluates one flag per call over OFREP. It sends no bulk request and opens no change stream.
- Caching and `ETag` are for the browser provider, see [client caching](client-caching.md).
- An error answer of the relay gives the default value you pass and an error code, see the `err` of the call.


Other languages: [OFREP from an SDK](ofrep.md).
