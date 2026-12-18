# OpenFeature .NET SDK

Uses `OpenFeature.Providers.Ofrep` 0.1.7 with `OpenFeature` 2.14.2 (net9.0). The provider talks to the relay over OFREP.

```shell
dotnet add package OpenFeature --version 2.14.2
dotnet add package OpenFeature.Providers.Ofrep --version 0.1.7
```

## The flag

The snippet evaluates this flag. Put it in a flag file of the relay, see [getting started](../relay-proxy/getting-started.md):

```yaml
static_boolean:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
```

## Evaluate a flag

```csharp
using OpenFeature;
using OpenFeature.Model;
using OpenFeature.Providers.Ofrep;
using OpenFeature.Providers.Ofrep.Configuration;

// Mirrors openfeature/provider_tests/ofrep-dotnet-tests/OfrepProviderTests.cs.
var options = new OfrepOptions("http://localhost:1031");
await Api.Instance.SetProviderAsync(new OfrepProvider(options));
var client = Api.Instance.GetClient("shop");

var context = EvaluationContext.Builder()
    .SetTargetingKey("user-123")
    .Set("plan", new Value("pro"))
    .Build();
var details = await client.GetBooleanDetailsAsync("static_boolean", false, context);

Console.WriteLine(details.Value);
await Api.Instance.ShutdownAsync();
```

It prints `true`. Not compiled for this page: it uses the calls of the test program.

## With an API key

Set the key in the headers of the options.

```csharp
var options = new OfrepOptions("http://localhost:1031")
{
    Headers = new Dictionary<string, string> { ["X-API-Key"] = "<your-api-key>" },
};
```

A flag set without API keys is public and needs no key, see [public flag sets](../relay-proxy/public-flag-sets.md).

## Good to know

- The provider evaluates one flag per call over OFREP. It sends no bulk request and opens no change stream.
- Caching and `ETag` are for the browser provider, see [client caching](client-caching.md).
- An error answer of the relay gives the default value you pass; the error is in `details.ErrorType`.

Other languages: [OFREP from an SDK](ofrep.md).
