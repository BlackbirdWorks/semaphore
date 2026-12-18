# OpenFeature Java SDK

Uses `dev.openfeature.contrib.providers:ofrep` 0.0.2 with `dev.openfeature:sdk` 1.23.0. Guava is for the header map of the API key section. The provider talks to the relay over OFREP.

```xml
<dependency>
  <groupId>dev.openfeature</groupId>
  <artifactId>sdk</artifactId>
  <version>1.23.0</version>
</dependency>
<dependency>
  <groupId>dev.openfeature.contrib.providers</groupId>
  <artifactId>ofrep</artifactId>
  <version>0.0.2</version>
</dependency>
<dependency>
  <groupId>com.google.guava</groupId>
  <artifactId>guava</artifactId>
  <version>33.8.0-jre</version>
</dependency>
```

## The flag

The snippet evaluates this flag. Put it in a flag file of the relay, see [getting started](../relay-proxy/getting-started.md):

```yaml
static_boolean:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
```

## Evaluate a flag

```java
import dev.openfeature.contrib.providers.ofrep.OfrepProvider;
import dev.openfeature.contrib.providers.ofrep.OfrepProviderOptions;
import dev.openfeature.sdk.Client;
import dev.openfeature.sdk.EvaluationContext;
import dev.openfeature.sdk.FlagEvaluationDetails;
import dev.openfeature.sdk.ImmutableContext;
import dev.openfeature.sdk.OpenFeatureAPI;
import dev.openfeature.sdk.Value;
import java.util.Map;

public class Main {
    public static void main(String[] args) throws Exception {
        OpenFeatureAPI.getInstance().setProviderAndWait(OfrepProvider.constructProvider(OfrepProviderOptions.builder()
                .baseUrl("http://localhost:1031")
                .build()));
        Client client = OpenFeatureAPI.getInstance().getClient();

        EvaluationContext ctx = new ImmutableContext("user-123", Map.of("plan", Value.objectToValue("pro")));
        FlagEvaluationDetails<Boolean> details = client.getBooleanDetails("static_boolean", false, ctx);

        System.out.println(details.getValue());
        OpenFeatureAPI.getInstance().shutdown();
    }
}
```

It prints `true`.

## With an API key

Add the key as a header of the provider options. The option takes a Guava `ImmutableMap` of `ImmutableList` values (`com.google.common.collect`).

```java
OfrepProviderOptions.builder()
        .baseUrl("http://localhost:1031")
        .headers(ImmutableMap.of("X-API-Key", ImmutableList.of("<your-api-key>")))
        .build()
```

A flag set without API keys is public and needs no key, see [public flag sets](../relay-proxy/public-flag-sets.md).

## Good to know

- The provider evaluates one flag per call over OFREP. It sends no bulk request and opens no change stream.
- Version 0.0.2 answers `FLAG_NOT_FOUND` for a disabled flag and `INVALID_CONTEXT` for a bad targeting key. The value you get is the default either way.
- Caching and `ETag` are for the browser provider, see [client caching](client-caching.md).

Other languages: [OFREP from an SDK](ofrep.md).
