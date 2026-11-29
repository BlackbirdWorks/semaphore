# Flag Evaluation

**Flag evaluation** picks the variation of a flag to serve for a given [evaluation context](evaluation-context.md), so
you can change behavior without redeploying.

## Example

A flag `new_checkout_flow`:

```yaml
new_checkout_flow:
  variations:
    enabled: true
    disabled: false
  targeting:
    - query: user_segment eq "early_adopters"
      variation: enabled
  defaultRule:
    percentage:
      enabled: 20
      disabled: 80
```

- Users with `user_segment` equal to `"early_adopters"` always get `true`.
- All other users get `true` for 20 % of the keys and `false` for 80 %.

Rules in `targeting` are matched in order. The first match wins, and `defaultRule` applies when none matches.

## Evaluating a flag in code

With an OpenFeature SDK and an OFREP provider (JavaScript):

```javascript
const evaluationContext = {
  targetingKey: "<my-key>",
  user_segment: "early_adopters",
};

const enabled = await client.getBooleanValue("new_checkout_flow", false, evaluationContext);
```

The three arguments are the flag key, the default value (returned if the flag is missing, disabled or the evaluation
fails) and the [evaluation context](evaluation-context.md).

A flag value is a boolean, string, integer, double or object (a JSON object or array), each with its typed SDK method.

## How the SDK talks to the relay

- Server-side SDKs call `POST /ofrep/v1/evaluate/flags/{key}` on every evaluation.
- Client-side SDKs (JavaScript, React, Android, Swift) fetch all flags for one context with
  `POST /ofrep/v1/evaluate/flags`, cache the result, and refresh on a context change or on an interval.

The response carries the metadata key `semaphore_cacheable`, and the legacy `gofeatureflag_cacheable` for GO Feature
Flag providers (see `evaluation.disableSemaphoreMetadata` in the [bootstrap file](../relay-proxy/bootstrap-config.md)).
See [OFREP](../openfeature/ofrep.md) for the protocol, or the [Go module](../go-module/getting-started.md) to evaluate
in process without a relay proxy.
