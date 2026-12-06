# Create flags

A flag file holds flags as a map from flag key to flag. Write it in YAML, JSON or TOML. The format follows the file
extension. The relay reads flag files from the sources of a flag set, see [flag sources](../relay-proxy/flag-sources.md).

```yaml
display-banner:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: disabled
```

The same flag in JSON and in TOML:

```json
{
  "display-banner": {
    "variations": { "enabled": true, "disabled": false },
    "defaultRule": { "variation": "disabled" }
  }
}
```

```toml
[display-banner.variations]
enabled = true
disabled = false

[display-banner.defaultRule]
variation = "disabled"
```

## Fields of a flag

| Key | Type | Default | Meaning |
|---|---|---|---|
| `variations` | map | required | Variation name to value. All values must have the same type: bool, string, number, list or object |
| `defaultRule` | rule | required | Used when no targeting rule matches. A `query` here is ignored |
| `targeting` | list of rules | none | Rules checked in order, the first match wins. See [targeting](target-with-flags.md) |
| `bucketingKey` | string | `targetingKey` | Context attribute used to split users. See [custom bucketing](custom-bucketing.md) |
| `scheduledRollout` | list | none | Changes that apply at a date. See [rollouts](rollouts.md) |
| `experimentation` | `start`, `end` | none | Window in which the flag is active. See [rollouts](rollouts.md) |
| `trackEvents` | bool | `true` | `false` stops evaluation events of this flag from being exported |
| `disable` | bool | `false` | `true` turns the flag off: the caller gets its own default value |
| `version` | string | none | A label you choose. It goes to notifications and exported events |
| `metadata` | map | none | Any keys you want (owner, link, ticket). Returned with evaluations |
| `spanAttributes` | object | none | Extra trace span attributes for this flag, see below |

A rule has these keys: `name`, `query`, `variation`, `percentage`, `progressiveRollout`, `disable` and `onError`. A
rule needs one of `variation`, `percentage` or `progressiveRollout`. A targeting rule needs a `query`.

## Variation types

```yaml
plan-name:
  variations:
    low: "whisper"
    high: "scream"
  defaultRule:
    variation: low
ratio:
  variations:
    small: 0.1
    large: 0.9
  defaultRule:
    percentage:
      small: 50
      large: 50
settings:
  variations:
    compact:
      density: 1
      labels: [a, b]
    wide:
      density: 3
      labels: [c]
  defaultRule:
    variation: compact
```

A flag whose variations mix types is refused.

## Span attributes

`spanAttributes` adds request headers or flag metadata to the trace spans of this flag.

```yaml
checkout:
  metadata:
    owner: payments
  spanAttributes:
    requestHeaders: [x-tenant]
    flagMetadata: [owner]
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: disabled
```

- The lists add to the lists of the bootstrap file. They never remove an entry.
- Refused header names are the same as in [tracing](../relay-proxy/tracing.md). A flag that names one is invalid.
- It is a relay setting. A scheduled step cannot set it.

## Dates

Write every date with a time zone, for example `2030-01-01T12:00:00Z`. A TOML date or time without an offset is read as
UTC. A bare TOML time of day (`12:00:00`) in a date field is accepted and becomes `0000-01-01T12:00:00Z`.

## Limits

- A flag that is invalid (mixed types, missing `defaultRule`, an unknown variation name) is not served. The flag keeps
  its last good version and the other flags in the file are served.
- Keep the type of a flag stable after release. Clients expect the same type.
- A TOML file with two keys of one table that differ only in case is refused.
- Check files before you ship them with [`semaphore-cli lint`](../tooling/lint.md).
