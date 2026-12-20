# Create flags

A flag file holds flags as a map from flag key to flag. Write it in YAML, JSON or TOML. The format follows the file
extension. The relay reads flag files from the sources of a flag set, see [flag sources](../relay-proxy/flag-sources.md).
Every key is listed in the [schema reference](../reference/schema.md).

For editor auto-completion and checks, point your editor (for example the YAML language server) at the JSON schema of the
flag file, [`.schema/flag-schema.json`](https://github.com/BlackbirdWorks/semaphore/blob/main/.schema/flag-schema.json).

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

A TOML flag with two keys for one field that differ only in case (`variation` and `Variation` in one rule, say) is
refused, because the decoder would pick one of them silently. The relay, `semaphore-cli lint` and the validate endpoint
give the same text (the endpoint is `POST /admin/v1/flags/validate` on the ops listener, behind the admin key):

```text
flag "f": the keys "variation" and "Variation" name the same field and differ only in case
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

`spanAttributes` adds request headers (`requestHeaders`) or flag metadata (`flagMetadata`) to the trace spans of this
flag. Details are in [tracing](../relay-proxy/tracing.md).

A key under `spanAttributes` that the relay does not know is ignored and the file still loads. It is reported as an unknown
field with the path `<flag>.spanAttributes.<key>` (`unknownFieldPaths` of the file in `/info`), in YAML, JSON and TOML.

## Dates

A date without a time zone is UTC, in YAML, JSON and TOML. `2030-01-01T12:00:00`, `2030-01-01 12:00:00` and
`2030-01-01T12:00:00Z` are the same instant, and `2030-01-01` is midnight UTC. A date with a zone, such as
`2030-01-01T12:00:00+02:00`, is that instant. See [rollouts](rollouts.md).

```yaml
my-flag:
  variations: { off: false, on: true }
  defaultRule: { variation: off }
  scheduledRollout:
    - date: 2030-01-01T12:00:00
      defaultRule: { variation: on }
```

## Limits

- A flag that is invalid (mixed types, missing `defaultRule`, an unknown variation name) is not served. The flag keeps
  its last good version and the other flags in the file are served.
- Keep the type of a flag stable after release. Clients expect the same type.
- Check files before you ship them with [`semaphore-cli lint`](../tooling/lint.md).

Next: [target with flags](target-with-flags.md), then [rollouts](rollouts.md).
