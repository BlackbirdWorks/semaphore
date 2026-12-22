# Target with flags

Targeting rules pick a variation from the evaluation context, the data your application sends with each evaluation
(`targetingKey` and any attributes you add). Rules are checked in order. The first rule that matches wins. If none
matches, the `defaultRule` is used.

```yaml
scream-level-feature:
  variations:
    low: "whisper"
    medium: "talk"
    high: "scream"
  targeting:
    - name: testers
      query: targetingKey eq "12345"
      variation: high
    - name: french users in prod
      query: country eq "FR" and env eq "prod"
      percentage:
        medium: 30
        high: 70
  defaultRule:
    variation: low
```

For the context `{"targetingKey": "12345"}` the first rule matches: the value is `high`, the reason is
`TARGETING_MATCH`.

## Rule keys

| Key | Type | Default | Meaning |
|---|---|---|---|
| `query` | string | required in `targeting` | The condition. Rules format or JsonLogic |
| `name` | string | none | Rule name. Returned as `evaluatedRuleName` in the evaluation metadata. Needed to change the rule in a scheduled step |
| `variation` | string | none | Variation to serve |
| `percentage` | map | none | Variation name to weight. See [rollouts](rollouts.md) |
| `progressiveRollout` | object | none | A ramp over time. See [rollouts](rollouts.md) |
| `disable` | bool | `false` | `true` skips the rule |
| `onError` | `skip` or `match` | `skip` | What a rule does when it depends on a [segment](segments.md) lookup that could not be answered |

A rule must set one of `variation`, `percentage` or `progressiveRollout`. If it sets several, the order is
`progressiveRollout`, then `percentage`, then `variation`.

## Rules format

Write operators in lower case. Comparison operators and `not`/`in` may also be upper case. `and`, `or` and `pr` are lower case only. Join conditions with `and` and `or`, and group with parentheses.

| Operator | Meaning |
|---|---|
| `eq`, `==` | equals |
| `ne`, `!=` | not equals |
| `lt`, `<` | less than |
| `gt`, `>` | greater than |
| `le`, `<=` | less than or equal |
| `ge`, `>=` | greater than or equal |
| `co` | contains |
| `sw` | starts with |
| `ew` | ends with |
| `in` | is in a list, for example `env in ["pre", "prod"]` |
| `pr` | is present |
| `not` | negation |
| `in segment("name")` | is a member of a [segment](segments.md) |

```text
email ew "@test.com" and role eq "engineer"
anonymous ne true
version gt 0.4.0-beta.1
user.country in ["FR", "DE"]
```

- A dot reads a nested attribute: `company.id`.
- Version numbers like `0.4.0-beta.1` are compared as versions.
- A query can run over several lines.
- An attribute that is not in the context does not match.
- A nested attribute whose parent is missing is missing too: `company.id` with no `company` in the context is treated like a missing `id`, whatever the conditions before it said. So `plan eq "pro" and org.tier eq "pro"` does not match a user that has `plan: "pro"` and no `org`.
- `not (...)` turns that around, as it does for a missing top-level attribute: `not (org.tier eq "free")` matches a user that has no `org` at all. To require the attribute, add `pr`: `org.tier pr and not (org.tier eq "free")` matches only a user that has `org.tier` and where it is not `free`.
- A parent that is present but is not an object, for example `org: "x"`, is an error and the rule does not match, also inside `not (...)`.

## JsonLogic

Start the `query` with `{` to write it as [JsonLogic](https://jsonlogic.com/operations.html), as a JSON string. The rule
matches when the result is `true`.

```yaml
beta-flag:
  variations:
    enabled: true
    disabled: false
  targeting:
    - query: '{"and": [{"==": [{"var": "country"}, "FR"]}, {"==": [{"var": "env"}, "prod"]}]}'
      variation: enabled
  defaultRule:
    variation: disabled
```

For a segment use `{"inSegment": [{"var": "targetingKey"}, "beta-users"]}`.

## Environment

Set `evaluation.environment` in the bootstrap file (in the Go module: `Environment`, see [configuration](../go-module/configuration.md)) and every context gets an `env` attribute you can target:

```yaml
version: 2
evaluation:
  environment: prod
```

## Limits

- A very long query or list is refused and its flag is invalid. Use a [segment](segments.md) for a long list.
- A syntax error makes the flag invalid. The flag keeps its last good version.
- The evaluation date can be set with `semaphore.currentDateTime` in the context, to test dates.

Next: [rollouts](rollouts.md).
