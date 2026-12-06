# Segments

A segment is a named set of identifiers (user ids, emails, account ids). A targeting rule tests an attribute against it.
The members are not in the flag file, so a big audience does not slow down loading and the flags do not change when
the audience does.

There are two kinds:

| | [Static](segments-static.md) | [Dynamic](segments-dynamic.md) |
|---|---|---|
| Members live in | a `Segments` file next to the flags | Redis, Valkey or MongoDB |
| Use it for | small lists that rarely change | large or fast changing audiences |

## Use a segment in a rule

```yaml
beta-feature:
  variations:
    enabled: true
    disabled: false
  targeting:
    - name: beta users that did not churn
      query: targetingKey in segment("beta-users") and not (targetingKey in segment("churned"))
      variation: enabled
  defaultRule:
    variation: disabled
```

In JsonLogic: `{"inSegment": [{"var": "targetingKey"}, "beta-users"]}`.

With `beta-users` holding `alice` and `churned` holding `carol`, the context `{"targetingKey": "alice"}` gets `enabled`.
`carol` and everyone else get `disabled`. Try it against a running relay, with the API key of the flag set that holds the flag:

```shell
curl -s localhost:1031/ofrep/v1/evaluate/flags/beta-feature -H 'X-API-Key: example-api-key-change-me' \
  -d '{"context": {"targetingKey": "alice"}}'
```

The answer holds `"value": true` and `"reason": "TARGETING_MATCH"`.

- The name is a string of 1 to 64 characters from `a-z`, `0-9`, `_` and `-`.
- The attribute value is looked up as a string. A missing, empty, boolean or list value is not a member of any
  segment.
- `segment()` works with `and`, `or`, `not` and parentheses.

## Answers and failures

Each term gives member or not a member. If the store cannot answer (it is down, it timed out), the answer is
"not a member". So `not (id in segment("blocked"))` matches while the store is down.

A segment definition can change that with `onError`:

| `onError` | An unanswered lookup is |
|---|---|
| `notMember` (default) | not a member |
| `member` | a member |
| `unknown` | unknown. A rule that depends on it is skipped, or matches if the rule has `onError: match` |

For a deny list that must fail closed (block users when the store is down), set `onError: unknown` on the segment and `onError: match` on the rule:

```yaml
- name: blocked users
  query: targetingKey in segment("blocked")
  onError: match
  variation: denied
```

The evaluation reports how the lookups went in the metadata key `semaphore_segmentStatus` when it is not healthy:
`STALE` (answers from an older copy of the members), `NOT_CONFIGURED` (no store set up) or `STORE_ERROR`.

## Limits

- A rule has at most 32 different segment terms.
- A segment term is not allowed in the `defaultRule`.
- A segment name that no definition declares loads with a warning and matches nobody.
- Put cheap conditions first in the query.
- A flag that uses a dynamic segment is never cacheable: clients ask the relay every time ([caching in an SDK](../openfeature/client-caching.md)).
- The Go module can use segments too, see [Go module targeting](../go-module/targeting.md).

Next: [static segments](segments-static.md) or [dynamic segments](segments-dynamic.md).
