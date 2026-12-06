# Custom bucketing

A percentage rule splits users by `targetingKey`. Set `bucketingKey` on a flag to split by another context attribute,
such as a team or a company. Everyone with the same value gets the same variation.

```yaml
scream-level-feature:
  bucketingKey: teamId
  variations:
    low: "whisper"
    medium: "talk"
    high: "scream"
  defaultRule:
    percentage:
      medium: 50
      high: 50
```

The evaluation context must carry `teamId`:

```json
{ "targetingKey": "user-123", "teamId": "f74b72" }
```

A nested attribute works with dots: `bucketingKey: company.id` reads `company` then `id`.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `bucketingKey` | string | `targetingKey` | Context attribute to bucket by. Set it on each flag that needs it |

## Limits

- The attribute value must be a string.
- If the attribute is missing from the context, the rules are not evaluated. Over OFREP the answer is
  `TARGETING_KEY_MISSING`. An SDK returns the caller's default value.
- Groups of different size give an uneven split of users.
- The same value always gets the same variation while the weights stay the same.

Next: [rollouts](rollouts.md).
