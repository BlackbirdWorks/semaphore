# Evaluation Context

The **evaluation context** is the data your application sends with each flag evaluation: who the user is, what device
they use, which organization they belong to. [Targeting rules](../configure-flags/target-with-flags.md) and rollouts use
it to pick the variation.

```json
{
  "targetingKey": "34c7f8ab-6d14-4aa6-a77f-effc6245da6f",
  "email": "mike.wazowski@monster.inc",
  "organization": "Monsters, Inc.",
  "device": "iPad"
}
```

> [!NOTE]
> Only the attributes you pass are available for targeting. A rule that uses an attribute missing from the context does
> not match.

## Targeting key

`targetingKey` is a stable identifier of the user or session (a user ID, an email, a session ID). The same key always
gets the same variation.

- Percentage and progressive rollouts need a non-empty key. By default `targetingKey` is used; you can set a
  [custom bucketing key](../configure-flags/custom-bucketing.md).
- Static flags and attribute-only targeting work without a key.

## Reserved keys

> [!CAUTION]
> The top-level key `semaphore` (legacy alias `gofeatureflag`) is reserved. Do not use it for your own attributes.

| Field | Format | What it does |
|---|---|---|
| `semaphore.currentDateTime` | RFC 3339 date string | Overrides the current time for date-based rollouts (*experimentation*, *progressive*, *scheduled*) |
| `semaphore.flagList` | `[]string` | In bulk evaluation (client SDKs), evaluates only the listed flags. Empty or unset: all flags |
| `semaphore.exporterMetadata` | `map[string]string\|number\|bool` | Adds these pairs to the exported feature events |

The legacy key `gofeatureflag`, sent by GO Feature Flag providers, is still accepted with the same sub-keys and logs one
warning. If both keys set the same field, `semaphore` wins.
