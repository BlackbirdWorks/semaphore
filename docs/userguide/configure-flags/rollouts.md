# Rollouts

A rollout changes what users get over time or by share. Four kinds exist: percentage, progressive, scheduled and
experimentation. A date with no time zone is UTC, for example `2030-01-01T12:00:00` means the same as `2030-01-01T12:00:00Z`.

## Percentage

Put `percentage` in a rule. Keys are variation names, values are weights. Weights do not need to add up to 100: each is
a share of the total.

```yaml
percentage-flag:
  variations:
    disabled: false
    enabled: true
  targeting:
    - query: admin eq true
      percentage:
        disabled: 50
        enabled: 50
  defaultRule:
    percentage:
      disabled: 99
      enabled: 1
```

- The same `targetingKey` (or `bucketingKey` value, see [custom bucketing](custom-bucketing.md)) gets the same variation
  while the weights stay the same.
- Different flags split users independently.
- Weights must be finite and not negative, and not all zero. Changing weights can move users.

## Progressive

A ramp from one variation to another between two dates.

```yaml
progressive-flag:
  variations:
    variationA: A
    variationB: B
  defaultRule:
    progressiveRollout:
      initial:
        variation: variationA
        date: 2030-01-01T05:00:00Z
      end:
        variation: variationB
        date: 2030-01-05T05:00:00Z
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `initial.variation` | string | required | Variation before and at the start |
| `initial.date` | date | required | Start of the ramp |
| `initial.percentage` | number | `0` | Share of users on the end variation at the start |
| `end.variation` | string | required | Variation the ramp moves to |
| `end.date` | date | required | End of the ramp. Must be after `initial.date` |
| `end.percentage` | number | `100` | Share of users on the end variation when the ramp ends. Set it whenever you set `initial.percentage` |

Before `initial.date` everyone gets the initial variation. After `end.date` the share stays at `end.percentage`. The
end percentage cannot be lower than the initial one, and the initial percentage cannot be above `100`. `0` counts as
`100`, and so does an end percentage above `100`. A file with
`initial.percentage` and no `end.percentage` is refused.

## Scheduled

`scheduledRollout` is a list of steps. Each step has a `date` and any flag fields to change from that date.

```yaml
scheduled-flag:
  variations:
    variationA: A
    variationB: B
  defaultRule:
    name: defaultRule
    variation: variationA
  scheduledRollout:
    - date: 2030-04-10T00:00:00Z
      targeting:
        - name: rule1
          query: beta eq "true"
          variation: variationB
    - date: 2030-05-12T15:36:00Z
      targeting:
        - name: rule1
          query: beta eq "false"
```

- A step changes the fields it names. To change a rule, give it the same `name`.
- A step without a `date` never applies. The file still loads and the relay logs a warning.
- The change happens at the date with no file edit. Notifiers receive the change.
- Polling clients see it at their next request. Streaming clients are told within about a second,
  also for a step that falls in the first second after the relay starts. A step whose date passed before the relay started
  is no news: it is already part of what the relay serves.
- A step cannot set `spanAttributes`, and steps cannot be nested.
- A step may set `trackEvents` and `version`. After the date, the evaluation answer and the exported events carry the
  effective values, not the base values of the flag. A step with `trackEvents: false` stops the export of the evaluation
  events from its date. GO Feature Flag keeps exporting them, and keeps the base `version`.
- A step may set only `initial` or only `end` of a [progressive rollout](#progressive), in YAML, JSON and TOML files.
  The missing half comes from the rule the step merges into.
  - Why: the relay checks the rollout once the steps are merged, not each step alone.
  - A flag is refused when a rollout is incomplete once the steps are applied: a missing `initial` or `end`, or a half
    without a `date` or a `variation`.
  - A flag is refused when a rollout it holds after the steps breaks a rule of the table below.
  - A rollout whose end date is not after the initial date loads with a warning, with or without steps. Its
    evaluation fails from then on and the caller gets its own default value.
  - The relay judges the result after each date, in date order, wherever the steps stand in the file.
  - Steps with the same date apply together, so two steps on one date may bring one half each.
  - A first step that leaves the rollout incomplete is refused, even when a later step completes it.
  - Why: between the two dates the rule could not be served.
  - The error names a step: when several steps share a date, the last of them.
  - A YAML or JSON file with such a flag is refused as a whole, and the relay serves the last good version of the
    file. In a TOML file the flag is refused alone and the other flags load.

| Setting after the steps | Result |
| --- | --- |
| `initial` percentage below 0 or above 100 | Refused |
| `end` percentage below 0 | Refused |
| `end` percentage lower than the `initial` one | Refused |
| `end` percentage above 100 | Accepted, served as 100 |
| `end` percentage 0, with the `initial` percentage 0 | Accepted, served as 100 |
| `end` percentage 0, with the `initial` percentage above 0 | Refused (end lower than initial) |
| `variation` that the flag does not declare | Refused |
| `end` date not after the `initial` date | Accepted with a warning |

## Experimentation

A time window in which the flag is active. Outside it the caller gets its own default value.

```yaml
experimentation-flag:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    percentage:
      enabled: 50
      disabled: 50
  experimentation:
    start: 2030-03-20T00:00:00Z
    end: 2030-03-21T00:00:00Z
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `start` | date | required | The flag is active from here, included |
| `end` | date | required | The flag is active until here, included |

## Date formats

A date is read the same way in YAML, JSON and TOML. Without a time zone it is UTC; with a zone it is that instant.

| Written as | Read as (UTC) |
|---|---|
| `2030-01-01T12:00:00Z` | 2030-01-01 12:00:00 |
| `2030-01-01T12:00:00+02:00` | 2030-01-01 10:00:00 |
| `2030-01-01T12:00:00` | 2030-01-01 12:00:00 |
| `2030-01-01 12:00:00` | 2030-01-01 12:00:00 |
| `2030-01-01` | 2030-01-01 00:00:00 |

## Limits

- A bare TOML time of day, such as `12:00:00`, is accepted in a date field and read as `0000-01-01T12:00:00Z`. It is
  not refused. A scheduled step with such a date applies at once.
- A TOML file that has two keys of one table that differ only in case (`Start` and `START`, `disable` and `Disable`) is
  refused.
- A date that is not read (a number, or text that is no date) is refused, and the error says where it is. In the logs of the loader it names the flag, the field or the line, and the text. The relay status and `semaphore-cli lint` give the flag, the field path or the line and the forms that are read, never the text of the value. For TOML, only the flag is named (and none when two flags write the same text).
- The relay clock decides. To test a date, send `semaphore.currentDateTime` in the evaluation context. `server.allowContextDateTime: false` turns this off for relays exposed to untrusted callers.
- For time-based changes use polling clients or a short cache TTL. A client may keep an answer for a while when the
  relay marks it cacheable (safe to reuse). See [caching in an SDK](../openfeature/client-caching.md).

Next: [custom bucketing](custom-bucketing.md) or [segments](segments.md).
