# Scheduled rollout

## Overview

A **scheduled rollout** applies staged updates to a flag configuration automatically at specified timestamps—for example, enabling a feature for internal users tomorrow and for beta users four days later.

## Define a scheduled rollout

Add `scheduledRollout` as an array of **steps**. Each step includes a `date` and any flag fields to update when that timestamp is reached.

## Format

> [!NOTE]
> Scheduled steps can modify any field supported by the flag format. Because the flag file itself is not edited, scheduled transitions do not trigger notifiers.

| Field | Description |
|---|---|
| `steps` | Each step needs a `date`. A step without `date` never applies: the file still loads, and the relay logs a warning. Any other fields in the step override the corresponding fields on the flag when `date` is reached. |

## Example

This flag updates twice automatically:

1. On `2020-04-10T00:00:00.1+02:00`, adds targeting rule `rule1` to serve `variationB` to `beta` users.
2. On `2022-05-12T15:36:00.1+02:00`, updates `rule1`'s `query` to target non-beta users (`beta eq "false"`).

```yaml
scheduled-flag:
  variations:
    variationA: A
    variationB: B
  defaultRule:
    name: defaultRule
    percentage:
      variationA: 100
      variationB: 0
  scheduledRollout:
    - date: 2020-04-10T00:00:00.1+02:00
      targeting:
        - name: rule1
          query: beta eq "true"
          percentage:
            variationA: 0
            variationB: 100

    - date: 2022-05-12T15:36:00.1+02:00
      targeting:
        - name: rule1
          query: beta eq "false"
```

## Date formats

A date is read the same way in YAML, JSON and TOML, in `scheduledRollout`, `experimentation` and `progressiveRollout`
alike. **A date written without a time zone is UTC**, on every server. A date with a zone is that instant.

| Written as | Read as (UTC) |
|---|---|
| `2030-01-01T12:00:00Z` | 2030-01-01 12:00:00 |
| `2030-01-01T12:00:00+02:00` | 2030-01-01 10:00:00 |
| `2030-01-01T12:00:00` | 2030-01-01 12:00:00 |
| `2030-01-01T12:00:00.5` | 2030-01-01 12:00:00.5 |
| `2030-01-01 12:00:00` | 2030-01-01 12:00:00 |
| `2030-01-01` | 2030-01-01 00:00:00 |

```yaml
my-flag:
  variations: { off: false, on: true }
  defaultRule: { variation: off }
  scheduledRollout:
    - date: 2030-01-01T12:00:00 # UTC, no zone written
      defaultRule: { variation: on }
```

- In YAML the date may be quoted or not. In JSON it is a string. In TOML it is a TOML date-time or a string. A number
  (an epoch time) is not a date.
- A date that is not read makes the relay reject the whole flag set file. The loader error (the log of a source that
  reads files, a folder) names the flag, the field or the line, and the text that was not read. The relay status and
  `semaphore-cli lint` say where (the flag, the field path or the line) and which forms are read, and never repeat the
  text of the value. A TOML failure names the flag only, and no flag when two flags write the same text.
- Every date the relay shows or writes (`/info`, logs, exports, messages of the linter) is in UTC.
- Difference from GO Feature Flag: it reads a zone-less date in YAML (`T` form) and in JSON as an error, and a bare zone-less
  TOML date-time in the time zone of the server (a quoted TOML string is refused). Here all of them are UTC. A date that GO Feature Flag reads, with a zone, is
  the same instant here.
- A progressive rollout without dates, or whose end date is not after its initial date, loads in the relay and in GO Feature Flag alike, and each evaluation of that flag fails with `error in the progressive rollout, missing params`. The relay does not refuse such a rollout either: it counts it in the `warnings` of the flag file in `/info`, so fix the dates when that count is not zero.

## When the change reaches your clients

The value switches at the date, for every evaluation: an evaluation at the date or after it uses the step, one before it does not.
Nothing is edited and nothing is reloaded.

- **Polling clients** get the new value at their next request. The bulk `ETag` of `POST /ofrep/v1/evaluate/flags` changes
  when a value changes, so a request that holds the old tag gets `200` with the new body, not `304`.
- **Stream clients** are told within about a second after a scheduled step takes effect, or an experimentation window opens
  or closes: the change streams (SSE and websocket) send the same change event as for an edit of the flag file, and the
  client fetches the new value. Nothing is sent when a step sets what the flag already was.
  - The schedule loop runs its first tick at once when the relay starts, so a step that falls in the first second after a
    start is news for the streams too (`TestCore_ScheduledStepInTheFirstSecondIsBroadcast`).
  - GO Feature Flag sends no such event: its streams and its notifiers move only when a flag file changes.
  - The notifiers of Semaphore (webhook, Slack and the others) receive the same change, for each flag that a step or a
    window changes, with the flag as it was served before and after.
  - The `id` of an event changes when a scheduled date of the flag set passes. Treat it as opaque: a client that
    reconnects with the `Last-Event-ID` of an older event is told of the step at once, and one that already holds the id of
    the step is not told of it again. Every replica gives the same id for the same flag set at the same time.
  - If the system clock of the relay steps back, the values it serves follow the clock at once, and no schedule event is
    sent until the clock passes the last announced date again; clients refresh at their next change or reconnect.
  - A progressive rollout moves continuously and is not announced.
  - The date is the clock of the relay, not the `currentDateTime` that a client sends.
- **In-process SDKs** can evaluate the schedule themselves: `POST /v1/flag/configuration` serves `scheduledRollout`,
  `experimentation` and `progressiveRollout` as they are in the file.

For a time-based rollout use polling, or a short cache TTL: see [client caching](../../openfeature/client-caching.md).
To test a schedule, send `currentDateTime` in the evaluation context, see [evaluation context](../../concepts/evaluation-context.md).
