# Experimentation rollout

## Overview

An **experimentation rollout** limits a flag to a specific time window so you can run a time-boxed test before rolling out broadly.

## Define an experimentation rollout

Set `experimentation` with `start` and `end` timestamps on the flag.

- Between `start` and `end`, the flag evaluates normally.
- Outside that window, Semaphore considers the flag inactive and returns the caller's default value.
- Both ends are included: the flag is active at `start` and at `end`.
- An `end` before the `start` is accepted and the relay logs a warning. No instant is inside such a window, so the flag is inactive while the window stays that way (a [scheduled step](scheduled.md) that sets a new `start` or `end` can put it in order).

## Format

> [!NOTE]
> Use the native date/time format of your flag file format (such as RFC 3339 timestamps in YAML).

| Field | Description |
|---|---|
| `start` | Timestamp when the flag becomes active. |
| `end` | Timestamp when the flag stops being served. |

## Example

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
    start: 2021-03-20T00:00:00.1-05:00
    end: 2021-03-21T00:00:00.1-05:00
```

## Dates and clients

Date formats, and how clients see the window open and close (polling clients see it, stream clients are not told), are on the [scheduled rollout](scheduled.md#date-formats) page.

## A/B testing

Combine `experimentation` with [data collection](../../go-module/data_collection.md) (or an exporter in the relay proxy) to track which variation each user received during the test window.

To estimate how long an experiment should run, you can use VWO's [A/B test duration calculator](https://vwo.com/tools/ab-test-duration-calculator/).
