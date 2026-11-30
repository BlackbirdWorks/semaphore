# Percentage rollout

## Overview

A **percentage rollout** (also called a **canary release**) serves a feature to a fixed percentage of users instead of everyone at once.

## Define a percentage rollout

Configure `percentage` in `defaultRule` or any `targeting` rule as a map of **variation name** to **percentage weight**:

> [!NOTE]
> Percentages do not have to sum to 100—Semaphore normalizes them as fractions of the total weight.
> Each percentage must be a finite, non-negative number (negative, `NaN`, or infinite values are rejected).
>
> *Example: `variation1: 10` and `variation2: 50` splits traffic as `10/60` and `50/60`.*

## Examples

### In `defaultRule`

Serves `disabled` to `99%` of users and `enabled` to `1%`:

```yaml
percentage-flag-1:
  variations:
    disabled: false
    enabled: true
  defaultRule:
    percentage:
      disabled: 99
      enabled: 1
```

### In a `targeting` rule

Splits `admin` users 50/50 between `disabled` and `enabled`, while non-admin users receive `disabled`:

```yaml
percentage-flag-1:
  variations:
    disabled: false
    enabled: true
  targeting:
    - query: admin eq true
      percentage:
        disabled: 50
        enabled: 50
  defaultRule:
    variation: disabled
```

## Limits

- The same user (the same `targetingKey`, or the same value of the attribute named by `bucketingKey`) gets the same
  variation across servers and relay restarts, for a fixed configuration.
- Assignments of different flags are independent: the same user can get different variations in two flags with the same weights.
- Editing percentages can reassign users:
  - With two variations, a change of weights cleanly moves traffic from one variation to the other.
  - With more than two variations, a change of weights can move several bucket boundaries, so some users get another
    variation.
