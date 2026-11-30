# Segments

## Overview

A segment is a named set of identifiers (user ids, emails, account ids) that targeting rules can test an attribute against. The members are not written in the flag file, so a large audience does not slow down loading flags, and the flags do not change when the audience does.

There are two kinds of segment, chosen by the `type` of the segment definition:

| | [Static segment](segments-static.md) (`file`) | [Dynamic segment](segments-dynamic.md) (`redis`, `valkey`) |
|---|---|---|
| Where the members live | in the memory of the process, loaded from a member file | in the store (Redis or Valkey); never copied whole |
| Memory use | grows with the list | bounded cache of recent answers, when the resolver is used |
| Freshness | as of the last load of the file | as of the last lookup (cache TTL, when the resolver is used) |
| Cost of a lookup | a hash lookup in memory | one batched call to the store for the lookups of a rule (one round trip on a single node), plus the cache when the resolver is used |
| Use it for | small, rarely changing lists | large or fast changing audiences |

The rule syntax, the three answers and the failure policy on this page are the same for both kinds.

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

> [!NOTE]
> On the relay proxy, static segments come from a published `Segments` document (see [Segments - static](segments-static.md))
> and dynamic segments from a Redis or Valkey connection (see [Segments - dynamic](segments-dynamic.md)). Go applications
> can use both (see [Use segments in the Go module](#use-segments-in-the-go-module)).

## Syntax

### Rules format

```text
<attribute> in segment("<name>")
```

- `<attribute>` is a context attribute, such as `targetingKey`, `email` or `user.id`. Its value is the identifier that is looked up.
- `<name>` is a string literal: 1 to 64 characters of `a-z`, `0-9`, `_` and `-`. It cannot be built from the context.
- The term works anywhere a comparison works: with `and`, `or`, `not` and parentheses.
- `in` can be written `IN`. Blanks inside the call are ignored.
- An attribute that is named `segment` is still an attribute: `segment eq "x"` and `segment in ["a", "b"]` are not segment terms. Only a word `segment` that is called, `segment(`, is the function.

```text
targetingKey in segment("beta-users")
targetingKey in segment("beta-users") and not (email in segment("churned"))
plan eq "pro" or user.id in segment("employees")
```

### JsonLogic format

```json
{"inSegment": [{"var": "targetingKey"}, "beta-users"]}
```

- The first operand is `{"var": "<attribute>"}`, the second is the name, a string literal.
- `inSegment` is allowed as the query, or as an operand of `and`, `or`, `!` and `!!`.
- It is not allowed anywhere else: not as an argument of another operation, and not in the iterators (`map`, `filter`, `reduce`, `all`, `some`, `none`), where it would run once for each element.

```json
{"and": [
  {"inSegment": [{"var": "targetingKey"}, "beta-users"]},
  {"!": {"inSegment": [{"var": "targetingKey"}, "churned"]}}
]}
```

### Limits

- A rule has at most 32 different segment terms. The same segment tested on the same attribute counts once.
- A segment term is not allowed in the `defaultRule`.
- The attribute value is the identifier that is looked up.
  - A string is used as it is.
  - An integer of any kind is written in decimal.
  - A float or a JSON number that holds a whole number is written in decimal too (`42`, never `4.2e+01` or `42.0`; a JSON document decodes its numbers as floats).
  - A float is exact only up to 2^53: above that the identifier is the number that the float holds, which can differ from the number that was written, so use strings for large ids.
- An attribute inside a typed Go value (`map[string]string`, a struct with JSON tags, a pointer) is read from the JSON form of that object, as `encoding/json` writes it. A value that cannot be encoded makes the attribute unreadable: it is not a member of any segment.
- An attribute that is missing, empty, or not one of these (a boolean, a number with a fraction, `NaN`, infinity, a list, an object) is not a member of any segment, and no lookup is done for it.

## Load-time validation

The queries are parsed and compiled when the flags are loaded. A flag with an invalid segment term is rejected like any invalid flag, and `semaphore lint` reports it. The message names the rule and the place in the query:

```text
targeting rule "beta users" (index 0): invalid query: parsing the query: invalid segment() term at offset 29: invalid segment name "Bad": use 1 to 64 characters of a-z, 0-9, _ and -
targeting rule (index 2): invalid segment() term at $.and[1]: inSegment is only allowed as the query or as an operand of and, or, ! and !!, not inside the operation "map"
```

| Mistake | Message says |
|---|---|
| Name that is not a literal, such as `segment(beta)` | the segment name must be a string literal |
| Name with other characters, upper case, or more than 64 characters | invalid segment name |
| `key eq segment("a")`, `segment("a")` alone | segment() is only valid as the right side of "in" |
| Two arguments, or a missing parenthesis | segment() takes exactly one argument |
| `inSegment` in an iterator, or under another operation | not allowed inside the operation |
| A segment term in the `defaultRule` | segment terms are not allowed in the defaultRule |

In the Rules format the offset is the position in the query, counted in bytes from 0, after the engine has joined the lines of a multi-line query with a space. In the JsonLogic format the place is a path such as `$.and[1]`.

The rules that a [scheduled step](rollout-strategies/scheduled.md) carries are checked too when the flags are loaded. These reject the flag, with `scheduled step <index>` in the message:

- a segment term that is not valid
- a segment term in the default rule of a step
- an `onError` that is not `skip` or `match`
- a query of a step's targeting rules that starts with `{` (after any spaces, tabs or line breaks) and does not decode as JsonLogic

The default rule of a step ignores its query, so the last check does not apply to it.

A segment that is not defined (see below) is not an error: the flag loads, a warning is logged, and the segment matches nobody.

## Membership: member or not a member

For each segment term the engine learns one of two answers, as LaunchDarkly's evaluator does (`evaluator_clause.go` and `evaluator_segment.go` of [go-server-sdk-evaluation](https://github.com/launchdarkly/go-server-sdk-evaluation)):

| Answer | Meaning |
|---|---|
| member | the value is in the segment |
| not a member | the value is not in the segment, **or the answer could not be obtained**: the store is down, the lookup timed out, the request ended, there is no provider, the segment is missing in the store (`missingKey: notMember`, the default) or the segment is not defined |

There is no third value by default. What cannot be answered is "not a member", and `not` flips it as usual: `not (targetingKey in segment("blocked"))` matches while the store is down.

**Outage note.** While the store cannot answer:

- A rule that matches the people who are NOT in a segment matches everybody. That is a `not`, or a `!=`-style exclusion such as `not (id in segment("blocked"))`.
- A rule that matches the members matches nobody.
- Read the evaluation status (below) when you need to know that the answer was a fallback.
- A segment that must fail closed (a deny list) can say so with its failure policy or with the explicit opt-in below.

The evaluation reason does not change: it stays `TARGETING_MATCH` or `DEFAULT`. A value that depended on a segment lookup is not cacheable, and neither is any value of a flag whose rules use a dynamic segment.

### Opt-in: unknown and `onError: match`

A segment definition can ask for the three-valued logic with `onError: unknown`.

- The lookups of that segment that cannot be answered are then unknown.
- A rule combines its terms with three-valued logic, and a result that does not depend on an unknown term is still known.
- A segment that is missing from the store is "not a member" by default, so `onError: unknown` does not apply to it (a known answer is never unknown).
- To make a missing segment unknown, set `missingKey: unknown` in the store options.

| Rule | A is unknown, the rest is | Result |
|---|---|---|
| `plan eq "free" and A` | `plan` is `"pro"` | no match (known) |
| `plan eq "pro" or A` | `plan` is `"pro"` | match (known) |
| `plan eq "pro" and A` | `plan` is `"pro"` | unknown |
| `not A` | | unknown |

When the result of a rule is unknown, **the rule is skipped**: it does not match and the next rule is evaluated. A rule can choose to match instead, which is what a deny rule needs (fail closed):

```yaml
- name: blocked users
  query: targetingKey in segment("blocked")
  onError: match
  variation: denied
```

`onError` of a rule is `skip` (the default) or `match`. It only matters for rules with a segment whose definition opted in with `onError: unknown`: with the default policy no term is unknown, so there is nothing for the rule to decide.

### Order of the terms

A rule is evaluated left to right, with the short circuit of `and` and `or`. A rule that reaches a segment term looks
up all its segment terms in one call to the store. So put the cheap conditions first: `plan eq "free" and k in segment("x")`
looks nothing up when `plan` is not `free`, and `k in segment("x") or plan eq "pro"` always looks up.

- A rule that does not reach a segment term makes no lookup and its value stays cacheable.
- A disabled rule makes no lookup.
- No lookup is made when the request has already ended: the lookups then take the `onError` of their segment (not a
  member by default).

### Failure policy of a segment

A segment definition can say what an unanswered lookup of that segment becomes, before the rule combines it:

| `onError` of the segment | An unanswered lookup is |
|---|---|
| `notMember` (default) | not a member |
| `member` | a member |
| `unknown` | unknown (the opt-in above) |

### Segments that are not defined

When a set of segment definitions is configured, a rule that uses another name is accepted:

- The relay logs one warning per applied generation.
- It lists the name in `/info` (`segments.unresolvedNames`) and in `semaphore_resource_count{kind="unresolvedSegment"}`.
- The segment matches nobody (`not (x in segment("ghost"))` is then true for everybody).

Without any definition, every segment is looked up through the provider as it is.

### Evaluation status

The membership is two-valued, so the evaluation reports beside the result how the lookups went, with the names of LaunchDarkly's `bigSegmentsStatus`. The worst status of the segments of one evaluation wins:

| Status | Meaning | Rank |
|---|---|---|
| `HEALTHY` | every lookup was answered from current data | best |
| `STALE` | the answers were given, from data that is older than it should be (a snapshot that could not be refreshed and keeps its last known good set); the answers are used | |
| `NOT_CONFIGURED` | a rule uses a segment and no provider is configured | |
| `STORE_ERROR` | a lookup was not answered (store error, timeout, ended request, provider that panicked or left a lookup untouched) | worst |

An evaluation that looked no segment up has no status.

- The relay proxy returns it as the `semaphore_segmentStatus` metadata key of the evaluation responses of the four endpoints (OFREP single, OFREP bulk, `/v1/feature/{flagKey}/eval` and `/v1/allflags`) when the evaluation used a segment and the status is not `HEALTHY`.
- A healthy evaluation and a flag without a segment have no such key, so their responses are unchanged.
- OFREP does not send it when the Semaphore metadata is disabled.

## Use segments in the Go module

```go
catalog, err := segment.NewCatalog(
    segment.Definition{Name: "beta-users", Type: segment.TypeFile},
    segment.Definition{Name: "churned", Type: segment.TypeFile, OnError: segment.OnErrorNotMember},
)
// ...
client, err := ffclient.New(&ffclient.Config{
    Retriever: &fileretriever.Retriever{Path: "flags.yaml"},
    Segments:  catalog,
    SegmentProvider: segment.NewMemoryProvider(map[string][]string{
        "beta-users": {"alice", "carol"},
        "churned":    {"carol"},
    }),
})
```

- `segment.Definition` has a `Name`, a `Type` (`file` for a static segment, `redis` or `valkey` for a dynamic segment) and an `OnError`. It never holds members.
- A `segment.Provider` answers `Contains(ctx, []segment.Lookup) error`. All the lookups of a rule are sent in one call.
  A lookup it cannot answer takes the `onError` of its segment (not a member by default), and the evaluation reports
  `STORE_ERROR`. A provider that panics is not trusted: all its lookups are unanswered.
- A provider that can serve older data reports it by implementing `segment.StaleReporter` (`Stale() bool`); the
  evaluation then reports `STALE`.
- `segment.NewMemoryProvider` serves the `file` type and tests. `segment.ReadMemberSet` reads a member file.
- The dynamic providers are in [Segment stores in the Go module](../go-module/segment-stores.md).
