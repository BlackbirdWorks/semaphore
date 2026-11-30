# Segments: engine internals

For people who work on the segment engine or write a segment provider. A user of the relay needs [Segments](../configure-flags/segments.md) only.

## Typed Go values as attributes

- An attribute inside an object that the Go client passes as a typed value (`map[string]string`, a struct with JSON tags, a pointer) is read from the JSON form of that object.
  - Its names, its embedded fields, its omitted fields and its ties are exactly what `encoding/json` does.
  - Its numbers keep the digits that JSON prints for them (an integer of any size is exact; `1.0` and `1e3` are `1` and `1000`, `1.5` is not an identifier).
  - A `float32` holds what JSON prints for it (`float32(100000008)` is `100000010`): use integers, strings or `float64` for identifiers.
  - A value that cannot be encoded inside that object makes the attribute unreadable: it has no identifier and is not looked up. That is: a cycle, a NaN, a channel, a `MarshalJSON` that panics, a nil pointer embedded in a struct whose type has a `MarshalJSON` method.
  - Only that object is converted, once for the evaluation, so an unencodable value in another attribute of the context does not matter.

## What is looked up

A rule is evaluated left to right, like a rule without segments, with the short circuit of `and` and `or`, until it reaches a segment term.

- If it does not reach one, the rule is decided: the provider is not called, the evaluation has no segment status and the value stays cacheable. An operand that fails before that is an error of the rule, as in a rule without segments.
- If it reaches one, every term of the rule is looked up in one call to the provider (a term whose attribute is missing or is not an identifier is not a member and is not sent). The rule is then evaluated again, whole, with the answers.

So the order of the operands matters. Put the cheap conditions first: `plan eq "free" and k in segment("x")` looks nothing up when `plan` is not `free`, and `plan eq "pro" or k in segment("x")` looks nothing up when `plan` is `pro`; `k in segment("x") or plan eq "pro"` always looks up, because the segment comes first.

With the answers, an unknown term (a segment that opted in) does not stop the evaluation.

- `unknown or x` and `unknown and x` evaluate `x`, as the three-valued logic needs.
- An operand that the answers make unnecessary is not evaluated: `k in segment("a") or user.id eq "staff"` does not read `user.id` for a member of `a`, as the list form of the rule does not.
- An operand that is reached and fails makes the rule fail, as in a rule without segments, whatever `onError` says: `onError` is for a result that is unknown, not for an error.
- A rule makes at most one call to the provider.
- A disabled rule is not evaluated, so it looks nothing up.
- The provider is not called either when the request context has ended (see below). The lookups are then not a member (unknown for a segment that opted in).


## Provider contract

- `segment.Definition` has a `Name`, a `Type` (`file` for a static segment, `redis` or `valkey` for a dynamic segment) and an `OnError`. It never holds members.
- A `segment.Provider` answers `Contains(ctx, []segment.Lookup) error`.
  - All the lookups of a rule are sent in one call, so a store can answer them in one round trip.
  - A lookup the provider cannot answer is not a member (unknown for a segment that opted in).
  - When it returns an error, the lookups that it answered before keep their answers and the others are not answered, whether the error comes from the store or from the end of the request context during the call.
  - A provider that panics is not trusted: all lookups are unanswered, then the failure policy of the segment applies.
- A provider can fail in four ways, and all are the same to the engine:
  - it returns an error
  - it panics (only the type of the panic value is logged)
  - it leaves a lookup untouched
  - it sets a state that is not one of the three constants
- The lookups that were not answered with a member or a non member are then not a member by default (all of them after a panic), and the evaluation reports `STORE_ERROR`.
- The rule is evaluated with the answers it has, so an answer that decides the rule still decides it.
- A request context that has ended before the call is the same, without a call.
- One that ends during the call is an error of the provider like another, and the answers given before keep their value.
- `segment.NewMemoryProvider` holds the members in memory as hash sets. It serves the `file` type and tests.
- `segment.ReadMemberSet` reads a member file straight into a set, bounded by `segment.Limits` (rows and bytes, with defaults).
  - One value per line.
  - A UTF-8 byte order mark, blanks, carriage returns and blank lines are ignored.
  - Duplicates are one member.
- `segment.NewMemoryProviderFromSets` builds a provider from the sets.
- The segment package does not depend on the rules engine, so a provider package does not pull the parser in.

### For the relay proxy

- `flagdef.Context.RequestContext` is the context of the request: the lookups honour its end. The variation functions of the Go client do not carry a request context, so they use `context.Background()`; the relay proxy will set it for each request.
- `InternalFlag.SegmentTerms(svc)` returns the distinct (segment, attribute path) terms of a flag, scheduled rules included, so the relay can prefetch the lookups of a request. `SegmentNames` and `UsesSegments` are built on it. They parse the queries: call them when a flag is loaded.

## What is not available yet

- Loading `file` segments from an S3 object (the engine only reads a member file from a reader; fetching it needs the configuration layer and will come with the relay wiring and the membership tooling).
- Tools to import and swap members.

## Static segments in the relay proxy

A flag set lists the `Segments` documents that its rules can use in `segmentSources`. When the relay proxy builds the flag set it makes one catalog of the segments of those documents (a later source wins on a repeated name).

- The members of a static segment are read once for each version of the document, held as a hash set in memory and shared by the flag sets that list the document.
- A rule over a static segment is answered from that set: no call to a provider and no allocation more than the same rule over an `in [...]` list.

- **A flag set is built only when every one of its sources resolves** (the flags objects and the `Segments` objects).
  - A new flag set whose segment source never loaded stays `pending` and serves no flag.
  - Only a flag set with an earlier valid build keeps serving it, flags and catalog together, so a change of another source never builds it against an incomplete catalog.
- **A reload that changes the members** builds a new catalog for the flag sets that list the document and the next request uses it.
  - A flag set that does not list the document is not rebuilt.
  - The flags that use a changed segment are reported as updated to the change streams (WebSocket, SSE, OFREP event stream) and their hash in `/v1/flag/change` changes.
  - A segment that no flag uses changes nothing.
- **The public flag set** keeps, for each flag, the catalog of the flag set that the flag comes from: two public flag sets can define a segment of the same name with different members, and a flag always uses the members of its own flag set.
- **A segments object that stops being good** (a version that does not decode or validate, or is stale) keeps serving its last good members.
  - The evaluation still reports `HEALTHY`: static members are published content like flags, and a flag that is kept as last known good is not marked in a response either.
  - The degradation is in `/info`: the object shows `invalid` or `stale` with the checksum that it still holds, and the flag sets that list it.
- `/info` shows, for each flag set, how many static and dynamic segments it has (`segments`, left out when it has none). A segment source that is not a loaded `Segments` object makes the entry of the flag set invalid: a flag set that was built keeps its last build, a new one stays pending.

