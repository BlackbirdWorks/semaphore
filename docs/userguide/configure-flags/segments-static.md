# Segments, static

A static segment is a list of members written in a `Segments` file. Use it for small lists that rarely change, such as
testers. For big lists use a [dynamic segment](segments-dynamic.md).

A `Segments` file:

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta-testers
    members:
      - alice
      - bob
  - name: nobody-yet
    members: []
```

List the file in the `segments` of a flag set file, next to the flag files:

```yaml
flags:
  - key: flags/checkout.yaml
segments:
  - key: segments/testers.yaml
```

Use it in a rule: `query: targetingKey in segment("beta-testers")`, see [segments](segments.md).

## Fields of a definition

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | Name used in rules |
| `members` | list of strings | none | The members. An empty list is allowed |

## In-process providers

A flag that uses static segments works in an in-process provider of GO Feature Flag. The relay writes the members of the
segment into the rules it hands to the provider, so the provider needs no store. A segment of more than 1000 ids or
64 KiB of ids (the defaults of `server.inProcessEvaluation.maxInlinedSegmentSize`), a member with a quote, a backslash, a control character or a number spelling (such as `42`, `42.5` or `1e3`), a segment test on a nested attribute (such as `user.id`), or a JSON Logic
query that uses a segment, is not written. The flag is then served disabled to the in-process provider with the reason
in its metadata, and evaluates on the relay as before. See [endpoints](../relay-proxy/endpoints.md#in-process-providers).

With `server.inProcessEvaluation` on, the segment members of every inlined (static or snapshot) segment are sent to the clients that hold the API key of that flag set. A flag set without API keys is public: its members are never inlined, and its flags that use segments are evaluated on the relay. Lookup segments are never sent: their members stay in the store. Every holder of a key of the flag set receives the member list of each eligible segment, so keep the key private, and leave `server.inProcessEvaluation` off if the members must not leave the relay.

## Limits

- At most 100000 members for each segment. Duplicates are refused.
- A change reaches the relay at its next look at the bucket.
- A segments file that later becomes invalid keeps serving its last good members.
- Several files can be listed. When a name is defined twice, the first definition in list order stands and the later one
  is skipped with a warning, see [a name defined twice](../reference/segments-static-formats.md#a-name-defined-twice).
- In the Go module, see [Go module targeting](../go-module/targeting.md).

Next: [dynamic segments](segments-dynamic.md).
