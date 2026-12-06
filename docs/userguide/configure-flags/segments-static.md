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

## Limits

- At most 100000 members and 4 MiB for each segment, and a member is at most 4096 bytes. Duplicates are refused.
- A change reaches the relay at its next look at the bucket. A change of members counts as an update of the flags that
  use the segment.
- A flag set is served only when all its files have loaded. A segments file that later becomes invalid keeps serving its
  last good members.
- Several files can be listed. A later file wins on a repeated name.
- In the Go module, see [Go module targeting](../go-module/targeting.md).
