# Segments - static

A static segment is a segment of type `file`: its members are written in a published `Segments` document and ship with the
flags. Use it for small lists that change rarely (an internal testers list, a handful of accounts). See
[Segments](segments.md) for what a segment is, the rule syntax and the two answers (member, not a member).

## Example

A `Segments` document with two static segments (see [the document format](../go-module/controlplane.md#segments-document)):

<!-- segments-doc -->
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

A flag set lists the document in `segmentSources`, and its rules use the segment:

```yaml
query: targetingKey in segment("beta-testers")
```

Publish with [`semaphore-cli publish`](../tooling/publish.md). A change of members reaches the relay with the next
generation of the control plane.

## Limits

- At most 100000 members and 4 MiB for each segment. Duplicates are rejected, an empty list is allowed.
- Memory grows with the list. For a large or fast changing audience use a [dynamic segment](segments-dynamic.md).
- A lookup is made in memory: it never fails because of a store. The members are as fresh as the last published
  generation.
- A flag set is served only when every one of its sources (flags and `Segments` documents) has loaded. A new flag set
  whose segment document never loaded stays `pending` and serves no flag. A flag set that was built keeps its last build.
- A `Segments` document that stops being good (does not decode or validate, or is stale) keeps serving its last good
  members. The evaluation still reports `HEALTHY`; `/info` shows the object as `invalid` or `stale`.
- A change of members is reported as an update of the flags that use the segment (change streams, `/v1/flag/change`).
  A segment that no flag uses changes nothing.
- A flag set can list several documents in `segmentSources`: a later source wins on a repeated segment name.
- Two public flag sets can define a segment of the same name with different members: a flag always uses the members of
  its own flag set.
- `/info` shows how many static and dynamic segments each flag set has.

## Use it in the Go module

```go
catalog, err := segment.NewCatalog(
    segment.Definition{Name: "beta-users", Type: segment.TypeFile},
)
// ...
client, err := ffclient.New(&ffclient.Config{
    Retriever: &fileretriever.Retriever{Path: "flags.yaml"},
    Segments:  catalog,
    SegmentProvider: segment.NewMemoryProvider(map[string][]string{
        "beta-users": {"alice", "carol"},
    }),
})
```

- `segment.NewMemoryProvider` and `segment.NewMemoryProviderFromSets` build the provider from member sets.
- `segment.ReadMemberSet` reads a member file (one value per line; blanks, a byte order mark and blank lines are
  ignored; duplicates are one member), bounded by `segment.Limits`.
