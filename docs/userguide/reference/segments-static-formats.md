# Segments - static

A static segment is a segment of type `file`: its members are written in a `Segments` file and ship with the
flags. Use it for small lists that change rarely (an internal testers list, a handful of accounts). See
[Segments](../configure-flags/segments.md) for what a segment is, the rule syntax and the two answers (member, not a member).

## Example

A `Segments` document with two static segments (see [the document format](../go-module/flagspec.md#segments-document)):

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

A flag set file lists the file in `segments`, and its rules use the segment:

```yaml
query: targetingKey in segment("beta-testers")
```

Save the file in the bucket and list it in `segments` of the flag set file. A change of members reaches the relay at
the next look at the bucket.

## Limits

- At most 100000 members and 4 MiB for each segment. Duplicates are rejected, an empty list is allowed.
- Memory grows with the list. For a large or fast changing audience use a [dynamic segment](segments-store-setup.md).
- A lookup is made in memory: it never fails because of a store. The members are as fresh as the last look at the bucket.
- A flag set is served only when every one of its files (flag files and `Segments` files) has loaded. A new flag set
  whose segments file never loaded stays `pending` and serves no flag. A flag set that was built keeps its last build.
- A `Segments` document that stops being good (does not decode or validate, or is stale) keeps serving its last good
  members. The evaluation still reports `HEALTHY`; `/info` shows the object as `invalid` or `stale`.
- A change of members is reported as an update of the flags that use the segment (change streams, `/v1/flag/change`).
  A segment that no flag uses changes nothing.
- A flag set can list several files in `segments`. A segment name belongs to the flag set: see
  [a name defined twice](#a-name-defined-twice).
- Two public flag sets can define a segment of the same name with different members: a flag always uses the members of
  its own flag set.
- `/info` shows how many static and dynamic segments each flag set has.

## A name defined twice

Inside one flag set, the first definition of a segment name stands and a later one is not loaded. First means the order
of the `segments` list (with a prefix entry, the order of the keys), then the order inside the file. The flag set stays
`ready` and keeps serving.

- The relay writes one `WARN` line for each conflict, however many flag sets have it: `a segment name is defined
  twice: the first definition stands, the later one is not loaded`. Members are never logged.
  - `segment`, `kept` and `skipped` (files, as `connection/key`) say which definition it is.
  - `flagSetCount` is the number of flag sets that have it, `flagSets` the names of at most 5 of them.
  - The line is not written again while a flag set still has the conflict.
  - At most 20 new conflicts are written at once; one more line counts the others in `notListed`.
- `/info` lists it under `config.flagSets[].segments`: `conflicts` (`name`, `kept`, `skipped`, at most 20) and
  `conflictCount`. Both are left out without a conflict.
- For a skipped definition no store is read or checked, and `segmentBindings` does not count it.
  It is loaded when another flag set takes that name from the same file.
  A flag set whose entry turned invalid also keeps loaded a dynamic definition that it already holds from that file.
- List order decides at every change. If a file listed earlier starts to define a name that a later file serves, the
  earlier file takes over.
- A file that defines a name twice is loaded, with its first definition. Any other problem still refuses the file.
  Tools that validate a file outside the relay still report the repeated name as an error.
- Two flag sets have their own names: each can define `beta` with other members.

## Use it in the Go module

```go
catalog, err := segment.NewCatalog(
    segment.Definition{Name: "beta-users"},
)
// ...
client, err := semaphore.New(&semaphore.Config{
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
