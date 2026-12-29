# Write segments from Go

The Go package `sdk/v1/segments` writes the members of a [dynamic segment](segments-dynamic.md) to Valkey, Redis or
DynamoDB. You give
it the name of a segment and the members it must have. It reads what the store holds, compares, and sends only the
difference. It also reads: membership of ids, a cursor over the members, and the segment metadata.

| Store | Adapter package (under `sdk/v1/segments/adapters/`) | Client you give it |
|---|---|---|
| Valkey | `valkeystore` | `valkey-go` |
| Redis | `redisstore` | go-redis v9 |
| DynamoDB | `dynamodbstore` | AWS SDK v2 DynamoDB client, and the table name |

Use it when your own service owns the member list. For files and S3 use the [CLI](../tooling/segment.md).

## Example

```go
package main

import (
	"context"
	"log"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

func main() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close() // the writer never closes your client

	store, err := valkeystore.New(client)
	if err != nil {
		log.Fatal(err)
	}

	writer, err := segments.New(store, []segments.Definition{
		{Name: "beta-testers", Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
		{Name: "vip", Mode: segments.ModeSnapshot, VersionKey: "semaphore:segment:vip:version"},
	})
	if err != nil {
		log.Fatal(err)
	}

	report, err := writer.Set(ctx, "beta-testers", []string{"ada", "grace"})
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("added %d, removed %d, unchanged %d", report.Added, report.Removed, report.Unchanged)

	_, err = writer.Set(ctx, "vip", []string{"ada", "linus"})
	if err != nil {
		log.Fatal(err)
	}
}
```

For Redis, give the writer a go-redis client and the Redis adapter. The rest is the same:

```go
store, err := redisstore.New(redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", MaxRetries: -1})) // go-redis v9
```

Turn the retries of the go-redis client off (`MaxRetries: -1`), as above. The writer counts what each command changed,
and a client that sends a command again after a lost reply would count it as zero, so a change that was made would go
unannounced. `redisstore.New` refuses a `*redis.Client` or `*redis.ClusterClient` that retries (`redisstore.ErrRetries`); it cannot
see the options of another kind of client, so there the setting is yours. The writer retries the steps it knows are safe,
and reports a change that may have been applied as `ErrPartial`. `semaphore-cli` does this for its Redis connections.

The Redis adapter is verified against a single Redis node. A Redis Cluster and a Redis Sentinel set are not tested.

Use the same definitions as in your segments file. `segments.NewFromDocument(store, doc, "main")` reads a
`*flagspec.SegmentsDocument` and takes the dynamic segments of the connection `main`, the one your `store` is a client
of. Segments of other connections are not known to this writer (`ErrUnknownSegment`): make one writer for each
connection. The name may be empty when the document uses one connection only; with several, the error names them.
If the relay's connection has a `keyPrefix`, pass `segments.WithKeyPrefix`; if its resolver normalizes ids, pass
`segments.WithNormalize(segments.NormalizeTrimLower)` and `segments.WithMaxIDBytes` with the same values, because the
relay looks an id up as it normalizes it.

- `WithMaxIDBytes` now defaults to `512` bytes (matching the relay default).
  - An explicit `WithMaxIDBytes(0)` also selects `512` bytes (previously `0` meant unlimited), so existing writers can reject ids longer than `512` bytes after upgrading.
  - If a relay configures `segments.resolver.maxIdBytes` above `512`, pass that same positive value to `WithMaxIDBytes`.
- Stored members longer than the writer's limit are protected:
  - `Set`, `SetFrom`, and `Diff.Apply` keep them in place (`Report.Kept.TooLong`) instead of removing them.
  - `SetStream` (on `set` layout), `Remove`, `RemoveFrom`, `RemoveStream`, and `Contains` return `ErrIDTooLong` for over-limit ids.
- The writer records `maxIdBytes` in metadata; the relay logs a warning and reports a mismatch when it differs.

## What a change does

The mode of the segment decides, not the caller.

| Mode | What `Set` does | When a relay sees it |
|---|---|---|
| `lookup` | Changes the members in place. Writes no version key, and raises the metadata version | Within one version interval, when the segment declares no `version` and the store keeps the metadata for the relay (Valkey, DynamoDB): the relay drops the cached answers of the segment. On Redis they wait for `lru.ttl`. With a `version.key`: when `Bump` writes it, or when its cache entry for the id expires (`lru.ttl` of the segment; at once when its cache is off) |
| `snapshot` | Changes the members, then writes the version key once | At its next version poll, when it pulls the whole segment again |

- A `snapshot` segment with no `version` in its definition follows the metadata of the SDK on a `valkey` connection:
  the relay reads it every `5s` by default and pulls the whole segment when the writer changed it. The read has no setting
  of its own: it runs at the shortest `version.interval` of the snapshot segments of the same segments file on the
  connection (one read for all of them). A `version.key` wins.
  Elsewhere, the relay pulls the whole segment at every scheduled refresh.
- A `snapshot` set that changes a lot is replaced in one atomic step in the store, so the store never holds a
  half-written set. A small change goes in place. The first load of an empty `snapshot` set counts as a large change.
  - A relay pulls a large set in pages. If a swap happens while it is between pages, it can read old and new members
    together. It reads the new set whole at its next pull, which the version key starts.
- The share that counts as large is the ids to add and to remove, of all ids in the store and in your list: half or
  more. Change it with `segments.WithSwapShare` (`0` never replaces whole).
- The same list again writes nothing and announces nothing.
- A `lookup` change updates the members in place, never replaces the set whole and never writes the version key. It
  raises the metadata version, which every relay on Valkey or DynamoDB whose definition declares no `version` follows: it drops the cached
  answers of that segment within one interval.
- `Bump` is the one call that writes the version key of a `lookup` segment that declares `version.key`. It is an explicit
  act: a relay watches that key and drops its cached answers when it changes.

## Keys

For a segment named `vip` with the default key prefix `semaphore:segment:`:

| Key | Set layout | Keys layout (`cats`) |
|---|---|---|
| Members | `semaphore:segment:{vip}` (one set) | `semaphore:segment:cats:<id>` (one key per id) |
| Lock | `semaphore:segment:{vip}:import:lock` | `{semaphore:segment:cats:}:import:lock` |
| Metadata | `semaphore:segment:{vip}:meta` | `semaphore:segment:{cats}:meta` |
| Version key | `version.key` of the definition, snapshot only | none |

- The `keys` layout is for `lookup` segments only; a definition with `layout: keys` and `snapshot` is refused.
- The lock and the metadata are never members. A custom `key` in the definition changes the member keys only: the
  metadata keeps `{<name>}`, so on a cluster it is then in another slot than the set.
- In a `keys` segment, an id that would be the key of the lock, of the metadata or of the version key (for example
  `:import:lock` under some prefixes) is rejected like an invalid id: it is counted in the report and never written.
- `New` refuses definitions whose keys meet: the member key (or prefix), version key, lock or metadata key of one
  segment may not equal, or lie under the prefix of, a key of another (or of the same) segment. The error names the
  two segments and the kind of key.

## Calls

| Call | What it does |
|---|---|
| `Set(ctx, name, members)` | Makes the members exactly your list. `SetFrom` takes a stream of ids (an `iter.Seq2[string, error]`); the streamed calls are for a list too large for memory (see [Large lists](#large-lists)) |
| `Diff(ctx, name, members)` | Computes what `Set` would do and writes nothing (no lock, no mark, only reads: it works on a read-only replica). Returns a `*Diff`: `Apply(ctx)` does it |
| `Add`, `Remove` | Change only the ids you give, in place. `AddFrom` and `RemoveFrom` take a stream of ids |
| `Bump(ctx, name)` | Writes the version key (a `snapshot` segment, or a `lookup` segment that declares `version.key`) and counts the metadata, without a change of members. Use it after `ErrNotAnnounced`, or after `ErrMetaNotWritten` when you no longer have the list |
| `Contains(ctx, name, ids...)` | For each id, whether it is a member. One round trip, both layouts |
| `Members(ctx, name)` | A Go iterator over the member ids. It uses a cursor, never `SMEMBERS` or `KEYS` |
| `Stat(ctx, name)` | Member count, version key value and the metadata |

## Look first: Diff and Apply

Use `Diff` when you want to see a full `Set` before it happens. `Diff` writes nothing. `Apply` does it.

```go
diff, err := writer.Diff(ctx, "vip", []string{"ada", "linus"})
if err != nil {
	log.Fatal(err)
}

log.Printf("add %d, remove %d, keep %d", diff.Added(), diff.Removed(), diff.Unchanged())

for id := range diff.Removes() { // sorted; Adds() is the same
	log.Printf("would remove %s", id)
}

// Empty() is true when no member changes. Apply still runs the same repair as Set
// (it announces a change that an earlier writer left unannounced), so call it anyway.
report, err := diff.Apply(ctx) // same report as Set
if errors.Is(err, segments.ErrStale) {
	// another writer changed the segment after the diff: nothing was written, compute the diff again
}
```

- `Apply` takes the lock and reads the segment again. When the changes it would make are not the ones you saw, it returns
  `ErrStale` and writes nothing. Stale means that the members changed: a change of the metadata alone (another writer
  announced, with no change of the members) is not stale, and `Apply` goes on.
- A diff is applied once: a second `Apply` returns `ErrApplied`.
- `Apply` leaves the same state as `Set` would: a `lookup` segment changes in place, a `snapshot` segment is written and
  announced once.
- On a read-only endpoint `Diff` works and `Apply` returns `ErrReadOnly`: point the writer at the writable endpoint.
- Why the second read: `Apply` does not trust a saved version, so it also works for a segment that has no metadata
  (members edited by hand). It costs one more scan of the segment.
- The diff holds your list in memory (for a segment of 500,000 members that is small). `Diff` does not check the size
  limit of the store (the DynamoDB `set` layout); `Apply` refuses a list that does not fit, before it writes.
- The package documentation has runnable examples: `go doc github.com/blackbirdworks/semaphore/sdk/v1/segments`.

## Streams, bad lines and ids

`SetFrom`, `AddFrom` and `RemoveFrom` take an `iter.Seq2[string, error]`, so a list that does not fit in memory can be
read as it is written. Yield `segments.Reject(reason)` in place of an id for a line that holds none: the call counts it
in `Report.Rejected` and goes on. Any other error that the input yields ends the call and is returned.

```go
func ids(path string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		f, err := os.Open(path)
		if err != nil {
			yield("", err)
			return
		}
		defer f.Close()

		sc := bufio.NewScanner(f)
		for sc.Scan() {
			id := strings.TrimSpace(sc.Text())
			if id == "" {
				if !yield("", segments.Reject(segments.ReasonEmpty)) {
					return
				}
				continue
			}
			if !yield(id, nil) {
				return
			}
		}
		if err := sc.Err(); err != nil {
			yield("", err)
		}
	}
}

report, err := writer.SetFrom(ctx, "vip", ids("vip-ids.txt"))
if err != nil {
	log.Fatal(err)
}

log.Printf("read %d, added %d, empty lines %d", report.Read, report.Added, report.Rejected.Empty)
```

- `segments.Rejections` counts the rejected lines: `Empty`, `TooLong`, `Invalid` (an id that is not valid UTF-8 under a
  normalising segment, or has a control character) and `Column`. The reasons you can pass to `Reject` are
  `segments.ReasonEmpty`, `ReasonTooLong`, `ReasonInvalid` and `ReasonColumn`.
- An error that matches `io.EOF` is not an end of input: the call fails. End the input by returning from the iterator.

`segments.WithNormalize` says how ids are written and looked up. It must match the `normalize` setting of the relay's
segment resolver:

| Value | What it does |
|---|---|
| `segments.NormalizeNone` | The id is kept as it is. This is the default |
| `segments.NormalizeTrimLower` | The white space around the id is cut and the id is lowered. `" Ada "` is written as `ada` |

## Large lists

For a list that is too large to read into memory (a file of 100 MB of ids), use the streamed calls. Each one reads the
list once, cuts it into batches, runs up to `Concurrency` batches at once, and checks each batch in the store in one
round trip.

| Call | What it does |
|---|---|
| `CheckStream` | Says, for each batch, which ids are members and which are not. Writes nothing and takes no lock |
| `AddStream` | Checks each batch, then adds the ids that are missing |
| `RemoveStream` | Checks each batch, then removes the ids that are members |
| `SetStream` | `set` layout: makes the segment exactly the list. `keys` layout: adds the missing members only (see below) |

**`SetStream` on a `keys` layout segment does not remove anything.** It adds the members that are missing and keeps
every member that the list does not name; `Removed` is always 0 and `Report.Path` is `batched`. On a `set` layout
segment it replaces the segment exactly (`Report.Path` is `swap`). To remove members from a `keys` segment, stream the
ids to remove through `RemoveStream`:

```go
rep, err := writer.SetStream(ctx, "cats", segments.Lines(members, 0)) // adds the missing ids, removes none
if err != nil {
	return err
}

rep, err = writer.RemoveStream(ctx, "cats", segments.Lines(gone, 0)) // the ids that your control plane knows are gone
```

```go
writer, err := segments.New(store, defs,
	segments.WithBatchSize(1000), // ids in one batch, default 1000
	segments.WithConcurrency(4),  // batches at once, default 4 (1 on DynamoDB), 1 runs them one after the other
)

f, err := os.Open("members.txt") // one id on each line
if err != nil {
	return err
}
defer f.Close()

rep, err := writer.AddStream(ctx, "vip", segments.Lines(f, 0),
	segments.WithOnBatch(func(res segments.BatchResult) {
		log.Printf("batch %d: %d ids, %d missing, %d present, %d added in %s",
			res.Index, res.Size, res.Missing, res.Present, res.Added, res.Duration)
	}))
if rep != nil { // nil when the call was refused before it touched the store
	fmt.Println(rep.Batches, rep.Added, rep.Unchanged, rep.Failed) // the totals so far, also after an error
}
if err != nil {
	return err // run the same call again: every batch is safe to repeat
}
```

- With `WithDryRun()` every call does its checks and writes nothing: no member, no key, no version bump, no lock. Its
  report has the counts that the real call then reports (`DryRun` is true). Which fields are filled:

| Call | `Present` | `Missing` | `Added` | `Removed` | `Unchanged` |
|---|---|---|---|---|---|
| `CheckStream` | ids that are members | ids that are not | = `Missing` (what an add would add) | = `Present` (what a remove would remove) | = `Present` |
| `AddStream`, dry or real | ids that are members | ids that are not | ids added (dry: = `Missing`) | 0 | = `Present` |
| `RemoveStream`, dry or real | ids that are members | ids that are not | 0 | ids removed (dry: = `Present`) | = `Missing` |
| `SetStream`, `set` layout, dry or real | ids already in the segment | ids not in it | = `Missing` | the old count less `Present` | = `Present` |
| `SetStream`, `keys` layout (`Path` `batched`: add only) | as `AddStream` | | | 0 (nothing is removed) | |

- An id named twice in one batch counts once (the repeat is in `Duplicates`). Named in two batches, it is checked in
  each:
  - `Added` and `Removed` of a real add or remove come from the store's reply, so they count each change once.
  - `Present`, `Missing` and `Unchanged` are what the checks found. With `Concurrency` above 1, or another writer,
    the second batch may check before the first has written, so the id is `Missing` in both while `Added` is 1.
  - A dry run writes nothing, so it counts the id as missing in both batches.
- Per batch you get a `BatchResult`: its index, size, `Present`, `Missing`, `Added` and `Removed` counts, the ids that
  were present and missing (at most one batch of ids, which the SDK does not keep), its duration and its error. Results arrive out of order
  when `Concurrency` is above 1 (a batch is numbered as a worker starts it),
  and your function is never called by two batches at once.
- The return value is the totals (`Batches`, `Present`, `Missing`, `Added`, `Removed`, `Failed`) and the first error.
  `CheckStream` reports `Added` as what `AddStream` would add.
- Memory: at most `BatchSize` times (`Concurrency` + 1) ids. (DynamoDB replaces a `set` layout segment in one item, so
  the whole list is held for that call and the size limit of an item applies.) `segments.Lines` trims each line, skips blank lines and
  takes CRLF; a line over its bound (64 KiB by default) ends the input with `ErrLineTooLong`.
- `SetStream` on a `set` layout segment loads the list into a fresh key of the run and swaps it in at once, so a reader
  sees the old list or the new one. A run that fails before the swap leaves the segment as it was. If only the
  announcement after the swap fails, the error matches `ErrNotAnnounced`: call `Bump`. It holds the lock for the run, runs one
  batch after the other and gives no per-batch result.
  - The swap moves the old set aside (it expires on its own) and puts the new one in its place in one step, then frees
    the old one with `UNLINK`: a large set does not stall the server.
  - The report has `Added`, `Removed` and `Unchanged`, read from the live key while the list loads. They are exact
    for one writer and no id repeated in two batches. An id that two batches name counts in each: a new one adds to
    `Added` twice (so `Added` can be more than the members that the swap creates), a present one adds to `Unchanged`
    twice (so `Removed` can be too low). Another writer also makes them approximate.
  - A list that changes nothing announces nothing.
- `SetStream` on a `keys` layout segment is `AddStream`: it adds what is missing and does not remove the members that the
  list does not name. Remove those with `RemoveStream`.
- No lock is held while `CheckStream`, `AddStream` and `RemoveStream` run their batches. Two writers on one segment at
  the same time interleave, and each member ends as the last of them left it; run the call again to converge. The lock is
  taken for a moment at the start (the pending mark) and at the end (the announcement): a `snapshot` segment is announced
  once, at the end, and only when something changed; a `lookup` segment is not.
- A failed batch stops new batches, lets the running ones finish and returns the error with the totals so far. Every
  batch is safe to repeat, so run the same call again. An id named twice in one batch is checked once; in two batches,
  twice.
- DynamoDB cannot write without a lock: `AddStream` and `RemoveStream` return `store.ErrNoUnlockedWrite` there (use
  `AddFrom` and `RemoveFrom`), and `CheckStream` works.
- A panic in your `WithOnBatch` function ends the call with an error that matches `ErrPartial` after writes and
  `panicguard.ErrPanic` (the process lives on); no new batch starts.

## What a call returns

Every call returns a `*segments.Report` of counts, never of ids. A call that is refused before it touches the store (an
unknown segment, a bad option, `ErrApplied`) returns a nil `Report`: test the error first. Every other call returns the
report with its error, holding what was done until then (after `ErrPartial`, the counts that were confirmed).

| Field | Meaning |
|---|---|
| `Read`, `Accepted`, `Added`, `Removed`, `Unchanged`, `Duplicates` | Counts of the input and of the change |
| `Rejected` | The lines that were not an id, by reason (see above) |
| `Kept` | Stored members left untouched by `Set`, `SetFrom`, or `Apply` (`Kept.TooLong` for members longer than `WithMaxIDBytes`) |
| `Swapped`, `DryRun` | The set was replaced whole; nothing was written |
| `Announced` | The value written to the version key. Empty when the call wrote none |
| `MetaWritten` | The metadata version that the call wrote. Zero when it wrote none |
| `MetaSeen` | The metadata version that `Set`, `SetFrom` and `Apply` read under their lock. Zero when the segment has no record. `Add`, `Remove`, `Diff` and a dry run leave it zero |
| `MetaEpoch` | The `epoch` of the metadata record that `MetaWritten` (or `MetaSeen`) names. Empty when there is no record |

## Errors

Check them with `errors.Is`.

| Error | Meaning | What to do |
|---|---|---|
| `ErrStale` | `Apply`: the members changed since the diff. Nothing was written. A change of the metadata alone is not stale | Compute the diff again |
| `ErrApplied` | `Apply`: this diff was applied already | Compute a new diff |
| `ErrPartial` | The change was applied in part. After `Apply` the diff is stale | Call again with the same list; after `Apply`, compute a new diff |
| `ErrNoPermission` | The ACL of the store user refused a command (`NOPERM`). It also matches `ErrStore`. Not retried | Fix the ACL (the writer ACL line is on the [segment tool page](../tooling/segment.md#writer-user-acl)), then call again |
| `ErrReadOnly` | The endpoint is a replica. Nothing was written. Not retried | Point the writer at the primary |
| `ErrWriterRunning` | Another writer holds the lock | Call again when it ended |
| `ErrEmptyInput` | The list has no valid id | Pass `segments.WithAllowEmpty()` if you mean it |
| `ErrIDTooLong` | `SetStream` (`set` layout), `Remove`, `RemoveFrom`, `RemoveStream`, or `Contains` received an id longer than `WithMaxIDBytes` | Pass a positive `WithMaxIDBytes` matching the relay's `segments.resolver.maxIdBytes` |
| `ErrUnsupportedFormat` | The segment metadata specifies an unsupported format (a valid newer format version or an invalid value such as `0` or non-integer text) | Inspect with `semaphore-cli segment stat`: upgrade the writer for a valid newer format, or fix the stored `format` field if it is invalid |

The other errors (`ErrLockLost`, `ErrNotAnnounced`, `ErrMetaNotWritten` and so on) are described under [Safety](#safety).

## Test the code that calls the writer

The package `sdk/v1/segments/segmentstest` has an in-memory store, so a test needs no server:

```go
mem := segmentstest.NewMemory()

writer, err := segments.New(mem, []segments.Definition{{Name: "vip", Mode: segments.ModeSnapshot}})
if err != nil {
	t.Fatal(err)
}

// pauses between tries of a step end at once
ctx := segmentstest.WithInstantWaits(context.Background())

_, err = writer.Set(ctx, "vip", []string{"ada", "linus"})
if err != nil {
	t.Fatal(err)
}

ref := &store.Ref{Name: "vip", Key: "semaphore:segment:{vip}", Layout: store.LayoutSet} // package .../segments/store
t.Log(mem.Members(ref)) // [ada linus]
t.Log(mem.LockTTL(ref)) // 1m0s: the life the last lock asked for
```

- `Memory.Seed(ref, ids...)` puts members in without a call.
- `Memory.Wipe(ref, metaKey)` deletes the members and the metadata record, as a flush of the store does: the next write
  creates the record again, with a new `epoch`.
- `Memory.LockTTL(ref)` is the life that the last lock of the segment asked for (`segments.WithLockTTL`).
- `segmentstest.WithInstantWaits(ctx)` is the context for a call whose waits between tries end at once.

## Metadata

After each change that wrote members, the writer records it in a hash at `<keyPrefix>{<name>}:meta`
(`semaphore:segment:{vip}:meta` with the default prefix). The segment name is the hash tag, so on a cluster the
metadata is in the slot of the default key of a set.

| Field | Meaning |
|---|---|
| `version` | A counter that grows by one for each change |
| `updatedAt` | Time of the change, UTC, RFC 3339 |
| `members` | Number of members after the change. Left out when a `keys` segment of over 100,000 ids was changed by `Add` or `Remove`, because counting it would scan every key |
| `layout` | `set` or `keys` |
| `mode` | `snapshot` or `lookup` |
| `epoch` | A random id that the first write of the record sets (in the same step, so two writers that create it at once end with one) and no later write changes. A record that is lost and written again has another one. A record written before the field existed has none, and its next write sets it. The relay ignores it |
| `format` | Metadata format version (`1`). Missing means `1`. A writer refuses any segment whose format is higher or invalid (`ErrUnsupportedFormat`) |
| `normalize` | The writer's id normalization setting (`none` or `trimLower`). Hint only; the relay warns and shows it in `/info` if it differs |
| `maxIdBytes` | The writer's maximum normalized id length in bytes (default `512`, matching the relay). Hint only |
| `writer` | The SDK version string, for people only |

- A call that changes nothing does not touch it, unless the record is missing or says another count than the store
  holds (for example after a writer died): then the call records it and announces it once.
- A writer that cannot prove its lock leaves `format`, `normalize`, `maxIdBytes` and `writer` alone (while still
  refusing an unsupported `format`).
- The relay reads it in the background for every segment on Valkey and DynamoDB connections (see
  [dynamic segments](segments-dynamic.md)). That path is tested on a single node, not on Valkey Cluster.

## Safety

- A read of the members that a failover, a moved slot or a lost connection interrupts starts again, at most twice more.
  - A call that still cannot read the whole segment to plan its changes fails and writes nothing: run it again.
- On a cluster, a `keys` layout is read whole only when no slot migrates and the user may run `CLUSTER NODES`.
  - `Set`, `Diff`, `Members` and `Stat` fail otherwise.
  - `Add`, `Remove` and `Bump` succeed: the metadata (version and time) they write has no member count.
  - An `Add` or `Remove` that changes nothing, with no change left pending, succeeds and writes no metadata.
- A go-redis client of a writer needs a pool of two connections or more: a read holds one, and the lock renewal needs
  another.
  - Without `ContextTimeoutEnabled`, a member count that the writer stopped waiting for keeps one of them until the
    client's read timeout ends it (never with `ReadTimeout: -1`).
- One writer of a segment at a time. A second one fails with `ErrWriterRunning`. The lock is the one the CLI import
  uses, it lives one minute (`segments.WithLockTTL`, one second or more), and it is advisory: code that does not use
  the SDK is not stopped by it.
  - A call takes the lock once, at its start, and renews it every third of its life for as long as it runs, even
    when one step (a slow input, a long scan) blocks for longer than the life. A writer that is killed frees the
    segment after the life, one minute by default. The renewal is strict: it
    succeeds only while the lock still holds this writer's token and has not ended by the store's own reckoning. A lock
    that has ended is not taken again, not even when nobody came in between (the writer cannot tell, and what it read
    while it was away may be stale). A renewal never shortens a lock: asked for a life shorter than what is left, it
    leaves the longer one.
  - Every write of the call carries the token, and a write whose token does not hold a live lock is refused and changes
    nothing, so a writer that stalled past its life cannot overwrite what the new holder wrote (not its members, not its
    mark, not its record). How the check sits next to the write depends on the store and the layout:
    - Checked in the same step as the write, one script or one transaction:
      - On Valkey and Redis, the members of a `set` segment, and its pending mark and record when the metadata key
        shares a hash slot with the lock (the default key of a `set` segment does).
      - On Valkey and Redis, the swap of a whole `set` (the swap and its committed mark are one script).
      - On DynamoDB, the members of a `set` segment, the pending mark, the record and the version key (a transaction
        or an update on the metadata item that holds the lock).
    - Checked by a strict renewal of the lock right before the write, as a command of its own: on Valkey and Redis,
      the pending mark and the record of a `keys` segment (its metadata key `{<name>}` lies in another slot than the
      lock), of a segment with a custom `key`, and the version key (`version.key`) of every segment. A lock lost
      between the renewal and the write lets that one write through: the window is one request.
  - A store that is read-only (a replica) refuses every write: the call returns `ErrReadOnly` at once, with nothing
    written, and does not try again. On a global datastore (ElastiCache Global Datastore) the writer must point at the
    endpoint of the primary region.
  - A command that the ACL of the user refuses (`NOPERM`) returns `ErrNoPermission` (it also matches `ErrStore`), and
    the text of the error is the server's, which names the command. The call does not try again. Members may already
    be written when the refusal comes at the metadata: fix the ACL (see the writer ACL in the segment tool page), then
    call again.
  - A lock that is lost is a known loss: the call returns `ErrLockLost` (inside `ErrPartial` when members were
    already written) and writes nothing more, not even a signal. The mark that it set stays; the new holder, or a
    `Bump`, tells the relays.
  - A renewal that gets no answer is tried again at the next third of the life. A write that gets none (the network,
    a timeout, a cancelled context) leaves the call unable to prove that it still holds the lock. The call sends no more members, makes one attempt to raise the metadata version
    (so relays read again; that attempt is checked against the lock like every write and only lands if the lock is
    still this writer's), leaves its pending mark for the next writer or `Bump`, releases the lock by its token, and
    returns the original error (inside `ErrPartial` when something was written).
  - A swap of a whole `set` (`Set` with many changes) needs the lock inside the swap and never takes one that has
    ended. If the lock ended, the call stops with `ErrLockLost`, the old list and any member another writer added stay,
    and nobody is told. The lock stays with the writer after the swap until the call has recorded it.
  - Some writes cannot be checked in the step of the write: the member keys of the `keys` layout lie in other slots
    (Valkey, Redis) or other items (DynamoDB) than the lock. There the adapter renews the lock, strictly, right before
    every request it sends (on DynamoDB also before each resend of unprocessed items), and sends bounded requests (500
    keys on Valkey and Redis, 25 items on DynamoDB). A lock lost after that renewal lets through that one request and
    no more.
  - A writer that crashed holds every other writer of that segment off for up to that minute (they get `ErrWriterRunning`).
  - `semaphore-cli segment import` and `sync` take the same lock as the writer (one minute, renewed by every batch and while the input is read) and keep their staging key for `--temp-ttl` (default one hour).
  - On DynamoDB see [the lock](#dynamodb) below: clocks of the writers must agree within a few seconds.
- An empty list fails with `ErrEmptyInput`, so a bug cannot wipe a segment. Pass `segments.WithAllowEmpty()` to allow it.
- `segments.WithDryRun()` reports what would change and writes nothing: no lock, no pending mark, no metadata.
- `Set` reads the whole list before its first write: a list that breaks half way (`SetFrom` with a stream that yields an error)
  changes nothing. `AddFrom` and `RemoveFrom` write as they read, one chunk at a time (`segments.WithBatchSize` times
  `segments.WithPipeline` ids): a source that fails before the first chunk is full changes nothing, and a later failure
  returns `ErrPartial` with what was applied.
- `Add` with a list in memory is judged once, before its first write, like `Set` (see the size rule of
  [DynamoDB](#dynamodb)): a list that would not fit is refused whole. Only the streaming `AddFrom` can end in part.
  `Remove` and `RemoveFrom` cannot make a segment larger and are not judged.
- After `ErrMetaNotWritten`, call the same `Set`, `Add` or `Remove` again: it applies what is missing, takes over the
  pending mark that the failed call left, records the change and announces it, even when it finds no member to write.
  `Bump` records a change without the list (on a `lookup` segment without a version key it writes the metadata only).
  `Bump` does not apply a list.
- A read of the metadata that fails is `ErrMetaUnreadable`, not `ErrMetaNotWritten`: the call wrote nothing after the
  failed read (not the record, not the version key). A store that failed is usually transient, so call again. A record
  that is damaged (a field that cannot be read, a `version` that is not a number) also matches `ErrBadMeta`: calling
  again does not help, call `Bump`, which rewrites the record in one step and sends one signal. A metadata key that
  holds a value that is not a hash (a string, for example) is `ErrMetaKeyType`: the writer never overwrites it, writes
  nothing, and every call returns the error until you remove the key by hand. It does not match `ErrMetaNotWritten`,
  so a loop that repeats on `ErrMetaNotWritten` does not repeat it.
- `Set` and `SetFrom` put the version of the metadata that they read under their lock in `Report.MetaSeen`
  (zero when the segment has no record). A call that wrote nothing has no `MetaWritten` of its own; a caller that stores
  something about the state it looked at conditions its write on this version.
- `Bump` takes the lock of the segment like every write. If another writer holds it, it writes nothing and
  returns `ErrWriterRunning`; call again when that writer has ended.
- A call that stops half way (lost connection, cancelled context, a swap whose reply was lost) returns `ErrPartial`.
  It then tries to tell the relays (version key of a snapshot segment) and to write the metadata. Those two steps can
  fail too: the error then also matches `ErrNotAnnounced` (the relays were not told) or `ErrMetaNotWritten`. Check
  each with `errors.Is`. Call again with the same list to finish.
  - A change made in place sends the removes first and then the adds, on every store. A call that fails between the two
    (on Valkey and Redis too) has removed members and not yet added the new ones; running the same call again
    completes it, and the pending mark in the metadata shows that a change is unfinished. For an allow list this means a
    gap until the call is repeated.
- Before its first write, a changing call marks the segment as pending in the metadata hash (field `pending`). The
  successful announcement removes the mark. If the signal could not be written, or the process died after its writes,
  the next call of any writer sends it, even when that call finds nothing to change.
- A call that writes members owns its mark: it replaces a mark that it finds with one of its own, and only its own
  announcement (or a later call that announces for it) clears it. The relay's own CLI (the swap import) sets and ends such a mark for a change that it makes outside the writer; that
  protocol is not part of the SDK.

- Reports, errors and logs hold counts only, never an id.

## DynamoDB

The same writer works on the table of a [DynamoDB connection](segments-dynamic.md). You build the DynamoDB client; the
adapter takes it and builds nothing, so your credentials, region, retries and tracing are yours.

```go
package main

import (
	"context"
	"log"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
)

func main() {
	ctx := context.Background()

	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatal(err)
	}

	store, err := dynamodbstore.New(dynamodb.NewFromConfig(cfg), "<table>")
	if err != nil {
		log.Fatal(err)
	}

	writer, err := segments.New(store, []segments.Definition{
		{Name: "beta-testers", Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
		{Name: "vip", Mode: segments.ModeSnapshot},
	})
	if err != nil {
		log.Fatal(err)
	}

	_, err = writer.Set(ctx, "vip", []string{"ada", "linus"})
	if err != nil {
		log.Fatal(err)
	}

	_, err = writer.Add(ctx, "beta-testers", []string{"grace"})
	if err != nil {
		log.Fatal(err)
	}
}
```

`Set`, `Add`, `Remove` and `Bump` work as above. Each call that changes something raises the metadata version once, and
a call that changes nothing raises nothing. A relay reads the version within one metadata interval and drops its cached
answers, so there is no step on the relay side.

- The lock is per segment, so writers of different segments never wait for each other. It lasts one minute and is
  renewed while the call writes and while it reads its input.
  - The lock is advisory: it serialises the writers of a segment, and it ends by time.
  - The end of the lock is judged with the clock of the writer (DynamoDB offers no server time in a condition), so the
    clocks of the writers must agree well within the life of the lock. A writer whose clock is behind writes an end that
    the other writers see as already near or past, and so keeps the lock for less time than it thinks. A writer whose
    clock is ahead by more than the life that is left on a live lock takes that lock from its holder. The default life
    of one minute tolerates a skew of a few seconds. Valkey and Redis use the time of the server and have no skew.
  - A renewal is strict and a lock that has ended is lost even when no one took it: the call stops with `ErrLockLost`.
  - A `set` segment is written by one transaction of two items: the metadata item (updated only while the token holds a
    live lock) and the set item. The pending mark, the record and the version key are written with the same condition
    on the metadata item. The check and the write are one atomic step.
  - A `keys` segment is renewed by a conditional update before every write request (25 members, and before each
    resend of unprocessed items), and a lost lock stops the call before the next one.
  - Cost: a `set` write, a swap and a version announcement are transactions of two items, which DynamoDB bills at twice
    the write units of a plain write. A `keys` segment pays one small extra update for each 25 members.
    When the lock lives longer than the lease of the call (for example a CLI import that holds a long lock), each
    guarded DynamoDB transaction is sent twice: the first is cancelled by the never-shorten condition, and a second one
    proves the lock and writes. A `keys` renewal costs one extra update in the same case. A cancelled transaction still
    consumes write capacity. Only the tests against the in-process fake of DynamoDB cover this cost.
  - Residual window, only for the member items of a `keys` segment: a write request that was already sent when the
    lock was lost can still land, and so can one sent within the life of the lock by a writer whose clock runs
    behind. The next request finds out.
- A `set` segment is one item of the table, so it holds about 400 KB of ids. The estimate is
  `(409600 - 1024 - 13 - length of the segment name) / average id bytes`. Two examples for a segment named `vip`:
  - ids of 36 bytes (a UUID): at most 11,348 ids.
  - ids of 20 bytes: at most 20,428 ids.
- The size is judged once for a whole call, on the final list (the members now, less the removes, plus the adds), before
  the first write. A `Set` that does not fit writes nothing and fails with `dynamoproto.ErrSetTooLarge`: use
  `layout: keys`, which has one item for each member.
  - A `Set` that replaces members of a nearly full set is accepted when the final list fits.
  - `Add` with a list in memory is judged like `Set`: refused whole, nothing written, no version raised.
  - `AddFrom` cannot know its final size: it checks before each write of up to 16,000 ids, stops before the one that
    would not fit and returns `ErrSetTooLarge` inside `ErrPartial`, with what was added.
  - Ids of a `keys` segment are at most 1024 bytes (the id is the sort key of the index); a `set` segment takes up to
    1980 bytes.
- The table needs the index `members_idx` (partition key `seg`, sort key `mid`, keys only) for `keys` segments: the
  writer lists the members through it. The relay does not use it.
- What is atomic: a `Set` of a `set` segment in `snapshot` mode that changes a large share of the members replaces the
  item in one transaction (readers see the old list or the new one). Every other change of members is made in place,
  in steps of up to 16,000 ids: removes first, then adds. Each step is atomic for its item, the call is not.

The writer needs these actions on the table, and `dynamodb:Query` on the index too (`dynamodbstore.RequiredActions()` lists
them):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:BatchGetItem",
        "dynamodb:Query",
        "dynamodb:UpdateItem",
        "dynamodb:PutItem",
        "dynamodb:DeleteItem",
        "dynamodb:BatchWriteItem",
        "dynamodb:TransactWriteItems"
      ],
      "Resource": [
        "arn:aws:dynamodb:<region>:<account>:table/<table>",
        "arn:aws:dynamodb:<region>:<account>:table/<table>/index/members_idx"
      ]
    }
  ]
}
```

A call that is refused before its first write, a dry run and a call with nothing to change leave the table as it was:
the lock is a pair of attributes in the metadata item, and the release deletes the item when nothing else is in it.

Checked against an emulator, and against a fake table. Not checked against the AWS service. In particular the 400 KB
check is an estimate of ours, and the wording of the error that the service returns for an item that is too large is not
confirmed: if the service words it differently, a call that fills the item between the check and the write fails with a
plain error instead of `ErrSetTooLarge`.

## Memory

`Set` keeps every distinct id of the store and of your list once, in one map. Plan on the size of the ids plus a few
dozen bytes for each. `Add` and `Remove` keep one batch of ids at a time.

Commands go out in batches of 1000 ids (`segments.WithBatchSize`), 16 batches in one round trip
(`segments.WithPipeline`).

## Tracing

The adapter uses the client you give it. Instrument that client (`valkeyotel` for Valkey, `redisotel` for Redis) and
every command is a client span.

## What was checked

- Against a real Valkey and a real Valkey cluster (container tests): the store contract for both layouts, and a relay
  resolver and provider reading what the writer wrote. A lookup change and a snapshot change are seen within one
  metadata interval (5 s); a hand edit needs the version raised, or waits for the cache time.
- Streamed calls: against the in-memory store; the unlocked write against the store contract of Valkey, a Valkey cluster and Redis; 50,000 members through the streamed calls, both layouts, against a real Valkey node.
- Against an in-memory store and a stub server that speaks the Valkey protocol: failure cases such as a lost lock and a cancelled context.
- Against a real Redis node (container tests): the same store contract, through go-redis. A Redis cluster and a
  Redis sentinel set are not tested.
- The `semaphore-cli segment` commands: against a real Valkey and a real Redis node for the keys layout import, the
  diff on both layouts, the dry run, `add`, `remove` and `bump`; an S3 source only against a fake bucket.

Next: [dynamic segments](segments-dynamic.md), [segment CLI](../tooling/segment.md).
