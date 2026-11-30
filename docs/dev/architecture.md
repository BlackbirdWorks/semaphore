# Ports and capabilities

How the code is split into ports and implementations, and how an optional behaviour of a port is stated. The first
part is the change source port of the relay (issue #263); the rest is the rule of the issue #226.

## The change source and the flag data

The relay has one way to learn what to serve: a **change source** finds changes in the stores, and the **flag data**
reacts to them. Nothing is published to the relay.

```text
store (S3, directory) --> change source --events on a channel--> flag data --> engine
  knows the store           polling             plain data         knows the meaning
```

- Package `cmd/relayproxy/flagsource` is the contract: the port `Source` and the event types.
- Package `cmd/relayproxy/flagsource/polling` is the one source today. It knows the store.
- Package `cmd/relayproxy/flagdata` is the consumer. It knows nothing about stores.

### The port

`flagsource.Source` has four methods, and every capability is one of them (no type assertion):

- `Run(ctx, out)`: send events on the channel, in order for each object, until the context ends. It blocks when the
  channel is full and never drops an event.
- `Refresh(ctx)`: look for changes now and return when that pass has ended (the admin refresh call uses it).
- `Nudge()`: ask for a look now, never blocking; false when the source is waiting after failed passes.
- `Stats()`: what the source did, for `/info` and the metrics.

### The events

An event is plain data with four kinds:

- `Set`: a flag set file as it is now, with the bytes of every flag file and segments file it names and a version
  marker for each object.
- `Gone`: the flag set file does not exist any more.
- `Unreadable`: the file, or a file it names, cannot be read or resolved. It has a closed reason (`not-found`,
  `too-large`, `empty`, `unstable`, `refused`, `unavailable`, `unresolved`) and bounded detail text.
- `Pass`: the source has seen every flag set file it lists. Objects that are not listed in it are gone.

Rules of the contract:

- Delivery is at least once, so an event is idempotent: the marker tells a repeat.
- An event never holds an API key in a message or the text of a file in its detail.
- The consumer never reads a store: the bytes are in the event.

### What is on each side

| Polling source (adapter) | Flag data (consumer) |
|---|---|
| Listing with a continuation token, resume after a rate limit | Validates flag set files, flag files and segments files |
| Version markers, conditional reads, read twice for a local file | Claim rules and the grace period |
| The caps: file size, entries, prefix entries, objects | Last good version of each flag set file |
| The request limit of a connection, one client for each | Coalesces a pass into the next generation |
| Backoff after a failed pass and for a missing flag file | Readiness after the first full pass, `Seed` from the cache directory |

A failed pass sends no event; objects that it did read are kept, so the next pass does not read them again. An
unchanged object is not sent again.

### Swap the source

A source that is told about changes (a queue, a notification service) implements the same four methods and sends the
same events. The consumer, the claim rules and the engine do not change. The consumer tests run against a fake source
with no store, and that fake is the proof.

### The claim rules in brief

One consumer goroutine owns the state, so there is no lock on the claims.

- A flag set name, an API key and a public flag key belong to the file that held it in the served state. A second file
  that claims it is invalid; nothing is merged and the order of the object keys never decides.
- At a start with two claimants and no holder, neither gets it.
- A claim that its holder releases is held for `flagSets.claimGrace` (in memory only) before a file that already
  existed may take it.
- A move: the holder is gone in a finished pass and exactly one file first seen in that same pass claims the name, so it
  takes it at once.

## Ports and capabilities

## The rule

A port is an interface that the core or the application layer owns: the object store, the retriever, the exporter,
the event store, the segment provider, the websocket connection. An implementation of a port may have behaviour that
others do not: releasing a client, closing idle connections, counting dropped events.

- The behaviour is part of the port, as an explicit method. The compiler then checks every implementation.
- Non-test code never finds a behaviour of a port with a type assertion (`store.(io.Closer)`,
  `x.(interface{ CloseIdleConnections() })`).
- Why: a wrapper that forgets the behaviour hides it without an error, and an implementation that forgets it passes the build.

## Adding a capability to a port

Pick the form that reads best for the port.

- A method on the port, with an embeddable no-op default, when most implementations have the behaviour or when a
  caller must always be able to call it.
  - Example: `manifestreader.ObjectStore` has `Close() error` and `CloseIdleConnections()`. A store that has nothing to
    release embeds `manifestreader.NoLifecycle`; one that has something defines the method, which wins over the embedded one.
- A small struct returned by the constructor, or by a method of the port (`Capabilities()`), with the capabilities
  as fields (nil when absent), when the capability is rare, or when the code that uses it must know whether the
  implementation has it (an absent check is not the same as a check that does nothing).
  - Example: `segment.Provider` has `Capabilities() segment.Capabilities`; a provider with none embeds
    `segment.NoCapabilities`. `service.FlagSet`, `service.FlagSetResolver` and `service.Monitoring` do the same.
- A dispatch on the generation of a contract that user code implements (the three `Init` signatures of a retriever,
  the three generations of an exporter) is made in one place (`retriever.Adapt`) and is in the kept list. So are the
  two optional capabilities of the one-method retriever port (`CommonInitializableRetriever`, `FormatHinter`): user
  code implements the port, so it cannot gain a method or a capabilities struct.
- Add `var _ Port = (*Impl)(nil)` next to every implementation.
- No reflection and no `any` to look for the capability.

## Wrappers forward every capability

A wrapper (metrics, logging, caching, retry, counting, redaction) implements the whole port and forwards each method
to the value it wraps. It never embeds the no-op default: when a method is added to the port, the build of a wrapper
that forgot it fails.

```go
func (w *loggingStore) Close() error { return w.inner.Close() }
func (w *loggingStore) CloseIdleConnections() { w.inner.CloseIdleConnections() }
```

One exception: a wrapper that does not own the store it wraps embeds `NoLifecycle` and says so in its comment.
a wrapper around the store of a connection that the relay core releases once (`ReleaseStores`) is the case: forwarding
`Close` there would close a store twice.

An owner that stops using several stores calls `manifestreader.ReleaseStores`: the idle connections of every store, then
the client of every store, each once, in the given order.

## The check

`internal/archtest` type-checks the non-test, non-generated Go files of the module (several builds, see the limits
below) and runs as a Go test (`go test ./internal/archtest`, part of `go test ./...`). It fails for:

- An inline interface assertion or type switch case: `x.(interface{ Close() error })`.
- An assertion or type switch case to an interface on a value whose static type is an interface of this module (a
  port): `store.(io.Closer)`.
  - Also through a conversion to `any` or `interface{}`, with or without parentheses: `any(store).(io.Closer)`.
  - Also through a type parameter that a port constrains (`func f[P Port](p P) { any(p).(io.Closer) }`), and an
    assertion of a port to a type parameter (`any(store).(T)`).

The allow-list is data in `internal/archtest/repo_test.go`: file, function, asserted type, group, reason. It holds
only the group `kept`: a standard-library or third-party contract (for example `Unwrap() []error` of joined errors, or
the go-redis client types), or a dispatch on the generations of a contract. Say which in the reason. An entry that
matches no assertion fails the test, so remove the entry with the assertion.
- An assertion that is not listed fails with the file, the line and what to do. Do not add an entry to hide a
  capability of a port: add the method to the port.
- An entry allows `Count` assertions of its type in its function (default 1). The count is exact, in both directions:
  - More sites than the count: the extra site fails, so a function cannot gain a second assertion unnoticed.
  - Fewer sites than the count: the entry fails ("too high"), so lower the count or remove the entry.

Assertions to a concrete type (`err.(*FetchError)`), and from `any` or from a standard-library interface to a
standard-library interface (`http.ResponseWriter` to `http.Flusher`), are not flagged.

### Limits of the check

- A port handed to a helper that takes `any` and asserts there is not found: `func helper(v any) bool { _, ok :=
  v.(io.Closer); ... }` called as `helper(port)`. The helper alone is an assertion from `any` to a standard-library
  interface, which the rule leaves out. Review rejects it.
- The default build (`docker` and `bench` tags, the machine's operating system, no cgo) is type-checked in full, from
  source: every package of the listing is parsed and checked in this process, the packages of the module with their
  function bodies and all others without (nothing is compiled, so the cost does not depend on the build cache).
- A file that the default build does not see is only parsed, never type-checked. These builds are listed, one `go list`
  each: `GOOS=windows` with `docker,bench`, `GOOS=js GOARCH=wasm`, no tags, `race`, `race,docker,bench` and `pgo`.
  - Such a file is flagged for an assertion to an inline interface, and for an assertion to a name that is an
    interface declared in the module (in the same package, or in a module package that the file imports).
  - The value that is asserted is not looked at. An assertion of a port to a standard-library or third-party interface
    (`port.(io.Closer)`) in such a file is not found; neither is one through a type alias or a dot import.
  - Review is the guard for those files. Keep platform and tag files small and free of assertions.
  - A file for another operating system or tag, or a combination of tags that none of these builds, is not checked.
- A site that several scans see is reported once, by its position.
- A wrapper that embeds `NoLifecycle` (or another no-op default) instead of forwarding passes the check: it finds
  assertions, not missing forwards. Review is the guard; the one allowed case is above.
- The allow-list names a type by package name and type name (`capabilities.Cap`). Two interfaces with the same package
  name and type name asserted in one function of one file cannot be told apart. This needs a contrived layout.
- A file with `import "C"` is not listed with `CGO_ENABLED=0` and so is not scanned. The module has none; keep it so.
- Version dispatch is a kept exception: the type switch of `dataExporterImpl.sendEvents` on the union type
  `CommonExporter` chooses between three generations of the exporter contract. It is not an optional capability, and
  has an allow-list entry with that reason.
- Type switches and assertions in test files are not checked: tests may use them.
