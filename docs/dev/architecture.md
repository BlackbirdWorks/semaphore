# Ports and capabilities

How the code is split into ports and implementations, and how an optional behaviour of a port is stated. This page is
the start of the architecture notes of the issue #226 and grows with its later steps.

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
- A small struct returned by the constructor, with the port value and its hooks, when the capability is rare.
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

An owner that stops using several stores calls `manifestreader.ReleaseStores`: the idle connections of every store, then
the client of every store, each once, in the given order.

## The check

`internal/archtest` type-checks the non-test, non-generated Go files of the module and runs as a Go test
(`go test ./internal/archtest`, part of `go test ./...`). It fails for:

- An inline interface assertion or type switch case: `x.(interface{ Close() error })`.
- An assertion or type switch case to an interface on a value whose static type is an interface of this module (a
  port): `store.(io.Closer)`.

The allow-list is data in `internal/archtest/repo_test.go`: file, function, asserted type, group, reason.

- Group `kept`: a standard-library or third-party contract requires it (for example `Unwrap() []error` of joined
  errors). Say which contract in the reason.
- Group `to remove in the next pull request`: optional behaviour of a port that still gets its method. The list only
  shrinks: an entry that matches no assertion fails the test, so remove the entry with the assertion.
- An assertion that is not listed fails with the file, the line and what to do. Do not add an entry to hide a
  capability of a port: add the method to the port.

Assertions to a concrete type (`err.(*FetchError)`), and from `any` or from a standard-library interface to a
standard-library interface (`http.ResponseWriter` to `http.Flusher`), are not flagged.
