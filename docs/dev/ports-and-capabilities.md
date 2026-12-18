# Ports and capabilities

For people who add a port or an adapter. The import rules are in [Architecture](architecture.md); this page is about optional behaviour of a port and the check that keeps it in the port.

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
  - Example: `objectstore.ObjectStore` has `Close() error` and `CloseIdleConnections()`. A store that has nothing to
    release embeds `objectstore.NoLifecycle`; one that has something defines the method, which wins over the embedded one.
- A small struct returned by the constructor, or by a method of the port (`Capabilities()`), with the capabilities
  as fields (nil when absent), when the capability is rare, or when the code that uses it must know whether the
  implementation has it (an absent check is not the same as a check that does nothing).
  - Example: `segment.Provider` has `Capabilities() segment.Capabilities`; a provider with none embeds
    `segment.NoCapabilities`. `service.FlagSet`, `service.FlagSetResolver` and `service.Monitoring` do the same.
- Each port has one interface and no versions of it. The two optional capabilities of the one-method retriever port
  (the lifecycle `InitializableRetriever`, and `FormatHinter`) are looked up in one place (`retriever.Adapt`) and are
  in the kept list: user code implements the port, so it cannot gain a method or a capabilities struct.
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

One exception: a wrapper that does not own the store it wraps embeds `NoLifecycle` and says so in its comment. A wrapper around the store of a connection that the relay core releases once
(`ReleaseStores`) is the case: forwarding `Close` there would close a store twice.

An owner that stops using several stores calls `objectstore.ReleaseStores`: the idle connections of every store, then
the client of every store, each once, in the given order.

## What review rejects

- An inline interface assertion or type switch case: `x.(interface{ Close() error })`.
- An assertion or type switch case to an interface on a value whose static type is an interface of this module (a
  port): `store.(io.Closer)`, also through a conversion to `any` or through a type parameter that a port constrains.
- An assertion of a value of type `any` to an interface of this module: `store.(segment.Provider)`. A function that
  takes `any` to look for capabilities is the same defect one step earlier: pass a typed value that states them
  (`segment.StoreCapabilities`, built by the adapter).
- A wrapper that embeds `NoLifecycle` (or another no-op default) without being a non-owning wrapper as described
  above: an owning wrapper forwards every method of the port.

Not a defect: `context.Value` results, library interfaces (`http.Flusher`), concrete types (`err.(*FetchError)`),
`errors.As` targets, and a standard-library or third-party contract (for example `Unwrap() []error` of joined errors).
Keep platform and tag files small and free of assertions.
