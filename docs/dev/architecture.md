# Architecture: core, ports and adapters

Semaphore is built as a hexagon. The **core** holds what the product does and knows no store, cloud or database. It
talks to the outside only through **ports**, interfaces that it owns. An **adapter** is one implementation of a port,
in a package of its own, on top of one client library. The **application** layer (`cmd/...`) is the only place that
picks an adapter and gives it to the core.

```mermaid
flowchart TB
    subgraph app["app: cmd/... (wires the core to the adapters)"]
        direction LR
        wiring["relay proxy, CLI, builders"]
    end
    subgraph adapters["adapters: one package each, never import each other"]
        direction LR
        retrievers["retriever/*"]
        exporters["exporter/*, notifier/*"]
        stores["object stores, segment providers,\nsegmentadmin/redisadmin, valkeyadmin,\nsegmentstore/redisdial, valkeydial"]
    end
    subgraph core["core (no client library)"]
        direction LR
        engine["engine, cache, flag state, flag data,\nservices, segmentadmin.Store,\nsegmentstore (connections, Kind port)"]
    end
    subgraph ports["ports: interfaces the core owns"]
        direction LR
        portlist["retriever, exporter, notifier,\nflagsource, objectstore"]
    end
    domain["domain: flag model, evaluation, rules, segments"]
    pkgs["pkgs: shared helpers that know nothing of the application"]
    sdk[("client libraries: AWS, Google, Azure,\ngo-redis, valkey-go, Kafka, pgx, MongoDB")]

    app -->|imports| adapters
    adapters -->|imports| core
    core -->|imports| ports
    ports -->|imports| domain
    domain -->|imports| pkgs
    adapters -->|only adapters and app| sdk
```

An arrow means "may import", and a layer may also import every layer further in (an adapter may import a port and the
domain; the `support` layer of shared helpers sits between ports and core). Nothing imports against an arrow.

## Layers

| Layer | In one sentence |
|---|---|
| `pkgs` | Small shared helpers (context waits, jitter, HTTP clients, URL redaction) that know nothing of the application. |
| `domain` | The flag model, the evaluation, the rules engine, the segment model and the `flagspec` documents. |
| `ports` | The interfaces the core owns: `retriever`, `exporter`, `notifier`, the change source `flagsource`, the object store. |
| `core` | What the engine and the relay do with the domain and the ports: cache, flag state, flag data, services, the segment admin package `segmentadmin`, `internal/relay/segmentstore` (the connections of the segment stores and the `Kind` port), and `internal/relay/segmentruntime` (the dynamic segments of the runtime: bindings, views, version poll; `flagruntime` imports it, never the reverse). |
| `support` | Helpers that several adapters share and that name no adapter. |
| `adapters` | One implementation of a port on one client library or protocol, one package each. |
| `app` | The binaries and the builders that choose an adapter for a connection. |
| `testsupport` | Doubles, conformance suites and tools that run the whole system. |

## The rules

Review enforces these. Fix the code, do not make an exception.

1. **Import direction.** A package imports only the layers inside its own, and adapters never import each other. A
   package belongs to one layer.
2. **No capability discovery by type assertion.** An optional behaviour of a port is a method of the port, never found
   with `x.(interface{ ... })`. A wrapper forwards every method. See [Ports and capabilities](ports-and-capabilities.md).
3. **No client library in the core.** `domain`, `ports` and `core` never import a cloud, database or queue SDK
   Only an adapter does.
4. **JSON through `pkgs/jsonkit`.** No file imports `encoding/json` (v1), and every `encoding/json/v2` call passes a
   `jsonkit` option set (`Wire`, `Lenient` or `Strict`).
5. **Scheduled loops and bounded reads.** A loop on a schedule is `pkgs/poller`, and an untrusted stream is read with
   `pkgs/boundedio`.
6. **Instrumented clients.** Every outgoing client is built in its seam, with the OpenTelemetry providers
   See [Telemetry](telemetry.md).

The linter enforces what it can say: `depguard` holds rule 1 for the core (domain and ports list what they may import, the core names no adapter and no app; adapters never importing each other is checked in review), rule 3 (no client library, `pkgs/awsnotmodified`, `pkgs/googlecreds` or `pkgs/mongoclient` in the
core, no AWS SDK in `internal/eventaccel`), rule 4 (`encoding/json` v1) and "`pkgs/` imports nothing of the application" (non-test files); `forbidigo` bans
`io.ReadAll` and `otel.GetTracerProvider`/`otel.Tracer` (non-test code), `time.NewTicker`/`time.Tick`, the `net/http` default client, transport and `Get`/`Post`, and `sync.Pool`. An exception is
a `//nolint:depguard // reason` or `//nolint:forbidigo // reason` at the site. The other rules (adapters never import each other,
capability discovery, wrappers, the logger parameter, the JSON option set) are checked in review.

## Where a new adapter goes

1. Make one package for it below its port (`exporter/fooexporter`, `retriever/barretriever`), or next to the core
   interface it implements (`modules/core/segment/segmentadmin/fooadmin`). It imports the port, the domain and `pkgs/`,
   never a sibling adapter.
2. Share nothing with a sibling by importing it. Move shared code to the port package when it names no client library,
   to a `support` package, or to `pkgs/` when it has no application type in its signature.
3. Run the conformance suite of the port if it has one.
4. Wire it in the builder of the binary (`internal/relay/events`, `internal/relay/bootstrap`, `cmd/cli/segment`). The
   core never names it.
5. Run `go test ./...`.

Two kinds of adapter have their own steps: a flag store is in [The change source](change-source.md#the-object-store-port-and-its-stores),
and a segment store kind is in [Segment stores: internals](segment-stores.md#adding-a-segment-store-kind).

## Shutdown

The signal context runs the relay; `Shutdown` runs on a new context that the signal does not cancel (the second
signal does, and that is the hard stop). The order is the one of the owner: readiness off and the drain delay (new
traffic drains), the streams and the HTTP servers under the timeout; then the exporters drain, each in a window of its
own (`drainTimeout`, from the end of the servers, not taken from the timeout), and are stopped only when it has passed;
then the rest (loops, notifiers, stores) and last OpenTelemetry with its own bound. Every stop method that can wait
takes `ctx` as its first parameter (`Stop(ctx)`, `Shutdown(ctx)`, `Close(ctx)`) and returns an error that wraps the
cause of ctx and says what it abandoned. A component that starts goroutines
keeps them in a `ctxwait.Group` and joins them with `Wait(ctx)`: the join never waits for ever, and a wait that gives
up starts no goroutine of its own. `exporter.Manager.Stop(ctx)` cancels the `Export` call in progress at the
deadline and returns a `*exporter.StopError` with the number of events it did not send.

## More

- [The change source and the flag data](change-source.md): events, claim rules, dates, the object store port.
- [Ports and capabilities](ports-and-capabilities.md): optional behaviour belongs to the port.
- [Telemetry](telemetry.md): instrumented clients and the export.
- [Relay internals](relay-internals.md): the WebSocket broadcast and other details.
- [Shutdown (user page)](../relay-proxy/bootstrap-config.md#shutdown): the settings and the order, for operators.
