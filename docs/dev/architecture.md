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

The linter enforces most of these and review the rest. Fix the code, do not make an exception.

1. **Import direction.** A package imports only the layers inside its own, and adapters never import each other (the
   linter holds this, see below). A package belongs to one layer.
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

The linter enforces what it can say (`depguard`, config in `.golangci.yml`, one named rule each):

- Rule 1, import direction. "domain imports pkgs and domain only" and "ports import pkgs, domain and ports only" list what
  they may import. "core names no adapter and no app" denies the adapter families by directory prefix and the app packages
  by name. "adapters import no other adapter and no app" (retrievers, exporters, notifiers, object stores, connection, event
  queue, state directory, polling, Kafka events), "relay HTTP side imports no adapter and no app" and one rule each for the
  Redis, Valkey and DynamoDB segment adapters keep adapters apart. "support imports pkgs, domain and ports only" holds the
  shared packages, and "non-test code imports no test support" keeps the doubles and fixtures out of product code.
  "pkgs knows nothing of the application" holds `pkgs/`.
- Rule 3, no client library: "core names no client library" (including `pkgs/awsnotmodified`, `pkgs/googlecreds`,
  `pkgs/mongoclient`) and "eventaccel names no AWS SDK". Three guards for the public SDK and the flag sources:
  "exporter names no flag source", "core names no sdk" (`modules/core/**`, non-test files, except the segment test
  support) and "dynamosegment names no redis protocol".
- Rule 4 (`encoding/json` v1) and the bans of `forbidigo`: `io.ReadAll` and `otel.GetTracerProvider`/`otel.Tracer`
  (non-test code, everywhere including `pkgs/boundedio`), `time.NewTicker`/`time.Tick`, the `net/http` default client,
  transport and `Get`/`Post`, `sync.Pool`, and `testing` Fatal/Error.

There is no `//nolint` for these rules: fix the import (move the code, or add the package to the right list as the
checklist below says). Capability discovery,
wrappers, the logger parameter and the JSON option set are checked in review.

### Closed rules and rules that need an edit

Entries are exact: `pkg$` is one package, `pkg/` is the tree below it, and a prefix with neither would also match a
package that only starts with the same letters (`internal/connectionx`). Write both where both are meant.

The adapter rules use `list-mode: lax`: a denied prefix, and the packages that may still be imported as longer allow
entries. A rule is closed when a new package is covered without an edit.

| Rule | New package | Edit needed |
|---|---|---|
| domain, ports | closed: refused until added to the allow list | add the package to the allow list |
| core names no adapter and no app | a new exporter, retriever, notifier, object store, segment store connection, segment provider, admin or writer adapter is closed (denied by its directory prefix) | a shared package that the core may import goes to the allow list; a new single adapter or app package (`internal/...`) goes to the deny list; a new core package goes to the file globs |
| adapters, relay HTTP side, segment adapters | a new exporter, retriever, notifier or object store is closed | a new shared package goes to the allow list; a new single adapter package, a fourth segment technology, or a new app package goes to the deny lists of these rules |
| support | closed: any other package of the module is denied | a new support package goes to the file globs and the allow list |
| non-test code imports no test support | needs an edit | a new test support package goes to the deny list and to the negated globs |
| core names no client library, eventaccel, the three SDK guards | needs an edit | a new core package goes to the file globs |

### Checklist: adding a package

1. A new adapter below `exporter/`, `retriever/`, `notifier/` or the object store directory: nothing to edit. If the
   adapter needs private code of its own, put it under `<adapter>/internal/...` (for example
   `exporter/fileexporter/internal/subx`): Go itself then refuses an import from any other adapter (the compiler,
   `go build` and `go vet`, reports "use of internal package ... not allowed"), and the adapter rule has to let only the
   owner through. Add one allow line to "adapters import no other adapter and no app" that names that `internal/` path,
   for example `github.com/blackbirdworks/semaphore/exporter/fileexporter/internal/subx$` (and `.../subx/` if it has
   packages below it). Do not allow a sub-package that is not below `internal/` (such as `exporter/fileexporter/subx`):
   the allow list is shared by every adapter, so that line would let `webhookexporter` import it too.
2. A new shared package of those directories (like `kvusage` or `storekit`): add it to the allow lists of "core names no
   adapter and no app", "adapters import no other adapter and no app", "relay HTTP side ...", the three segment rules and,
   if other packages may import it, to the file globs and the allow list of "support imports ...".
3. A new single adapter (`internal/connection`, `internal/statedir` style): add it to the deny lists of the core, adapter,
   HTTP and segment rules (the exact path `pkg$` and, if it has packages below it, `pkg/`), and to the file globs of
   "adapters import no other adapter and no app".
4. A new core package: add its glob to the file globs of "core names no adapter and no app" and "core names no client
   library".
5. A new domain package: add its glob to the file globs of "domain imports pkgs and domain only" and "core names no
   client library", and the package (`pkg$`, and `pkg/` if it has packages below it) to every list of a layer that may
   import it: the allow lists of the domain rule itself, of "ports import pkgs, domain and ports only" and of "support
   imports pkgs, domain and ports only". Without the consumer entries a legal use in a port or a support package is
   refused.
6. A new port package: add its glob to the file globs of "ports import pkgs, domain and ports only" and "core names no
   client library", and the package to the allow lists of that rule and of "support imports ...". Never add it to the
   domain allow list: a domain package importing a port stays refused.
7. A new support package: its glob to "support imports ..." and the package to the allow lists of the rules that let
   adapters share it (see item 2).
8. A new test support package: add it to "non-test code imports no test support".
9. A new segment technology: add a rule like the three segment rules and name its packages in the others.

### What the linter cannot say

The removed layer test put every package into a layer and failed for a package in no layer. No linter rule can say
"this package exists and has no layer": the closed rules above cover the families by directory prefix, but a new package
outside the listed directories (a new `internal/` package of the core, a new single adapter) is only caught when one of
its imports breaks a rule, or when somebody follows the checklist. Three smaller gaps: the tests of `pkgs` are not checked
(the old test read them), the Redis, Valkey and DynamoDB segment adapters are one unit per technology (the old test kept
the provider, the dial package, the admin store and the writer adapter apart where they were separate units), and the
`sdk/**` family is not checked as a support layer (its segment writer is core code, its usage side is allowed to import
the packages it needs).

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
- [Shutdown (user page)](../userguide/relay-proxy/bootstrap-config.md#shutdown): the settings and the order, for operators.
