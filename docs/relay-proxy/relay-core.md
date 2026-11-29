# Relay core

The core of the relay turns a [bootstrap file, version 2](bootstrap-config.md) into a running flag runtime. This page
says what runs, what a reload changes, and how the relay stops.

## What runs

- **Connections**: one client per AWS connection, with secrets resolved from the environment or files.
- **Control plane store**: S3, a directory or another store by the type of `controlPlane.connection`. A manifest can
  list objects of any connection of the file.
- **State directory**: opened if `controlPlane.stateDir` is set. A directory that cannot be used (a file, a
  world-writable directory, locked by another process) never stops the relay: it runs without one and the status says
  why.
- **Manifest reader**: polls the manifest with conditional requests and fetches only the objects that changed.
- **Exporters and notifiers**: the pipelines of the `exporters` and `notifiers` sections.

The relay serves an empty runtime until the first manifest is applied. A start error names the setting at fault, for
example `connections.control.path`, and never holds a credential.

## Reload in place

- A new manifest or changed object goes live after one poll, without a restart. Only the flag sets that use a changed
  object are rebuilt. Added and removed flag sets take effect the same way, and the keys of a removed flag set are
  unknown from that generation.
- `SIGHUP` reads the bootstrap file again. Only the admin keys apply live. Every other change is kept out and named in
  the `pendingRestart` list of the status (never its values).
- If the store is unreachable the relay keeps serving the last runtime, and the status shows the failed poll.

### Measured

- A reload that leaves the control plane unchanged reads no object. The bootstrap reload makes no request. A refresh
  (`POST /admin/v1/retriever/refresh`) and a scheduled poll make one conditional `GET` of the manifest, answered 304.
- While a reader still holds the old runtime, a swap needs about 1.5 times the live heap of one generation.
- Evaluation latency is the same during and outside a reload: a test sends 1000 requests per second while a reload runs
  every 200 ms and fails on any failed request.

## Shut down

On `SIGTERM` the relay stops in order: the reader and the engine stop, the state directory writes the last snapshot, and
the exporters and notifiers drain until the shutdown deadline. See
[Shutdown in Kubernetes](probes.md#shutdown-in-kubernetes).

## HTTP API

The relay serves OFREP single and bulk evaluation, the legacy `/v1/feature/{flag}/eval` and `/v1/allflags`, flag
configuration and change, the manifest, the event collector, the SSE and websocket streams, `/health`, `/info`,
`/livez`, `/readyz` and `/startupz`. See [endpoints](endpoints.md) and [probes](probes.md).

- Every request needs a key. A flag set key routes to its flag set.
- An admin key answers `403` on the OFREP endpoints and `400` on the others.
- A key that is both an admin key and a flag set key is neither: it answers `401` and the flag set reports
  `admin-key-collision`.
- An unknown key or the key of a removed flag set answers `401`. A refusal is cheap and bounded, see
  [wrong keys and floods](security.md#wrong-keys-and-floods).
- A flag set that is known but never loaded answers `FLAG_NOT_FOUND` to a single evaluation and `200` with no flag to a
  bulk evaluation.
- When the event queue of the exporters is full, the collector answers `200` with the number of events it accepted in
  `ingestedContentCount`.
- `/admin/v1/retriever/refresh` (admin key) polls the control plane now. It answers when the engine has decided the
  generation the poll found: `applied` says that the relay serves it, `rejection` gives the code when the engine
  refused it and kept the last known good.
- Tracking events (`kind: tracking`) reach no exporter: they are accepted and dropped.
