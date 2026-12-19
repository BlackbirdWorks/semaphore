# Relay core

The core of the relay turns a [bootstrap file](bootstrap-config.md) into a running flag runtime. This page
says what runs, what a reload changes, and how the relay stops.

## What runs

- **Connections**: one client per AWS connection, with secrets resolved from the environment or files.
- **Flag set sources**: S3 buckets or directories named in `flagSets.sources`. A flag set file can name flag files of any
  connection of the bootstrap file.
- **Cache directory**: opened if `cacheDir` is set. A directory that cannot be used (a file, a
  world-writable directory, locked by another process) never stops the relay: it runs without one and the status says
  why.
- **Polling**: looks at the sources with conditional requests and fetches only the objects that changed. See [how the relay picks up changes](../concepts/picking-up-changes.md).
- **Exporters and notifiers**: the pipelines of the `exporters` and `notifiers` sections.

The relay serves an empty runtime until the first look at the flag set files has ended. A start error names the setting at fault, for
example `connections.control.path`, and never holds a credential.

## Reload in place

- A changed flag set file or flag file goes live after one poll, without a restart. Only the flag sets that use a changed
  object are rebuilt. Added and removed flag sets take effect the same way, and the keys of a removed flag set are
  unknown from that generation.
- `SIGHUP` reads the bootstrap file again. Only the admin keys and `flagSets.sources` apply live. Every other change is kept out and named in
  the `pendingRestart` list of the status (never its values).
- If the store is unreachable the relay keeps serving the last runtime, and the status shows the failed look.

### Limits

- While a reader still holds the old runtime, a swap needs about 1.5 times the live heap of one generation.
- A reload that leaves the sources unchanged reads no object. The bootstrap reload makes no request. A refresh
  (`POST /admin/v1/retriever/refresh` on the `ops` listener) and a scheduled poll list the sources and read only the objects that changed.

## Shut down

On `SIGTERM` the relay stops in order: the polling and the engine stop, the cache directory writes the last snapshot, and
the exporters and notifiers drain until the shutdown deadline. See
[Shutdown in Kubernetes](probes.md#shutdown-in-kubernetes).

## HTTP API

The `api` listener serves OFREP single and bulk evaluation, the legacy `/v1/feature/{flag}/eval` and `/v1/allflags`, flag
configuration and change, the event collector, and the SSE and websocket streams. The `ops` listener (off unless defined)
serves the admin API, the OpenFeature manifest, `/health`, `/info`, `/metrics`, `/livez`, `/readyz` and `/startupz`.
See [endpoints](endpoints.md) and [probes](probes.md).

- Every request needs a key. A flag set key routes to its flag set.
- An admin key answers `401` on every client route, as an unknown key does. It opens the admin API only.
- A key that is both an admin key and a flag set key is neither: it answers `401` and the flag set reports
  `admin-key-collision`.
- An unknown key or the key of a removed flag set answers `401`. A refusal is cheap and bounded, see
  [wrong keys and floods](security.md#wrong-keys-and-floods).
- A flag set that is known but never loaded answers `FLAG_NOT_FOUND` to a single evaluation and `200` with no flag to a
  bulk evaluation.
- When the event queue of the exporters is full, the collector answers `200` with the number of events it accepted in
  `ingestedContentCount`.
- `/admin/v1/retriever/refresh` (admin key) looks at the flag set files now. It answers when the engine has decided the
  generation the look found: `applied` says that the relay serves it, `rejection` gives the code when the engine
  refused it and kept the last known good.
- Tracking events (`kind: tracking`) go to the exporters of `eventType: tracking`; a `feature` exporter does not get them.
  With no tracking exporter they are accepted and dropped.
