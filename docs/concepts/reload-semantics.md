# Reload semantics

A change of the served content never needs a restart and never drops a request. How the engine works is on the
[live reload page](live-reload.md).

## What triggers a reload

- A new manifest generation, found by the poll (see the [request budget](request-budget.md)).
- `SIGHUP`, which reads the bootstrap file again. Only `auth.adminKeys` applies in place. Every other change waits for a
  restart and is listed in `config.pendingRestart` of `/info`. The table of settings is in the
  [bootstrap file reference](../relay-proxy/bootstrap-config.md#reload-of-each-setting).

## What you can rely on

- A request sees the old state or the new one, never a mix, and a request in flight finishes on the state it started with.
- Flags, flag sets, API keys and the routing of keys change together. A key and its flag set never disagree.
- A reload that fails to build changes nothing: the running state stays.
- A round writes one `"runtime reload"` log line and sets `config.lastReload` of `/info`. An unchanged poll writes no
  log line.

## When a reload is refused

The relay keeps serving the held state and reports why. The levels and what each keeps are in
[last known good](manifest-and-documents.md#last-known-good).

- The reader rejects a manifest whole when it has an unsupported `apiVersion`, a wrong `kind`, a decode or validation
  failure, another channel or a lower generation. It writes one `"manifest reader: manifest rejected, previous one kept"`
  log line with `outcome` and `reason`, records `config.reader`, and increments
  `semaphore_config_reader_rejections_total`.
- An object whose content `version` is higher than the reader supports (`unsupported-version`) does not reject the
  manifest. That object keeps its last valid content and its flag sets become `degraded`.
- When the engine rejects content (`invalid-content`, `build-failed` or `vetoed`), the code is in
  `config.lastRejected.code`.
- A failed object is in `config.objects` with a `state` and a `reason` (`semaphore_object_status` counts them). A failed
  flag keeps its last valid definition and is counted in `config.objects[].kept` and `semaphore_flags_rejected`.

A flag set that a valid generation no longer defines is removed: its API keys answer `401`, and `config.withdrawn`
lists its name and the generation, never its keys. A new flag set whose objects are still `pending` answers as an empty
one (OFREP single evaluation `404` with `FLAG_NOT_FOUND`, bulk evaluation `200` with no flags).

## Fields of `/info`

| Field | Meaning |
|---|---|
| `config.generation` | The generation that is served |
| `config.snapshot` | A counter of swaps in this process |
| `config.reader` | The last manifest outcome, closed reason and time recorded by the reader (`outcome`, `reason`, `at`) |
| `config.lastReload` | The last round, whatever its outcome |
| `config.lastApplied` | The last applied round |
| `config.lastRejected` | The last rejected round, until a later round is applied |
| `config.unknownFields` | Counts and paths of unknown fields per document kind, when non-zero |
| `config.staleness` | When the control plane last confirmed the manifest, and the age |

The free text of a failure is in the logs only, because it can quote object content.
