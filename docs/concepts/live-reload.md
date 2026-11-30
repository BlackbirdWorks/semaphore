# Live reload

The relay changes what it serves while it runs: no restart and no failed in-flight request. When the control plane
publishes a new [generation](control-plane-polling.md), the relay validates it, builds the new flag sets off to the
side, and switches to them in one step. A request sees the old flags or the new ones, never a mix.

A generation that fails validation is rejected whole and the relay keeps serving the last good one. It reports the
reason in the status (`/info`) and in the logs.

## What triggers a reload

- A new manifest generation, found by the poll (see the [request budget](control-plane-polling.md#request-budget)).
- `SIGHUP`, which reads the bootstrap file again. Only `auth.adminKeys` applies in place. Every other change waits for a
  restart and is listed in `config.pendingRestart` of `/info`. The table of settings is in the
  [bootstrap file reference](../relay-proxy/bootstrap-config.md#reload-of-each-setting).

## What you can rely on

- A request sees the old state or the new one, never a mix, and a request in flight finishes on the state it started with.
- Flags, flag sets, API keys and the routing of keys change together. A key and its flag set never disagree.
- A reload that fails to build changes nothing: the running state stays.
- A round writes one `"runtime reload"` log line and sets `config.lastReload` of `/info`. An unchanged poll writes no
  log line.

## What a failure keeps

A failure keeps the last good version of its own level. Nothing above it is frozen.

| Level | Failure | What is kept |
| --- | --- | --- |
| Flag | A flag fails validation | The previous definition of that flag |
| Source object | Stale, missing or not decodable | The previous parsed flags of the object |
| Flag-set entry | Invalid entry, unresolved source | The flags the flag set had, with its keys |
| API key | Held by two flag sets | The flag set that already held it; the other is reported (the key is never printed) |

A later source wins on a duplicate flag key. A flag set whose entry is invalid and that never had a definition is
`pending`: its keys are known and it serves no flag.

## Flag-set states

| State | Meaning |
| --- | --- |
| `serving` | Every source is current and every flag is valid |
| `degraded` | It serves, but a source is stale or missing, a flag was rejected, or its entry has a problem |
| `pending` | No source was ever loaded, or the entry is invalid and never had a definition. It serves no flag |
| `withdrawn` | The publisher removed it. Its keys answer `401` and are free for another flag set |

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

## What needs a restart

Admin keys and flag sets apply live. Every other setting of the bootstrap file needs a restart and is listed by name in
`pendingRestart` of the status until then, for example:

- `server.listeners`, `server.unixSocketPath` and `server.shutdown`
- the control plane connection, state directory and manifest settings
- `connections`, `exporters`, `notifiers`, `observability` and the bootstrap `version`

The reload column of the [schema reference](../reference/schema.md) says which keys are `live` or `restart`.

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

## Limits

- JSON integers above 2^53 are read as floats and rounded (`9007199254740993` becomes `9007199254740992`). Publish
  such flags as YAML, which keeps them exact.
- A YAML double-quoted string with a `😀` surrogate pair escape is rejected: write the character itself, or
  use JSON.
- The relay does not reject repeated names in a JSON flags file: the later flag or variation replaces the earlier one.
  `semaphore-cli publish` rejects repeated names in JSON and YAML flags files before it uploads them.
- An empty file is an error in JSON, and no flag in YAML and TOML.

## Secrets

API keys are plain strings in the published flag-set documents. They are never written to logs, errors or the status.
