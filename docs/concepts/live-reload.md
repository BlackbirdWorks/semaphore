# Live reload

The relay changes what it serves while it runs: no restart and no failed in-flight request. When a flag set file or a flag file
changes in the bucket (see [how the relay picks up changes](control-plane-polling.md)), the relay validates it, builds the new flag sets off to the
side, and switches to them in one step. A request sees the old flags or the new ones, never a mix.

A generation that fails validation is rejected whole and the relay keeps serving the last good one. It reports the
reason in the status (`/info`) and in the logs.

## What triggers a reload

- A change in a flag set file, a flag file or a segments file, found by the poll (see [what a look does](control-plane-polling.md#what-a-look-does)).
- `SIGHUP`, which reads the bootstrap file again. Only `auth.adminKeys` and `flagSets.sources` apply in place. Every other change waits for a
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
| Flag file | Stale, missing or not decodable | The previous parsed flags of the file |
| Flag set file | Invalid file, unresolved flag file | The flag set as it was, with its keys |
| API key | Held by two flag set files | The flag set file that already held it; the other is reported (the key is never printed) |

A later source wins on a duplicate flag key. A flag set whose entry is invalid and that never had a definition is
`pending`: its keys are known and it serves no flag.

## Flag-set states

| State | Meaning |
| --- | --- |
| `serving` | Every source is current and every flag is valid |
| `degraded` | It serves, but a file is stale or missing, a flag was rejected, or its flag set file has a problem |
| `pending` | No file was ever loaded, or the flag set file is invalid and never had a definition. It serves no flag |
| `withdrawn` | Its flag set file was removed. Its keys answer `401` and are free for another flag set after the grace period |

## When a reload is refused

The relay keeps serving the held state and reports why.

- A flag set file that is invalid keeps its last good version. It is in `config.flagSources.invalid` with the reason,
  and `semaphore_flagsource_invalid_files` counts them (see [flag sets from your buckets](../relay-proxy/flag-sources.md#what-happens-on-an-error)).
- When the engine rejects content (`invalid-content`, `build-failed` or `vetoed`), the code is in
  `config.lastRejected.code`.
- A failed file is in `config.objects` with a `state` and a `reason` (`semaphore_object_status` counts them). A failed
  flag keeps its last valid definition and is counted in `config.objects[].kept` and `semaphore_flags_rejected`.

A flag set whose file was removed: its API keys answer `401`, and `config.withdrawn` lists its name and the generation,
never its keys. A new flag set whose files are still `pending` answers as an empty one (OFREP single evaluation `404`
with `FLAG_NOT_FOUND`, bulk evaluation `200` with no flags).

## What needs a restart

Admin keys, flag set sources and the files in the buckets apply live. Every other setting of the bootstrap file needs a restart and is listed by name in
`pendingRestart` of the status until then, for example:

- `server.listeners`, `server.unixSocketPath` and `server.shutdown`
- the cache directory and the polling settings of `flagSets`
- `connections`, `exporters`, `notifiers`, `observability` and the bootstrap `version`

The reload column of the [schema reference](../reference/schema.md) says which keys are `live` or `restart`.

## Fields of `/info`

| Field | Meaning |
|---|---|
| `config.generation` | The generation that is served |
| `config.snapshot` | A counter of swaps in this process |
| `config.flagSources` | The last look at the flag set files and the files that are invalid |
| `config.lastReload` | The last round, whatever its outcome |
| `config.lastApplied` | The last applied round |
| `config.lastRejected` | The last rejected round, until a later round is applied |
| `config.unknownFields` | Counts and paths of unknown fields per file kind, when non-zero |
| `config.staleness` | When the bucket last confirmed what the relay holds, and the age |

The free text of a failure is in the logs only, because it can quote object content.

## Limits

- JSON integers above 2^53 are read as floats and rounded (`9007199254740993` becomes `9007199254740992`). Write
  such flags as YAML, which keeps them exact.
- A YAML double-quoted string with a `😀` surrogate pair escape is rejected: write the character itself, or
  use JSON.
- The relay does not reject repeated names in a JSON flags file: the later flag or variation replaces the earlier one.
  Lint a flag file with `semaphore-cli lint` before you upload it.
- An empty file is an error in JSON, and no flag in YAML and TOML.

## Secrets

API keys are plain strings in the flag set files. They are never written to logs, errors or the status.
