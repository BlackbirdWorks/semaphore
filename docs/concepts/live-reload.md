# Live reload

The relay changes what it serves while it runs: no restart and no failed in-flight request. When the control plane
publishes a new [generation](control-plane-polling.md), the relay validates it, builds the new flag sets off to the
side, and switches to them in one step. A request sees the old flags or the new ones, never a mix.

A generation that fails validation is rejected whole and the relay keeps serving the last good one. It reports the
reason in the status (`/info`) and in the logs.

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

## What needs a restart

Admin keys and flag sets apply live. Every other setting of the bootstrap file needs a restart and is listed by name in
`pendingRestart` of the status until then, for example:

- `server.listeners`, `server.unixSocketPath` and `server.shutdown`
- the control plane connection, state directory and manifest settings
- `connections`, `exporters`, `notifiers`, `observability` and the bootstrap `version`

The reload column of the [schema reference](../reference/schema.md) says which keys are `live` or `restart`.

## Flag file limits

- JSON integers above 2^53 are read as floats and rounded (`9007199254740993` becomes `9007199254740992`). Publish
  such flags as YAML, which keeps them exact.
- A YAML double-quoted string with a `😀` surrogate pair escape is rejected: write the character itself, or
  use JSON.
- The relay does not reject repeated names in a JSON flags file: the later flag or variation replaces the earlier one.
  `semaphore-cli publish` rejects repeated names in JSON and YAML flags files before it uploads them.
- An empty file is an error in JSON, and no flag in YAML and TOML.

## Secrets

API keys are plain strings in the published flag-set documents. They are never written to logs, errors or the status.
