# Advanced usage

## Refresh on request

The relay looks at the flag set files on a schedule and applies a change after one poll, see [the core](relay-core.md). To not wait for the next poll, call `POST /admin/v1/retriever/refresh` with an admin key.

- The relay looks at once and answers `{"result", "generation", "refreshed", "changed", "applied", "appliedGeneration"}` when it serves the generation the look found (an evaluation after the answer uses it).
- A generation the engine rejects is answered with `"applied": false` and a `rejection` code, and the relay keeps the last known good.
- Calls that arrive together share one look.

## Validate a flag file

Before deploying a flag file, validate it with a `POST` request to `/admin/v1/flags/validate` on the [`ops` listener](bootstrap-config.md#server). This applies the same rules as `semaphore-cli lint` with no side effects—served flags are not modified.

Send the flag file as the request body and set `Content-Type` to select the format:

- `application/json` (default max body: 1 MiB)
- `application/yaml`, `application/x-yaml`, or `text/yaml` (default max body: 64 KiB)
- `application/toml` (default max body: 64 KiB)

The limits are set by `server.validateFlags.maxJsonBodySize`, `maxYamlBodySize` and `maxTomlBodySize` (defaults `1MiB`, `64KiB` and `64KiB`); a larger body gets a `413`. Raising the YAML or TOML limit makes parsing slower, so raise it only if you need it. An empty body, `null`, or `{}` returns `200` with `valid: true` and no flags (an empty JSON body is a syntax error and returns `400`).

```shell
curl -X 'POST' \
  'http://<your_domain>:1032/admin/v1/flags/validate' \
  -H 'Content-Type: application/yaml' \
  -H 'X-API-Key: <your_admin_api_key>' \
  --data-binary @flags.yaml
```

```json
{
  "version": "v1.0.0",
  "valid": false,
  "errors": [{ "flag": "my-flag", "message": "missing default rule" }]
}
```

### What it catches

- A file that does not parse (`400`).
- A flag the engine rejects: no variations, a missing default rule, a bad query, bad percentages, a duplicated rule name.
- A name written twice in the same object (`422`): a flag name at the top level, or a member name anywhere inside a flag (two `defaultRule`, two variations with the same name, two keys in `metadata`).

A name written twice is an error even where the relay still loads the file. For a JSON file the relay keeps the last definition, so the first one would be dropped without a sign.

```json
{
  "version": "v1.0.0",
  "valid": false,
  "errors": [{ "flag": "my-flag", "message": "duplicate name in field my-flag.defaultRule (repeated at byte offset 65)" }]
}
```

- The message names the flag, the dotted path of the field and the place of the repeat: a byte offset for JSON, a line for YAML and TOML. A repeated flag name reads `duplicate flag name, the flag is written twice`.
- JSON and TOML report the first repeat only (the reader stops there); YAML lists every repeat.
- A JSON repeat that comes after a flag with a wrongly typed field is not reported until that flag is fixed.
- A name repeated inside the value of a variation (a variation whose value is an object) is reported too: the relay keeps the last one.
- When a file repeats a name and has another parse problem, both are reported, the repeats first.
- For TOML a repeat and another error cannot be shown together: the reader stops at its first failure.
- JSON reads `defaultRule`, `defaultrule` and `default_rule` as one name, so two of them in a flag are reported, and the message names the repeat as written (`f.default_rule`). YAML and TOML compare the names as written.
- A YAML anchor with a merge key (`<<: *base`) that overrides a member is not a duplicate.
- A YAML or TOML file that repeats a name does not parse, but it still answers `422` with this message, not `400`.

| Status | Meaning                                                              |
|--------|----------------------------------------------------------------------|
| `200`  | All the flags are valid.                                             |
| `422`  | At least one flag is invalid or a name is written twice, see `errors` (sorted by flag). |
| `400`  | The body can't be parsed.                                            |
| `413`  | The body is larger than the limit of its format.                     |
| `415`  | The `Content-Type` header is missing or unsupported.                 |

The validation matches `semaphore-cli lint` and shares the same known gaps:

- `scheduledRollout` steps are checked for `segment()` terms only.
- Unknown or misspelled fields are ignored.
- Readable files with wrongly typed fields return `400` (parse error), not `422`.

Like other admin endpoints, this requires an **admin token**.

## FIPS 140-3 mode

The relay proxy can be built in **FIPS 140-3** mode for FedRAMP-authorized environments requiring FIPS 140 validated cryptography (controls **SC-13** / **SC-8**).

FIPS builds use Go's native FIPS mode (`GOFIPS140`) with the [Go Cryptographic Module](https://go.dev/doc/security/fips140), which is going through CMVP validation. A binary built with `GOFIPS140=v1.0.0` runs in FIPS mode without extra runtime configuration.

> [!NOTE]
> **Scope**
> **Inbound TLS is out of scope.** The relay proxy serves plain HTTP and expects TLS termination at the ingress or service mesh, which handles north-south FIPS-validated TLS.
>
> The FIPS build governs **outbound** cryptography: pulling flag configuration over HTTPS, webhook notifiers, and OTLP export.

### Building from source

```shell
task build-relayproxy-fips
```

This produces `out/bin/semaphore-fips`, built with `GOFIPS140=v1.0.0`.

### Verifying FIPS mode

**At build level** — confirm the binary was compiled against the Go Cryptographic Module:

```shell
go version -m ./out/bin/semaphore-fips | grep GOFIPS140
# build	GOFIPS140=v1.0.0-<commit>
```

The Go toolchain appends the module's commit hash (e.g. `v1.0.0-c2097c7c`), so the
presence of a `GOFIPS140` build setting is what confirms the FIPS module was linked.

**At runtime** — on startup the relay proxy logs whether FIPS crypto is active:

```json
{"level":"info","msg":"crypto mode","fips140":true}
```

A standard (non-FIPS) build logs `"fips140":false`.

**Strict enforcement (optional)** — run with `GODEBUG=fips140=only` to make the process
fail if any non-FIPS-approved cryptographic algorithm is used:

```shell
GODEBUG=fips140=only ./out/bin/semaphore-fips --config=/semaphore/config.yaml
```

### Recommended hardening for FedRAMP deployments

The FIPS build covers cryptography only. The released images already run as the non-root user 65532. In addition:

- Run the container with all capabilities dropped, no privilege escalation, the `RuntimeDefault` seccomp profile and, where your setup allows it, a read-only root filesystem.
- If you use the file exporter or `controlPlane.cacheDir` (both write files), keep the root filesystem read-only and mount a writable volume for those paths, owned by or writable for uid 65532.
- Combine this with your platform's pod security standards as appropriate.
