# Upstream tracking

This project is an independent derivative of
[thomaspoignant/go-feature-flag](https://github.com/thomaspoignant/go-feature-flag) (MIT).
This file records which upstream commit this tree was last synced to and how this tree differs
from upstream. The `upstream-catchup` skill (`.claude/skills/upstream-catchup/SKILL.md`) reads
and updates it.

## Isolation

This project never publishes to, pushes to, comments on or automatically syncs from upstream. The
only contact is the `upstream-catchup` skill: a manual, read-only review of upstream commits by a
developer, with changes ported selectively by hand (never a wholesale merge of `upstream/main`).
Dependabot ignores the upstream modules (`.github/dependabot.yml`).

## Marker (machine-readable)

Keep these lines as plain `key: value`, one per line, no quoting
(read with `sed -n 's/^last_reviewed_commit: //p' UPSTREAM.md`).

```text
upstream_repo: https://github.com/thomaspoignant/go-feature-flag
upstream_branch: main
last_reviewed_commit: 4b01ee52ecebff4a7cd6760623fbcb3f5a14b234
last_reviewed_date: 2026-11-23
```

`last_reviewed_commit` is the upstream commit `perf(core): cache the decoded JsonLogic query instead of
re-parsing it on every evaluation (#6565)`, committed 2026-11-23T15:21:22Z. Initial value was
`git merge-base main upstream/main`.

## Carried ahead of upstream

Changes in this tree that were open upstream pull requests when taken. When upstream merges,
changes or closes one, reconcile it (see the skill, class ALREADY-HAVE) instead of applying it twice.

| Upstream PR | Change | Merge commit here | Status |
|---|---|---|---|
| [#6386](https://github.com/thomaspoignant/go-feature-flag/pull/6386) | perf: keep a nikunjy evaluator per query across garbage collections | `677369c767b3f0e0019774022bec3955af1225a3` | open upstream |
| [#6542](https://github.com/thomaspoignant/go-feature-flag/pull/6542) | relayproxy: one shared poller per bucket for S3 flag sets (`enableSharedPollerPerBucket`) | `7014e6a181bb55a73fcaae84fb34346080ed5707` | open upstream; removed here with the v1 relay configuration |
| [#6571](https://github.com/thomaspoignant/go-feature-flag/pull/6571) | perf: hash a rule's query once at load | `fee78898f42947f131e4c75c3cf41df29811a891` | open upstream |
| [#6578](https://github.com/thomaspoignant/go-feature-flag/pull/6578) | perf(core): skip the JSON round trip for JsonLogic contexts that are already JSON-shaped (`asJSONData` in `modules/core/flag/query_jsonlogic_cache.go`, its test file, one call in `rule.go`). Ported by hand from head `b43464fe36b2b5e2b47b495141c884b23c9c6379`; replaces the earlier local `json_normalize.go`. Local differences: the process-wide `compiledQueryCache`/`getCompiledQuery` of `query_jsonlogic_cache.go` are not carried; the cache is owned by `flag.Service` (`query_compiled.go`, `Service.compiledQuery`, same algorithm) and the rest of the file (`isJSONLogicTruthy`, `asJSONData`) is unchanged, so re-syncing is a diff of those two functions only. The file now follows the repository linters (formatting and lint fixes, no change of algorithm), so a diff against upstream shows those too. The tests are black-box: the cache tests are in `query_compiled_test.go` and `stats_test.go`, the JsonLogic data tests in `query_jsonlogic_cache_test.go`. Otherwise no local additions. When upstream merges it, drop this carry and re-sync those files from upstream main. | this PR | open upstream |

Status checked 2026-11-23 with `gh pr view <n> -R thomaspoignant/go-feature-flag --json state,mergedAt`.
PR #6565 was merged upstream before the baseline and is part of it, not carried.

## Vendored

| Path | Source | Pinned commit | Status |
|---|---|---|---|
| `rules/` | [github.com/go-feature-flag/rules](https://github.com/go-feature-flag/rules) | `3baa4ca8fb5ee47aca90ff6d3227fd4b0be5523b` (pull request #2 "perf: hash index for large IN lists", base `e9704fa7a06c`) | PR #2 closed (not merged) as of 2026-11-23 |

Folded into the root Go module as the directory `rules/` (import path `github.com/blackbirdworks/semaphore/rules`); it has no `go.mod` of its own and is linted and tested like the rest of the repository. Origin: `github.com/nikunjy/rules` (MIT, Copyright (c) 2019 Nikunj Yadav), carried through `github.com/go-feature-flag/rules`.
Re-sync: see "Re-syncing vendored rules/" in the skill. `rules/LICENSE` must stay.

## Intentional divergences

Do not port upstream changes in these areas; classify them N/A-BY-DESIGN.

Done in this tree:

- Helm chart (`cmd/relayproxy/helm-charts`) removed: not needed by this project; changes to it upstream are N/A-BY-DESIGN.
- WASM/WASI build of the evaluation engine removed (`cmd/wasm`, TinyGo-specific code paths, wasm release workflows/scripts).
- Go toolchain pinned to the latest release (`go 1.27.5`).
- A rule term on a nested path whose parent attribute is missing from the evaluation context is an absent attribute, as a missing top-level attribute is (`rules/parser`, `evalState.resolve`; #805). Upstream (`nikunjy/rules`) evaluates it against the left operand of the term before it, so `plan eq "pro" and org.tier eq "pro"` matches a context without `org`. Do not port that behaviour.
- `rules/` is a plain directory of the root module (import path `github.com/blackbirdworks/semaphore/rules`; upstream and the original: a separate module `github.com/nikunjy/rules` wired by a `replace`). `modules/core` is a plain directory of the root module here (upstream: a separate module).
- Docs website, bundled OpenFeature provider SDKs (`openfeature/providers`, including the python provider's WASM submodule), `examples/` and the upstream release/community tooling removed; plain Markdown docs live in `docs/`.
- Scheduled steps and `trackEvents` / `version` (issue #745): upstream merges a step's `trackEvents` and `version` into the copied flag, but reads both from the base flag when it evaluates (`IsTrackEvents()` and `GetVersion()` in `modules/core/evaluation`), so a step never changes the event export or the version of the answer. Semaphore reports the values of the merged flag: after the date of a step with `trackEvents: false` the evaluation event is no longer exported, and the event and the answer carry the `version` of the latest due step that sets one. Why: the issue asks for it, and a step that sets these fields would otherwise do nothing.
- Scheduled steps are validated as they merge (issue #745): upstream does not validate steps. Semaphore refuses a flag whose progressive rollout is incomplete (a missing half, date or variation) once the steps up to a date are merged, and names the step in the error; the other flags of the file still load.
- JsonLogic library (issue #760): `github.com/diegoholiveira/jsonlogic/v3` is `v3.12.1`, ahead of the `v3.10.2` that GO Feature Flag's latest release pins and equal to the line its main branch uses (`modules/core` v0.8.3 and v0.8.4 pin v3.11.3). Owner's decision (2026-12-19): "A, we've diverged at this point, as long as we respond the same", so the library is not pinned to a release. Answers of JsonLogic rules can differ from a GO Feature Flag release that still pins the older version: arithmetic (`+`, `-`, `*`, `/`, `%`, `min`, `max`) on a missing or null operand (a number here, an error and no match there), a non-numeric string as an arithmetic operand (NaN here, read as 0 there), and `in` with a number needle on a string (a match here, an error there). `TestJSONLogicArithmeticOnMissingOperands` in `modules/core/flagdef` holds the answers of the shipped library.
- Integers beyond 64 bits in flag files (issue #760): `flagspec` reads one in YAML or JSON as the nearest float64, as upstream does (yaml.v3 and encoding/json); an earlier local rule refused any that a float64 did not hold exactly. No difference remains.
- An integer above the int64 range in a variation (issue #786): GO Feature Flag types a uint64 as nothing, so a flag with one is accepted or refused by the order of its variation names (YAML) and loads as a float64 (JSON). Semaphore refuses such a flag file in JSON and YAML, always (`flagspec` conformance case `flags-huge-integer-variation.yaml`), and validation (`POST /admin/v1/flags/validate`, the CLI `lint`) says so with the loader's own text (`flagspec.ValidateVariationValues`, the check the loader runs), so the two agree; TOML refuses it as GO Feature Flag does, and now names the file in the load log. An integer beyond 64 bits is read as a float64 and accepted by both. A flag with it in metadata or a rule percentage loads.
- YAML keys of string-keyed maps (`variations`, `percentage`, `metadata`, flag names): a boolean, number or date key is the name as written (`True:` is "True", `1.0:` is "1.0"), as upstream reads it. Two keys that are one name after that (`True` and `"True"`) are refused as a duplicate, as the YAML library refuses them. Three differences remain, each a refusal with a message that names the key text and its line and says to quote the key: (1) a null key (`~:`, `null:`) is refused, where upstream drops it silently (a silently dropped key hides a mistake); (2) a non-string key inside a free-form value (a map inside a variation value or in a metadata value) is refused, because such a map cannot be written as JSON; (3) a non-string key where a field name is expected (an unknown field such as `True: 1` in a flag, or inside an anchor holder) is refused, where upstream ignores the unknown field (a silently ignored or reinterpreted key hides a mistake).
- gopherstack-based end-to-end tests (`testhelpers/gopherstack`, `*_e2e_test.go`, build tag `docker`).

- Renamed to Semaphore: Go module path `github.com/blackbirdworks/semaphore`, binaries, images and operator-visible names, with
  the GO Feature Flag names kept as aliases (see "Path and name mapping" and `docs/migration/rename-to-semaphore.md`).
- `github.com/thomaspoignant/koanf-http-provider` was copied into `internal/koanfhttpprovider` (MIT, see `NOTICE`) and removed with the v1
  relay configuration that used it: no module controlled by the upstream author is a dependency.
- `cmd/relayproxy/testdata/web-provider-playground` (a dev tool built on the upstream npm provider) removed.
- Credentials of a request (security, #742): one rule reads the key everywhere (`X-API-Key`, else the first `Authorization` value with the `Bearer` scheme, else a value with no scheme). `Authorization` with another scheme (a proxy's `Basic`) is never taken for a key, where upstream takes the first raw value; a token is the text after `Bearer ` as it is (no trimming), where the upstream helper trims. An admin key on a client route and on the streams is refused `401` like an unknown key, where upstream answers a distinct status.
- Error texts (security, #742): without `server.debug`, an `errorDetails` or a `message` carries no text of the decoder or of a body read (`code=400, message=Bad Request` only) and no bucketing key path (a general error of a bulk or legacy evaluation answers `Error while evaluating the flag: <key>`, as the single OFREP evaluation does), where upstream sends the raw error.
- Evaluation clock (#743): the `currentDateTime` of a request context is honoured by default, as upstream does. An operator can turn it off with `server.allowContextDateTime: false`, which removes it from OFREP and the legacy evaluation routes (the server's `evaluationContextEnrichment` can still set it).
- Data collector (security, #743): a feature event is kept to the flags of the flag set of the caller's key (the public flag set for a caller without a key): an event for a flag that the flag set does not hold is dropped and counted (`not_public`), so a tenant cannot send events for the flags of another to the exporters. A tracking event has no flag key and is kept for every caller, with or without a key (the public flag set works without a key, as upstream's does). Upstream hands every event of the body to the exporters of the flag set of the key.
- Flag source checks asked for by a client (security, #743): the `flagConfigEtag` and `flagConfigLastModified` parameters of the OFREP bulk evaluation are a Semaphore feature (upstream has no such parameter, so no upstream behaviour to follow). Every caller starts the check the same way, with a key or without one (the public flag set works without a key). The checks of all callers share one gate: the shortest time between two checks is `server.configSync.minInterval` (default 1s, at least 1s, at most 2s, the longest a request waits for a check, and at most `flagSets.pollInterval`), and requests inside the interval share the next check. A check still polls every flag source of the relay: scoping it to the sources of the caller's flag set is not done (the refresher has no per-flag-set form).

Planned, not done yet:

- Lint rules ported from BlackbirdWorks/gopherstack (`.golangci.yml` is the gopherstack configuration; `rules/` is linted with it, only its antlr-generated files are excluded).
- CI reworked.

## Path and name mapping

When reading an upstream commit, map it to this tree like this. Never apply an upstream hunk that reintroduces an upstream name
without its Semaphore counterpart.

| Upstream | This repository |
|---|---|
| `github.com/thomaspoignant/go-feature-flag` (root module) | `github.com/blackbirdworks/semaphore` |
| `github.com/thomaspoignant/go-feature-flag/modules/core` (separate module upstream) | `github.com/blackbirdworks/semaphore/modules/core` (package directory of the root module) |
| `github.com/nikunjy/rules` (`replace`d to `rules/` upstream) | `github.com/blackbirdworks/semaphore/rules` (package directory of the root module) |
| `github.com/thomaspoignant/koanf-http-provider` | removed with the v1 relay configuration (it was `internal/koanfhttpprovider`) |
| `cmd/relayproxy/handler/goff/` | `internal/relay/handler/semaphore/` |
| `cmd/relayproxy/api/routes_goff.go` | `internal/relay/api/routes.go` |
| `cmd/relayproxy/testdata/goff/` | `internal/relay/testdata/semaphore/` |
| `goff-proxy.yaml`, `/goff/`, `/etc/opt/goff/` | removed: the relay reads one bootstrap file (`--config`) |
| `gofeatureflag` evaluation context key, `gofeatureflag_cacheable`, `X-GOFEATUREFLAG-VERSION`, `gofeatureflag_` metrics | `semaphore` / `semaphore_cacheable` / `X-SEMAPHORE-VERSION` / `semaphore_`, the old names stay as aliases |
| binaries `go-feature-flag`, `go-feature-flag-cli`, images `thomaspoignant/go-feature-flag*` | `semaphore`, `semaphore-cli`, `ghcr.io/blackbirdworks/semaphore*` |

Mechanical part: rewrite the module path (`sed` on the incoming patch, see the skill) and review every hunk that mentions one of the
names above by hand. Upstream web links (`https://github.com/thomaspoignant/go-feature-flag/...`) are references and stay as they
are. The upstream provider tests (`openfeature/provider_tests`) keep depending on the published upstream packages on purpose.

## Sync log

| Date | From | To | Summary |
|---|---|---|---|
| 2026-11-23 | (fork point) | `4b01ee52ecebff4a7cd6760623fbcb3f5a14b234` | Initial baseline: merge-base of `main` and upstream `main`. Three upstream PRs carried, `rules/` vendored. |
