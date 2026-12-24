# Segment data contract

This page specifies the stored wire format shared by the Go segment writer (`sdk/v1/segments`), the relay readers
(`valkeysegment`, `dynamosegment`), and any other reader or writer sharing the same store.

## Format evolution rules

- **Format `1` is everything stored today.** Its keys, data types, ID normalization, limits, and required metadata
  fields never change.
- **Additive changes** add a new optional metadata field. Readers ignore fields they do not know, and a new field is
  always a hint: it is never required for a correct evaluation answer.
- **Breaking changes** define **format `2`** under new key names with the generation in the prefix (like usage `v1` or
  DynamoDB `s2#...`). A metadata field cannot stop readers that are already released.
- **Replay test vectors** live under `sdk/v1/segments/testdata/contract/v1/*.jsonl` and are verified by
  `sdk/v1/segments/contract_v1_test.go`. Adding rows is free; changing an existing row requires a new format (`v2`).

## Valkey and Redis keys (format `1`)

Default key prefix: `semaphore:segment:` (`redisproto.DefaultKeyPrefix`).

| Kind | Key pattern | Store type | Reader / writer commands |
| --- | --- | --- | --- |
| Members (`set` layout) | `<prefix>{<name>}` | Set | `SMISMEMBER`, `SCARD`, `SSCAN`, `EXISTS` |
| Members (`keys` layout) | `<prefix><name>:<id>` | String (presence) | `EXISTS` |
| Metadata | `<prefix>{<name>}:meta` | Hash | `HMGET` (10 fields), Lua `MetaScript` / `SetPendingScript` |
| Version key (optional) | `version.key` from definition | String | `GET`, Lua `AnnounceScript` |
| Import / writer lock | `<base>:import:lock` | String (token + PX TTL) | Lua `LockScript`, `RenewScript`, `UnlockScript` |
| Import control keys | `<base>:import:{last,committed,source}` | String | Lua swap scripts |
| Import staging keys | `<base>:import:<token>:{new,old}` | Set (TTL) | Lua `StageScript`, `CommitScript` |

- `<base>` is the segment member key when it contains a `{...}` cluster hash tag; otherwise `{<live>}`.
- `{<name>}` keeps a default `set` segment, its metadata hash, and its import keys in one cluster slot.
- For the `keys` layout, `{<prefix><name>:}` is a separate slot from the metadata hash `{<name>}:meta`.
- The metadata `HMGET` reads these exact 10 fields in order (`redisproto.MetaReadFields()`):
  `version`, `updatedAt`, `members`, `layout`, `mode`, `pending`, `format`, `normalize`, `maxIdBytes`, `writer`.

## DynamoDB table model (namespace `s1`)

Partition key attribute is `pk` (String) and sort key attribute is `sk` (String).

| Item | `pk` | `sk` | Key attributes |
| --- | --- | --- | --- |
| Metadata | `s1#<name>` | `meta` | `version` (N), `updatedAt` (N, ms), `members` (N), `mode` (S), `layout` (S), `epoch` (S), `pending` (S), `format` (N), `normalize` (S), `maxIdBytes` (N), `writer` (S), `lockOwner` (S), `lockExp` (N, ms) |
| Members (`set` layout) | `s1#<name>` | `set` | `ids` (String Set) |
| Member (`keys` layout) | `s1#<name>#<id>` | `m` | `seg` (S, `"s1#<name>"`), `mid` (S, `"<id>"`) |
| Reserved fingerprint | `s1#<name>` | `fp` | `fingerprint` (S) |
| Explicit version item | `<version.key>` | `meta` | `version` (S or N) |

- Sparse GSI `members_idx` uses partition key `seg` and sort key `mid` (keys only). Only the writer queries it; the
  relay never reads it.
- Explicit version tokens are prefixed with `v:`; metadata-derived tokens are prefixed with `m:`.

## ID normalization and limits

Normalization is applied before length checking, caching, storage, and lookup (`resolver.NormalizeID`,
`resolver.KeyWithin`).

- `none` (default): keeps the exact bytes, including leading/trailing whitespace and invalid UTF-8.
- `trimLower`: rejects invalid UTF-8 (`ok=false`), trims Unicode whitespace, and applies simple Unicode rune
  lower-casing (Go `strings.ToLower`: for example `İ` -> `i`, `Ⱥ` -> `ⱥ`, `K` -> `k`).
  Pure lower-case ASCII without surrounding ASCII whitespace is returned unchanged.
- Length checks always count bytes of the **normalized** key, never the raw input.
  `maxIdBytes <= 0` means no limit inside `KeyWithin`.
- Writers also reject IDs containing Unicode control characters (`unicode.IsControl`) and reserved member names in the
  `keys` layout (IDs that collide with the segment's lock, import, metadata, or version keys).

| Limit | Value | Where it applies |
| --- | --- | --- |
| Default `maxIdBytes` | `512` bytes | Relay resolver and `sdk/v1/segments` (`DefaultMaxIDBytes`) |
| Segment name | `1..64` bytes of `[a-z0-9_-]` | DynamoDB partition key validation (`dynamoproto.MaxNameLen`) |
| DynamoDB `MaxIDBytes` | `1980` bytes | `set` layout and keys-layout lookup (`2048 - len("s1") - 64 - 2`) |
| DynamoDB `MaxIndexedIDBytes` | `1024` bytes | Writer keys-layout sort key `mid` (`members_idx`) |
| DynamoDB `MaxItemBytes` | `409600` bytes | Estimated 400 KB item size cap for `set` layout |
| DynamoDB `MaxBatchKeys` | `100` | Max keys per `BatchGetItem` |
| Valkey `MaxIDsPerCommand` | `1000` | Max IDs per `SMISMEMBER` |

## Metadata fields and format handling

| Field | Valkey type | DynamoDB type | Role |
| --- | --- | --- | --- |
| `version` | String (base-10 `int64`) | N (non-negative `int64`) | Required (format `1`); counter incremented per change |
| `updatedAt` | String (RFC 3339 / Nano UTC) | N (Unix ms UTC) | Required on Valkey; optional N on DynamoDB |
| `layout` | String (`set` or `keys`) | S | Required on Valkey; informational on DynamoDB |
| `mode` | String (`snapshot` or `lookup`) | S | Required on Valkey; informational on DynamoDB |
| `members` | String (base-10 `int64`) | N (non-negative `int64`) | Optional count (omitted for large `keys` changes) |
| `pending` | String | S | Optional mark for an unfinished write |
| `epoch` | String | S | Optional random ID set once when record is created |
| `format` | String (canonical `"1"`) | N (canonical `1`) | Format version; missing means `1` |
| `normalize` | String (`none` or `trimLower`) | S | Optional writer hint |
| `maxIdBytes` | String (canonical non-negative int) | N (canonical non-negative int) | Optional writer hint |
| `writer` | String | S | Optional SDK version hint (for people only) |

- **Format check runs first.** Any `format` other than canonical `"1"` (Valkey) or canonical Number `1` (DynamoDB)
  returns `ErrUnsupportedFormat` even if format-`1` fields are missing or malformed.
  - Non-canonical values (`"01"`, `"0"`, `"abc"`, negative numbers) and DynamoDB wrong types (such as `S("1")` or
    `BOOL`) are treated as unsupported.
  - Diagnostics never echo raw store text: invalid values are formatted as `"invalid"`.
- **Writers** refuse any segment whose `format` is not `1` (on read, `SetPending`, and `WriteMeta`). When a writer
  cannot prove its lock (`VersionOnly`), it leaves writer hints (`normalize`, `maxIdBytes`, `writer`) and existing
  `format` untouched (while still refusing an unsupported `format`).
- **Readers** read metadata in the background for every configured segment:
  - Missing or `1`: normal operation.
  - Unsupported: snapshots keep the last good set (`STALE`, or `Unknown` + `onError` if never loaded); lookups return
    `Unknown` + `onError` without calling the store.
  - One `WARN` is logged on transition (naming connection, segment, format, and supported format) and one `INFO` on
    recovery.
- **Writer setting hints** (`normalize`, `maxIdBytes`, `layout`, `mode`): when a hint differs from the relay's own
  configuration, the relay logs one `WARN` and reports it in `/info` (`sdk.mismatches`) using sanitized tokens. It
  never alters evaluation answers.

## Usage keys (`v1`)

Default prefix: `semaphore:usage` (`internal/usagekit/layout`). The prefix must not contain `{` or `}`.

| Key | Type | Contract |
| --- | --- | --- |
| `<prefix>:v1:{<escapedFlagSet>}:h:YYYY-MM-DDTHH` | Hash | Contracted; UTC hour bucket, field is flag key |
| `<prefix>:v1:{<escapedFlagSet>}:d:YYYY-MM-DD` | Hash | Contracted; UTC day bucket, field is flag key |
| `<prefix>:v1:{<escapedFlagSet>}:last` | Sorted set | Contracted; flag key -> last use (Unix seconds) |
| `<prefix>:v1:{<escapedFlagSet>}:m:<instance>` | String (TTL) | Valkey exporter delivery marker; ignored by readers |
| `<prefix>:v1:retention` | String (JSON) | Advisory retentions note (no hash tag); ignored if absent |

- Flag-set escaping inside `{...}`: empty string -> `%`; `%` -> `%25`; `{` -> `%7B`; `}` -> `%7D`.
- All bucket timestamps are truncated and formatted in UTC.
