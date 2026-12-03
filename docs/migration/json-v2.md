# JSON handling (`encoding/json/v2`)

The relay proxy, the command line and the Go module now use `encoding/json/v2` of the Go standard library, with option
sets that keep what clients, SDKs and files see. This page lists what a user can notice.

What did not change:

- The bytes of every answer: OFREP and GO Feature Flag responses, `ETag`s, state ids, the `/v1/flag/change` hash, the
  stream (SSE and WebSocket) messages, the exporter and notifier payloads (a signed webhook signs the same bytes), the
  OpenAPI document and the JSON schemas.
- What is accepted: names of fields in any case (`Key`, `KEY`), a member that is written twice (the last one wins), invalid
  UTF-8 in a string (it becomes U+FFFD), unknown members (ignored, except where the configuration refuses them).
- How a number is written in an answer: `1.0` in a flag file is `1` in the answer, `1e3` is `1000`, as before.

What changed:

| Where | Before | Now |
|---|---|---|
| The text of the error for a body that is not JSON of the right shape (`errorDetails` of an OFREP answer, `message` of the other endpoints, the output of `semaphore-cli lint`) | `unexpected end of JSON input`, `invalid character '}' after array element`, `json: cannot unmarshal string into Go struct field ...` | `jsontext: unexpected EOF after offset 1`, `jsontext: invalid character ...`, `json: cannot unmarshal JSON string into Go ... within "/path"` |
| A field name that differs from the field by `_` or `-` (`evaluation_context` for `evaluationContext`) | Ignored, as an unknown field | Read as the field (the name match ignores case, `_` and `-`) |
| A JSON `null` for a member that is a plain string, number, bool or struct, where the field already holds a value (a duplicate member of another case, a value set before decoding) | The value stayed | The field is set to its zero value (a `null` for a pointer, map or slice is the same as before) |
| The attachments of a Slack or Discord change message, when several flags are added, updated or deleted at once | In the random order of a map | Sorted by flag key |
| A Go value with no exported field in a flag value or an event (Go module only) | Written as `{}` | An encoding error |

The status codes, the error codes and the shape of the error bodies are the same.

The Go module: the engine takes its JSON through `pkgs/jsonkit`; `controlplane` uses `encoding/json/jsontext` only, so
that it stays dependency-light, and takes a number that keeps its spelling as a `jsontext.Value`. In the engine such a
number is a `jsonkit.Number` (the replacement of `json.Number`). `omitempty` on a number, a boolean or a pointer
is `omitzero` in the exported structs, which writes the same JSON.
