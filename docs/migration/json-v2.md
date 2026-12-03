# JSON handling (`encoding/json/v2`)

The relay proxy, the command line and the Go module now use `encoding/json/v2` of the Go standard library, with option
sets that keep what clients, SDKs and files see. This page lists what a user can notice.

What did not change:

- The bytes of every answer: OFREP and GO Feature Flag responses, `ETag`s, state ids, the `/v1/flag/change` hash, the
  stream (SSE and WebSocket) messages, the exporter and notifier payloads (a signed webhook signs the same bytes), the
  OpenAPI document and the JSON schemas.
- What is accepted: names of fields in any case (`Key`, `KEY`), a member that is written twice (the last one wins; see below for typed values), invalid
  UTF-8 in a string (it becomes U+FFFD), unknown members (ignored, except where the configuration refuses them).
- How a number is written in an answer: `1.0` in a flag file is `1` in the answer, `1e3` is `1000`, as before.

What changed:

| Where | Before | Now |
|---|---|---|
| The text of the error for a body that is not JSON of the right shape (`errorDetails` of an OFREP answer, `message` of the other endpoints, the output of `semaphore-cli lint`) | `unexpected end of JSON input`, `invalid character '}' after array element`, `json: cannot unmarshal string into Go struct field ...` | `jsontext: unexpected EOF after offset 1`, `jsontext: invalid character ...`, `json: cannot unmarshal JSON string into Go ... within "/path"` |
| A field name that differs from the field by `_` or `-` (`evaluation_context` for `evaluationContext`) | Ignored, as an unknown field | Read as the field (the name match ignores case, `_` and `-`, anywhere in the name: `conte_xt` is `context`) |
| A JSON `null` for a member that is a plain string, number, bool or struct, where the field already holds a value (a duplicate member of another case, a value set before decoding) | The value stayed | The field is set to its zero value (a `null` for a pointer, map or slice is the same as before) |
| The attachments of a Slack or Discord change message, when several flags are added, updated or deleted at once | In the random order of a map | Sorted by flag key |
| The byte offset in `invalid JSON at byte N` of `flagcheck` and of the validate endpoint | The end of the value that has the wrong type | The start of it |
| A field name that differs by `_` or `-` for any field of any request or flag file: `context_` or `context-` for `context` (OFREP bulk answers 200 instead of 400 "requires an evaluation context"), `evaluation_context` or `evaluation-context` for `evaluationContext` (`/v1/allflags`, `/v1/feature/.../eval`: 200 instead of 400), `default_rule` for `defaultRule` in a flag file (read, was ignored) | Ignored as an unknown field | Read as the field |
| `[]byte` field given a JSON array of numbers (`[1,2]`); a fixed-size Go array given a shorter JSON array | Accepted (padded with zeros for the array) | An error (Go module users only; no product request has such a field) |
| An element of a populated slice given `null` (`[1,null,3]` decoded onto a slice that holds values) | The old element stayed | Zeroed |
| The wording of one error between processes | Always the same | "cannot" or "unable to" (`json: cannot unmarshal ...` or `json: unable to unmarshal ...`), chosen at random for each process by v2: two replicas can word one error differently, and a client must not parse the text |
| A `time.Duration` in a value that is encoded or decoded (Go module only; no request, answer or file of the relay holds one) | A number of nanoseconds | An error: v2 has no default form for it. Give the field a type with its own `MarshalJSON` and `UnmarshalJSON` |
| A Go value with no exported field in a flag value or an event (Go module only) | Written as `{}` | An encoding error |

The match of names ignores case, `_` and `-` anywhere in a name (Go's name folding), and no option narrows it. It applies to the fields of a request, a flag file or a document. The keys of a map are exact: in an evaluation context `targeting_key` and `targetingKey` are two keys.

The status codes, the error codes and the shape of the error bodies are the same.

The Go module: the engine takes its JSON through `pkgs/jsonkit`; `controlplane` uses `encoding/json/jsontext` only, so
that it stays dependency-light, and takes a number that keeps its spelling as a `jsontext.Value`. In the engine such a
number is a `jsonkit.Number` (the replacement of `json.Number`). `omitempty` on a number, a boolean or a pointer
is `omitzero` in the exported structs, which writes the same JSON.

## A member written twice in a typed value

A flag written twice in a flag file is taken whole from its last place, and the collector reads its events from the bytes itself, so both give what they gave. A repeated member inside an object that is read into an `any` (an evaluation context, a variation, the metadata) is merged by v2 where v1 replaced it, and an object followed by an array of the same name is an error. No option changes that.

For a value read into a Go type with typed fields, v2 merges where v1 replaced, and no option changes that. It matters only for a document that has the same member twice, with objects or arrays inside, and for types that have typed fields below a map or a slice:

| Target | Document | v1 | v2 |
|---|---|---|---|
| `map[string]map[string]int` | `{"M":{"a":{"x":1},"a":{"y":2}}}` | `{a:{y:2}}` | `{a:{x:1,y:2}}` |
| `map[string]struct{A int; B string}` | `{"M":{"a":{"A":1},"a":{"B":"x"}}}` | `{A:0,B:x}` | `{A:1,B:x}` |
| `[]struct{A int; B string}` | `{"L":[{"A":1}],"L":[{"B":"x"}]}` | `[{A:1,B:x}]` | `[{A:0,B:x}]` |
| `map[string]any` | `{"a":{"x":1},"a":{"y":2}}` | `{a:{y:2}}` | `{a:{x:1,y:2}}` |
| `map[string]any` | `{"a":{"x":1},"a":[2]}` | `{a:[2]}` | an error |
| a plain field | `{"N":1,"N":null}` | `1` | `0` |

In the product the typed fields below a map or slice are the rules of a flag (`targeting`, `progressiveRollout` steps, `defaultRule`) in a flag file. A flag file that writes `targeting` twice, or a rule twice, with objects that share some fields, is read by the rules of v2 in the rows above. This holds for evaluation contexts, variations and metadata too (they are `any`). The relay proxy configuration is YAML and is not affected.
