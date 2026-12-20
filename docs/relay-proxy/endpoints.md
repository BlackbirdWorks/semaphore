# API endpoints

## Overview

The relay proxy exposes REST and streaming endpoints for flag evaluation, tracking, configuration, and monitoring.
Check the [**OpenAPI specification**](https://github.com/BlackbirdWorks/semaphore/blob/main/internal/relay/api/testdata/fixtures/openapi.json) for the full, up-to-date schema.

### Two listeners

The relay has two kinds of listener, see [the bootstrap file](bootstrap-config.md#server):

- The main (`api`) listener serves what a client SDK calls (GO Feature Flag or OpenFeature OFREP), and nothing else.
- The health and the probes (`/health`, `/livez`, `/readyz`, `/startupz`) are on the main listener too, always. They need
  no API key and are not traced.
- The `ops` listener serves everything else: the admin API, info, metrics, profiler, API documents and manifest. It also
  serves the health and the probes, so a deployment that points its probes at the ops port keeps working. It is off
  unless the bootstrap file defines a listener with the role `ops`.

Without an `ops` listener, an ops-only path on the main listener answers `404`, like any path nobody serves.
The relay logs one `INFO` line at start that names what is not served. The API document is served by the ops listener
and describes both listeners, the health and the probes included.

### Browsers

The main listener answers a page of any origin: any origin may read the answers (no cookies or credentials are
granted), a preflight is answered, and a script may read the response headers `ETag` (send it back in `If-None-Match`
on the next bulk evaluation to get a `304`) and `Retry-After` (the delay of a stream that the replica refuses) besides
the ones every browser can read. The `ops` listener has no CORS rules at all: no answer of it, a preflight included,
carries an `Access-Control-*` header, so a page on another origin can not read the metrics, the info or the profiler
of a relay that the visitor's browser reaches. The Swagger UI of the `ops` listener calls the listener from its own
origin, so it works as before. The `ops` listener also refuses with `403` (every method, the profiler included) a
request that the browser marks `Sec-Fetch-Site: cross-site`, so a page on another site can not make it run work such as
a profile; `curl`, scrapers and probes send no such header and are not affected.
A link from another site to the `ops` listener is refused too; open the address directly in the browser. Browsers send this
header only to `https` addresses and to `localhost`, so the guard works when the `ops` listener serves TLS or is on
loopback; on a cleartext listener at a network address it does nothing, so keep that listener private.

### Main listener: client APIs

| Method and path                         | Usage                                                                  |
|-----------------------------------------|------------------------------------------------------------------------|
| `POST /ofrep/v1/evaluate/flags/{key}`   | OFREP evaluation of a single flag.                                     |
| `POST /ofrep/v1/evaluate/flags`         | OFREP bulk evaluation of all flags.                                    |
| `POST /v1/feature/{key}/eval`           | Relay proxy API: evaluate a single flag.                               |
| `POST /v1/allflags`                     | Relay proxy API: evaluate all flags.                                   |
| `POST /v1/data/collector`               | Send evaluation events to the configured exporters.                    |
| `GET /v1/flag/change`                   | Hash of the current flag configuration (cheap change detection).       |
| `POST /v1/flag/configuration`           | Current flag configuration (only with `server.inProcessEvaluation: true`). |

The streams of flag changes are on the main listener too, see [Flag change streams](#flag-change-streams).

### Health and probes (main and ops listeners)

| Method and path                         | Usage                                                                  |
|-----------------------------------------|------------------------------------------------------------------------|
| `GET /health`                           | Health, see [probes](probes.md).                                       |
| `GET /livez`, `GET /readyz`, `GET /startupz` | Probes, see [probes](probes.md).                                  |

Example, on the main port 1031:

```shell
curl -s http://localhost:1031/readyz
```

### Ops listener

| Method and path                         | Usage                                                                  |
|-----------------------------------------|------------------------------------------------------------------------|
| `POST /admin/v1/flags/validate`         | Validate a flag file (admin key).                                      |
| `POST /admin/v1/retriever/refresh`      | Look at the flag set files now (admin key); answers the result, the generation and whether it changed. |
| `GET /openfeature/v0/manifest`          | OpenFeature flag manifest, for the OpenFeature tooling (not a client SDK call). |
| `GET /info`, `GET /metrics` | Monitoring (`/metrics` requires `observability.metrics.enabled`). |
| `GET /debug/pprof/` | Profiler, only when `server.ops.pprof.enabled` is set, see [profiling](profiling.md). |

Example, with an `ops` listener on port 1032:

```shell
curl -s http://localhost:1032/readyz
curl -s -X POST -H "Authorization: Bearer $ADMIN_KEY" http://localhost:1032/admin/v1/retriever/refresh
```

### Flags that use segments

- `POST /v1/flag/configuration` lists, for each flag whose rules use [segments](../configure-flags/segments.md), the sorted `segments` it uses and `requiresServerEvaluation`: `true` when one of them is [dynamic](../configure-flags/segments-dynamic.md#cacheable-and-flag-configuration) (its members live in a store) or cannot be resolved by the flag set: only the relay can answer. The flag itself is served disabled, without rules, with the reason in `metadata.semaphore_in_process_refused`, whether the segment is static or dynamic: an in-process provider has no `segment` function and gives the code default. OFREP is not affected. A flag that uses no segment has neither field, and no member of any segment is ever listed.
- An evaluation of a flag that uses a dynamic segment is never cacheable: the OFREP single evaluation carries neither `semaphore_cacheable` nor `gofeatureflag_cacheable`, and `POST /v1/feature/{key}/eval` answers `"cacheable": false`. The bulk endpoints (`/ofrep/v1/evaluate/flags`, `/v1/allflags`) never send the cacheable keys.

### Conditional requests (ETag)

Three endpoints send an `ETag` with a `200` and answer `304` with no body to a request whose `If-None-Match` holds it (one tag, a comma separated list of strong or weak tags, or `*`). A refused request, an error answer and a body that cannot be encoded carry no `ETag`, and a request that holds a tag never turns an error into a `304`. The tag is strong, in double quotes: treat it as opaque. Only `GET /v1/flag/change` and the two `POST` endpoints in the table can answer `304`, and only for the method in the table (the relay names `POST` for the configuration route alone, so no other route answers `304` to a `POST`).

| Endpoint | The tag names | What the relay does for a request that holds it |
| --- | --- | --- |
| `GET /v1/flag/change` | the body of the flag set, computed once and again after a reload that changes it | Answers `304`. It builds no body. |
| `POST /v1/flag/configuration` | what the body is made of: the flags it lists and the enrichment of the flag set. It does not change with the members of a segment or with a flag the request does not list | Answers `304` with `Last-Modified`. It builds no body. |
| `POST /ofrep/v1/evaluate/flags` | the bytes of the body | See [ETag on the bulk evaluation](../openfeature/ofrep.md#etag-on-the-bulk-evaluation). |

The JSON body of an evaluation request is at most `server.evaluation.maxBodySize` (default 64 KiB), on the OFREP endpoints too. On `POST /v1/feature/{key}/eval` and `POST /v1/allflags` a larger body gets a `413`, whether or not its length is announced, and the relay does not read the rest of it. The OFREP evaluation endpoints answer a larger body with `400` and the error code `INVALID_CONTEXT`: the request body cannot be read.

The flag change and configuration answers are not built for a request that holds the tag. A flag set that cannot tell its tag before it builds the body (an enrichment that has no JSON form, for the configuration) sends no `ETag`.

## OpenAPI documentation

The OpenAPI 3.1 document is generated from the operations the relay registers and committed as `internal/relay/api/testdata/fixtures/openapi.json`. The relay does not serve Swagger UI or the document at runtime.

## Flag change streams

The relay proxy can push notifications to your application whenever the flag configuration changes:

| Transport | Endpoint                        | Notes                                                       |
|-----------|---------------------------------|-------------------------------------------------------------|
| WebSocket | `/stream/v1/ws/flag/change`     | Receives the diff of changed flags.                         |
| WebSocket | `/ws/v1/flag/change`            | **Deprecated** alias of `/stream/v1/ws/flag/change`.        |
| SSE       | `/stream/v1/sse/flag/change`    | Receives a `refetchEvaluation` event (OFREP ADR-0008).      |

Pass the API key in the `X-API-Key` header or as a bearer token (it is then in no URL), or, for a client that cannot set headers (a browser `EventSource`), with the `apiKey` query parameter, for example `ws://localhost:1031/stream/v1/ws/flag/change?apiKey=<your-api-key>`. A replica can cap its open streams: see [Change stream limits](stream-limits.md).

### SSE event ids and resume

- Every `refetchEvaluation` event has an `id`: the `etag` of the configuration of the flag set it announces. It is the
  same on every relay replica and after a restart.
- Reconnect with `Last-Event-ID: <id>` (a browser `EventSource` does it by itself): nothing is sent if the flag set is
  still at that id, one event with the current id if it moved, however many changes were missed.
- An unknown, malformed, over-long (more than 128 characters) or foreign id is "behind": one event, never an error.
- A connection without the header gets no event until the next change.
- Every stream sends one `retry:` field after `: connected`: a reconnect delay of its own, see
  [Change stream limits](stream-limits.md). Comments (`: connected`, `: heartbeat`) carry no id.

```shell
curl -N -H 'Last-Event-ID: 4d03adc000220cbd' 'http://localhost:1031/stream/v1/sse/flag/change?apiKey=<your-api-key>'
```

See [client caching](../openfeature/client-caching.md#resume-with-last-event-id) for the wire format.

### Streams with flag sets

When running with [flag sets](../concepts/flagset.md), each stream is scoped to a single flag set:

- The connection receives only changes for the flag set associated with its API key.
- The API key **must belong to a flag set**. A missing or unknown key returns `401`; a valid key not associated with any flag set (such as an `auth.adminKeys` key) returns `400` before the WebSocket upgrade.
- To watch multiple flag sets, open **one connection per flag set**, each using an API key for that flag set.

### Open streams follow the keys

An open stream has the rights of a new request. After a generation that removes an API key, moves it to another flag
set or withdraws its flag set, every stream opened with that key (WebSocket and SSE) is closed at once and receives none
of the changes of that generation. The client reconnects like any new request: a key that was removed, or whose flag set
was withdrawn, is refused; a key that moved to another flag set reconnects and lands on its new flag set.

- Other keys of the same flag set, and streams without a key (see public flags), are not touched.
- A key rotation with an overlap (the old and the new key both valid in a generation) disconnects nobody; the old
  streams end in the generation that drops the old key.
- A stream write that is blocked for more than 10 seconds drops the client: a client that stopped reading does not hold a stream open.

> Older versions sent changes from every flag set to every WebSocket client. Open one connection per flag set if you need multiple sets.
> The deprecated `/ws/v1/flag/change` endpoint follows the same rules; migrate clients to `/stream/v1/ws/flag/change`.

A connection without a key receives the changes of the public flags, see [public flags](bootstrap-config.md#public-flags).
