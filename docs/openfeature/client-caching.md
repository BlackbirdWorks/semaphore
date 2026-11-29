# Caching flag results in an SDK or provider

This page is for the author of an SDK, a provider or a client that talks to the relay over HTTP. It says how the signals
that the relay sends today fit together: the cacheable marker of a result, the `ETag` and `If-None-Match` of the
conditional endpoints, and the change stream. Everything on the page exists in the code of the repository, and
[What is not there yet](#what-is-not-there-yet) lists what a client must not rely on. The page is pinned to the code by
`internal/docstest/client_caching_test.go`: a renamed key, header or path fails that test.

The exchanges below were captured from a relay started on a local file store (see
[getting started with a file store](../relay-proxy/getting-started-file-store.md)), with two flags in the flag set `web`:
`checkout-banner` (a static flag) and `holiday-promo` (a flag with an `experimentation` window). The flag set serves the
API key `example-key-web`, and the relay advertises its stream with `server.ofrepEventStream.baseUrl`. The `Date`,
`Vary`, `X-Semaphore-Version` and `X-Gofeatureflag-Version` headers are left out. Header names are case-insensitive: the
relay writes `Etag`, an SDK must read it in any case.

## What the relay sends

### The cacheable marker

A single OFREP evaluation (`POST /ofrep/v1/evaluate/flags/{key}`) carries a marker in the `metadata` of the result when a
client may hold the value: the key `semaphore_cacheable` and its legacy name `gofeatureflag_cacheable`, both `true`. A
result that is not cacheable has neither key: the value is never `false`. Read either key. The relay sends both unless
`evaluation.disableSemaphoreMetadata` is set, which leaves only the legacy key (see the
[bootstrap file](../relay-proxy/bootstrap-config.md)). The version 1 evaluation (`POST /v1/feature/{flag_key}/eval`) has a
`cacheable` boolean in the body instead.

A result is not cacheable when:

- the flag has a `scheduled` rollout, or an `experimentation` window (`modules/core/flagdef/internal_flag.go`,
  `isCacheable`): its value depends on the time of the evaluation, even before a step is due and after the window;
- the rule that decided the result has a `progressiveRollout` (the rule that matched, or the default rule);
- the evaluation looked at a segment and the lookup was not healthy (the result carries the `semaphore_segmentStatus` key);
- the flag has a rule that uses a dynamic segment (the members live in a store and change without a new flag): the flag is
  never cacheable, even when the evaluation did not reach the segment (`cmd/relayproxy/flagruntime/evaluator.go`);
- the evaluation failed: flag not found, a type mismatch, a missing targeting key, a configuration error.

A disabled flag is cacheable: the answer has the reason `DISABLED`, no `value` and the variant `SdkDefault`, and carries the
marker (unless the flag is also `scheduled` or has an `experimentation` window). The client uses its own default value.
Enabling the flag is a published change, so the change event ends the entry. A flag whose `experimentation` window is over
also answers `DISABLED`, but it has no marker.

A flag with percentage splits and query rules only stays cacheable: for the same context and the same flag the answer is
the same until the flag changes. The OFREP bulk evaluation (`POST /ofrep/v1/evaluate/flags`) and the version 1 bulk
evaluations (`POST /v1/allflags`) do not carry the marker for any flag.

Example. The static flag has the marker:

```http
POST /ofrep/v1/evaluate/flags/checkout-banner HTTP/1.1
Content-Type: application/json
X-API-Key: example-key-web

{"context":{"targetingKey":"user-123"}}
```

```http
HTTP/1.1 200 OK
Content-Type: application/json

{"key":"checkout-banner","value":true,"reason":"STATIC","variant":"shown","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

The flag with an `experimentation` window does not:

```http
HTTP/1.1 200 OK
Content-Type: application/json

{"key":"holiday-promo","value":true,"reason":"STATIC","variant":"on"}
```

### Which endpoints answer a conditional request

An `ETag` is strong and in double quotes: treat it as opaque. A request that carries the tag in `If-None-Match` gets `304` with no body when the answer would be the same. The header takes one tag, a comma separated list (weak or strong) or `*`. The tag is sent with `200` and `304` answers; an error answer or any other status carries none.

| Endpoint | `ETag` and `304` | What the tag covers |
| --- | --- | --- |
| `POST /ofrep/v1/evaluate/flags` (bulk) | yes | the whole body: every flag of the request for this context, and the `eventStreams` entry; a hash of the body (a length and a SHA-1) |
| `POST /ofrep/v1/evaluate/flags/{key}` (single) | no | not applicable: a client holds the value while the marker allows it |
| `GET /v1/flag/change` | yes | the hashes of the flags of the flag set: `{"flags": {"key": hash}, "hash": hash}`; a hash of the body (a length and a SHA-1) |
| `POST /v1/flag/configuration` | yes | what the answer is made of: the definitions of the flags of the request (the client evaluates in process), the segments their rules use, and the enrichment the answer shows (not the environment name); it does not change with `Last-Modified` or with a flag the request does not list |
| `POST /v1/feature/{flag_key}/eval`, `POST /v1/allflags` | no | not applicable |

The tag of the bulk evaluation follows what the client receives, not what the store holds. A published change that does
not alter the answer for this context (another flag, a rule that matches another user) keeps the tag, so the client gets
`304` and keeps its cache. The details are in [ETag on the bulk evaluation](ofrep.md#etag-on-the-bulk-evaluation). Because
the tag is of the body, a flag that changes with time (a progressive rollout, a scheduled step) gives a new tag on the
first request after its value changed for this context, with no publish and no notification.

The flag change and configuration endpoints answer `304` without building their body: the relay knows the tag from the flag set (and, for the configuration, from the list of flags of the request). The tag of the configuration is the same on every replica that serves the same flags, and after a restart. A configuration tag that a client holds from an earlier version of the relay is not accepted once: the next request gets the full answer and the new tag. The configuration tag is a 64-bit non-cryptographic hash of what the answer is made of: it detects honest changes, not a crafted collision by someone who can write flag content (who already decides the answer).

### The change stream

The relay has two streams of flag changes, both `GET`:

- `/stream/v1/sse/flag/change`: server sent events. This is the stream that the OFREP bulk response advertises.
- `/stream/v1/ws/flag/change`: a WebSocket, kept for the GO Feature Flag web provider (the older path `/ws/v1/flag/change`
  is a deprecated alias). Its message names the flags that were `added`, `updated` and `deleted`.

Both are authenticated with the API key in the `apiKey` query parameter (the `X-API-Key` header is not read on a stream:
the answer is `401`). A relay with no evaluation keys serves the streams without a key. Only a relay with
`server.ofrepEventStream.baseUrl` set advertises a stream: the bulk response then has an `eventStreams` entry with that
URL, the key of the request included (none when the request had none), and the `inactivityDelaySec` that the operator
configured (left out when it is `0`):

```json
"eventStreams":[{"type":"sse","url":"http://127.0.0.1:1051/stream/v1/sse/flag/change?apiKey=example-key-web","inactivityDelaySec":120}]
```

Treat the URL as a secret (see [the change stream loop](ofrep.md#change-stream-loop)). On a change of the flag set the SSE
stream sends one event, and only that: it names no flag and carries no value.

```text
HTTP/1.1 200 OK
Cache-Control: no-cache
Connection: keep-alive
Content-Type: text/event-stream

: connected

id: 4d03adc000220cbd
data: {"type":"refetchEvaluation","etag":"4d03adc000220cbd","lastModified":1795939141}
event: message

```

`etag` and `lastModified` (unix seconds) name the configuration that the change leads to; either can be absent. `etag` is
not the `ETag` header of an answer: it is the identity of the flag configuration, and the client hands it back as
`flagConfigEtag` (with `flagConfigLastModified`) on the refetch. A relay that has not loaded that configuration yet then
checks its control plane, bounded, before it answers, so a client that is told of a change is not answered from the old
state (see [configuration parameters](ofrep.md#configuration-parameters)). A client must ignore an event whose `type` it
does not know. A comment line (`: heartbeat`) is sent every 30 seconds to keep an idle connection open through proxies.

### Resume with `Last-Event-ID`

- Every event has an `id`: the `etag` of the configuration the event announces. Heartbeat and `: connected` comments have none.
- The id is derived from the flag set, so it is the same on every relay replica and after a restart. A client may
  reconnect to any replica.
- A client that reconnects with `Last-Event-ID: <id>` gets, at once, nothing if the id is the current configuration of
  its flag set, or one event with the current id if it is not. Several missed changes make one event: it means "fetch
  again".
- An unknown, malformed, over-long (more than 128 characters) or foreign id is "behind": one event, never an error.
- A replica that has not loaded the newest configuration yet sends the id of its own, older one. The client fetches
  again, then gets a second event with the newer id when the replica catches up.
- A connection without the header gets no event until the next change, as before.
- A browser `EventSource` sends the header by itself. Other clients keep the last `id` they saw and send it.
- The relay sends a `retry:` field once after `: connected`, a reconnection delay of its own for each connection (see
  [Change stream limits](../relay-proxy/stream-limits.md)); a client that backs off by its own rule keeps it (see step 4).

```shell
curl -N -H 'Last-Event-ID: 4d03adc000220cbd' 'http://127.0.0.1:1031/stream/v1/sse/flag/change?apiKey=<your-api-key>'
```

```text
: connected

id: 8a3f9c0011b2e4d7
data: {"type":"refetchEvaluation","etag":"8a3f9c0011b2e4d7","lastModified":1795939141}
event: message

```

## What an SDK does with it

### Cache key

Never share a cached result across evaluation contexts. A result belongs to one flag key, one **complete** evaluation
context (the targeting key and every attribute that the rules can read) and one flag set (one API key). Build the cache
key from all three. A result cached for `user-123` answers no other user, and a context that changes in any attribute
(for example a `plan` or `country`) is a new context. A cacheable result is a function of these inputs and of the flag
only, which is why it is safe to hold until the flag changes; `semaphore_cacheable` says nothing about other contexts.

### Server-side and client-side providers

A server-side provider evaluates many contexts. Use the single evaluation. The cache holds one entry per flag and
context, and bounding its size is the SDK's job: the relay does not say how many contexts exist. The marker decides
each entry.

A client-side (static context) provider evaluates one context at a time and uses the bulk evaluation: one request, every
flag, no marker. The conditional request replaces the marker: keep the last body and its `ETag`, and revalidate with
`If-None-Match`. When the context changes, drop the tag together with the cache and evaluate again: a tag of one context never
validates a context whose answer differs, so the old tag only gets a `200` and saves nothing.
The official OFREP web provider works this way; see [what the official providers do](#what-the-official-providers-do).

### Cacheable results (single evaluation)

1. Evaluate the flag. If the metadata has `semaphore_cacheable` or `gofeatureflag_cacheable` set to `true`, store the
   result under the cache key and serve it without a request.
2. Keep it until a change event arrives for the flag set, or until the SDK drops the entry for its own reasons (size,
   context change). While the stream is down, or when there is none, also drop it after a maximum age (steps 4 and 5 of
   the [sequence](#sequence)).
3. On a change event, the SDK does not know which flag changed. Mark every cached entry stale, and re-evaluate each one
   when it is next used. The single evaluation has no `ETag`, so a revalidation is a full evaluation.

If an SDK would rather revalidate than re-evaluate, it can poll `GET /v1/flag/change` with `If-None-Match`: the body maps
every flag to a hash, so the client knows which flags changed and can drop only those entries. This is the way the
GO Feature Flag providers detect a change (see below).

### Results that are not cacheable

A result without the marker can differ at the next evaluation with no change of the flag file: the time moved (a
scheduled step, an experimentation window, a progressive ramp) or a store changed (a dynamic segment). No event of the
stream announces such a change, because nothing was published. Choose one of two ways, and choose per flag:

- **Re-evaluate on each use.** It is correct by construction. Choose it when the value gates something that must be
  right (a kill switch, access to a feature), or when the evaluation is rare.
- **Hold it for a short TTL.** Choose it when the evaluation is frequent and the cost is the request, not the answer.
  The right TTL is the time the application can live with a stale value for this flag. The relay gives no number: it
  does not say when the next step of a rollout is due. A progressive ramp moves slowly, so a TTL of the order of the
  polling interval of the application is enough; a scheduled step is a time the operator knows, and an SDK cannot read it.
  Whatever the TTL, a change event for the flag set ends it early.

Never cache a result that failed (`errorCode` set), whatever the marker says: the relay does not mark one cacheable.

### Bulk evaluation (no marker)

The bulk answer does not say which flag is time dependent, and the tag covers all of them. A client-side provider
therefore revalidates on a schedule even when no event arrives. The cost is one request answered with `304` and no body.
It never exceeds what the polling interval allows, and the interval is the staleness the application accepts for a flag
that changes with time. The stream is an optimisation on top of polling, not a replacement for it.

## Sequence

### 1. Start-up

Evaluate in bulk (a client-side provider) or evaluate on demand (a server-side provider). Keep the `ETag`. Read
`eventStreams` from the bulk answer and connect to the first entry of type `sse`. The stream URL is only in the bulk
answer: a server-side provider that evaluates one flag per call makes one bulk request (any context, `{"context":{}}`
is valid) to learn it, or is configured with the URL.

A change published between the bulk request and the moment the stream is connected is lost: a new connection without
`Last-Event-ID` gets no event for what happened before it. Once the stream is connected, a client MUST send one
conditional request (the same as in step 2) before it trusts the cache: a `304` confirms it, a `200` is the change it
missed. A server-side provider marks its cached entries stale at
that point.

```http
POST /ofrep/v1/evaluate/flags HTTP/1.1
Content-Type: application/json
X-API-Key: example-key-web

{"context":{"targetingKey":"user-123"}}
```

```http
HTTP/1.1 200 OK
Content-Type: application/json
Etag: "293-5f7da2a4ee57439457bd9c365c048511fd4c8872"

{"flags":[{"key":"checkout-banner","value":true,"reason":"STATIC","variant":"shown"},{"key":"holiday-promo","value":true,"reason":"STATIC","variant":"on"}],"eventStreams":[{"type":"sse","url":"http://127.0.0.1:1051/stream/v1/sse/flag/change?apiKey=example-key-web","inactivityDelaySec":120}]}
```

### 2. Steady state

Serve from the cache. Poll with the stored tag when the schedule says so (see above). Nothing changed:

```http
POST /ofrep/v1/evaluate/flags HTTP/1.1
Content-Type: application/json
X-API-Key: example-key-web
If-None-Match: "293-5f7da2a4ee57439457bd9c365c048511fd4c8872"

{"context":{"targetingKey":"user-123"}}
```

```http
HTTP/1.1 304 Not Modified
Etag: "293-5f7da2a4ee57439457bd9c365c048511fd4c8872"
```

`304` means "keep the cache". Keep the tag too.

Run one refetch at a time for a flag set. An event that arrives while a refetch is in flight can name a configuration
that the answer being received does not have: when that refetch ends, run another one (with the values of the newest
event) instead of taking the answer as current. The refetch carries `flagConfigEtag`, so the relay never answers it from
an older configuration than the event named; a change that is published after the answer is announced by its own event.

### 3. A change

An operator publishes a new generation. The stream sends the event shown above. Refetch with the previous tag and the
two values of the event:

```http
POST /ofrep/v1/evaluate/flags?flagConfigEtag=4d03adc000220cbd&flagConfigLastModified=1795939141 HTTP/1.1
Content-Type: application/json
X-API-Key: example-key-web
If-None-Match: "293-5f7da2a4ee57439457bd9c365c048511fd4c8872"

{"context":{"targetingKey":"user-123"}}
```

```http
HTTP/1.1 200 OK
Content-Type: application/json
Etag: "295-6171e3600b857f094bbac50f47b9abc103c9c4c6"

{"flags":[{"key":"checkout-banner","value":false,"reason":"STATIC","variant":"hidden"},{"key":"holiday-promo","value":true,"reason":"STATIC","variant":"on"}],"eventStreams":[{"type":"sse","url":"http://127.0.0.1:1051/stream/v1/sse/flag/change?apiKey=example-key-web","inactivityDelaySec":120}]}
```

Replace the cache and the tag. `304` is a normal answer to this request too: the change did not alter the result for this
context. Sending the same request again, with the new tag, is answered the same way:

```http
HTTP/1.1 304 Not Modified
Etag: "295-6171e3600b857f094bbac50f47b9abc103c9c4c6"
```

A server-side provider that holds single results marks them stale on the event instead (see
[cacheable results](#cacheable-results-single-evaluation)).

### 4. The stream drops

The relay does not replay events, it tells the client where it stands: a reconnecting client that sends
`Last-Event-ID` gets one event if its flag set moved (see [resume](#resume-with-last-event-id)). When the connection
ends, or the client sees no event for the `inactivityDelaySec` it was told (the heartbeat comments are lines of the
stream, but the `EventSource` of a browser does not deliver them; with no `inactivityDelaySec` the client picks its own
bound), do these things:

1. While the stream is down, a cacheable single result is no longer safe to hold without bound: give every entry a
   maximum age (the polling interval of the application) and re-evaluate an entry that is older. A client-side provider
   polls with the stored tag, at the polling interval, so that the cache is never older than the interval. This is the
   same request as in step 2.
2. Reconnect to the stream URL, with a delay that grows between attempts and a random part, so that the clients of a
   relay that restarted do not come back at the same moment. The relay sends a `retry:` hint, a delay within a window for each connection; a refused stream (`503`) carries a `Retry-After`.

After the reconnection, a client that did not send `Last-Event-ID` MUST refetch before it trusts the cache again: an
event may have been lost in the gap, and the relay cannot tell it. A client that sent the id of its last event is told
by the relay: it refetches when it gets an event, and the cache is current when it gets none (see
[resume](#resume-with-last-event-id)).

A client-side provider sends one conditional request: `304` costs almost nothing, and a `200` is the change that the
lost event announced. A server-side provider has no tag for single results: it marks every cached entry stale, as for
an event. Then stop polling at the fast rate.

### 5. Poll only, with no stream

A client that cannot hold a connection (or a relay without `server.ofrepEventStream`: then `eventStreams` is absent)
runs step 2 on its own, with the interval as the only bound of staleness. The same request, the same `304`. A server-side
provider with no stream has no event to end an entry: it gives every cached single result a maximum age and re-evaluates
after it, even when the marker is present. For a client
that evaluates in process, `GET /v1/flag/change` is the cheap form of the question "did anything change": it returns
the flag hashes, and `304` when none did.

```http
GET /v1/flag/change HTTP/1.1
X-API-Key: example-key-web
```

```http
HTTP/1.1 200 OK
Content-Type: application/json
Etag: "85-8be9d720345ac7fde8b5aa3d420c3c72fcdff8a9"

{"flags":{"checkout-banner":1607524435,"holiday-promo":347590374},"hash":3849446701}
```

## What the official providers do

The suites in `openfeature/provider_tests/` run the official providers against a real relay (see
[client compatibility](../relay-proxy/client-compatibility.md)).

- The OFREP web provider (`@openfeature/ofrep-web-provider`) evaluates in bulk, sends `If-None-Match`, polls, and follows
  the stream that the bulk answer advertises. On an event it refetches with `flagConfigEtag` and `flagConfigLastModified`
  from the event and its last tag (`openfeature/provider_tests/ofrep-js-web/provider.test.js`).
- The OFREP providers for Go, JavaScript server, Java, .NET and Python evaluate one flag per call. They send no
  conditional request and follow no stream.
- The GO Feature Flag providers for Go, JavaScript server, Java and .NET evaluate in process from
  `POST /v1/flag/configuration` and detect a change by polling `GET /v1/flag/change`. The web provider uses
  `POST /v1/allflags` with the WebSocket or SSE stream.
- The suites assert that the legacy key `gofeatureflag_cacheable` is in the metadata of the evaluations (with
  `evaluation.disableSemaphoreMetadata: true`, the setting those suites use). They do not assert that a provider caches
  on it.

## What is not there yet

These belong to later parts of [issue #12](https://github.com/BlackbirdWorks/semaphore/issues/12). Do not build on
them:

- **The API key in a header for the streams.** Both streams read the key from the `apiKey` query parameter only, and the
  advertised URL contains it. The relay masks the parameter in its access logs; a proxy in front of it may not.
- **A flag-set version in the event.** The payload has `type`, `etag` and `lastModified`. It names no changed flag and
  has no version counter that a client could compare to know that it missed an event.
- **A flag-level marker in the bulk answer.** The bulk evaluation sends no `semaphore_cacheable`, and the single
  evaluation sends no `ETag`: the marker and the conditional request are on different endpoints.
- **A reconnection delay hint** from the relay, and a limit of connections per replica.
