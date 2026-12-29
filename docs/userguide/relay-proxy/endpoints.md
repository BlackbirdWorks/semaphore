# Endpoints

The relay has two listeners. The main (`api`) listener serves what client SDKs call. The optional `ops` listener serves
admin, monitoring and the profiler. Define it in the [bootstrap file](bootstrap-config.md#server) with `role: ops`.

```shell
curl -s -X POST http://localhost:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'Content-Type: application/json' -H 'X-API-Key: <your-api-key>' \
  -d '{"context": {"targetingKey": "user-123"}}'
```

An API key goes in the `X-API-Key` header or as `Authorization: Bearer <your-api-key>`. A flag set without
keys needs none, see [public flag sets](public-flag-sets.md). A wrong key answers `401`.

## Main listener

The main listener serves OFREP, the health and the probes. Two switches add more routes:

| Setting | Routes it serves | Default |
|---|---|---|
| none | OFREP, health and probes | always |
| `server.inProcessEvaluation: true` | the GO Feature Flag routes | off |
| `server.streams.sse.enabled: true`, `server.streams.websocket.enabled: true` | the [change streams](#change-streams) | off |

A route that is off answers `404`, like any path that does not exist.

"Key" is the API key of the flag set (none needed when the flag set is public).

| Method and path | Use | Auth | Served |
|---|---|---|---|
| `POST /ofrep/v1/evaluate/flags/{key}` | OFREP evaluation of one flag | Key | always |
| `POST /ofrep/v1/evaluate/flags` | OFREP evaluation of all flags | Key | always |
| `GET /health`, `/livez`, `/readyz`, `/startupz` | Health and probes | None | always |
| `POST /v1/feature/{flag_key}/eval` | Evaluate one flag | Key | in-process evaluation |
| `POST /v1/allflags` | Evaluate all flags | Key | in-process evaluation |
| `POST /v1/data/collector` | Send evaluation and tracking events to the exporters | Key | in-process evaluation |
| `GET /v1/flag/change` | Hash of the current flags, for cheap change detection | Key | in-process evaluation |
| `POST /v1/flag/configuration` | The flag configuration, for in-process providers | Key | in-process evaluation |

GO Feature Flag providers use the `/v1` routes, so set this for them:

```yaml
server:
  inProcessEvaluation: true
```

- New clients use OFREP and need no switch.
- `POST /v1/flag/configuration` hands the flags with their targeting rules to the client. Its body is at most 1 MiB.
- With the switch off, the start log says what has no effect:
  - `server.collector` is not applied.
  - `feature` exporters get the events of the relay's own evaluations only.
  - `tracking` exporters receive nothing: tracking events arrive only through `POST /v1/data/collector`.

`inProcessEvaluation` is a boolean, or an object that also sets the bounds of the segments that the answer writes into the
rules (see [in-process providers](#in-process-providers)):

```yaml
server:
  inProcessEvaluation:
    enabled: true
    maxInlinedSegmentSize: {ids: 2000, bytes: 128KiB}   # per segment; defaults 1000 ids, 64KiB; at most 10000 ids, 1MiB
    maxInlinedFlagBytes: 512KiB                         # per flag; default 256KiB; at most 4MiB
    maxInlinedFlagSetBytes: 16MiB                       # per flag set; default 8MiB; at most 64MiB
```

### In-process providers

An in-process provider evaluates the flags itself, with the evaluator of GO Feature Flag.

| Feature | Works in-process | Reason or note |
|---|---|---|
| Boolean, string, number and object flags | yes | Served unchanged |
| Targeting by query | yes | Served unchanged |
| Default rule after targeting rules | yes | Same value; reason is `DEFAULT` in-process and `TARGETING_MATCH` on the relay |
| Percentage, progressive and scheduled rollouts | yes | Same percentage buckets on 32-bit and 64-bit clients |
| Experimentation windows | yes | Running, ended and pending windows match the relay |
| Integers in the 32-bit range (`-2147483648` to `2147483647`), floats with a fraction, and numbers in object or array variations | yes | On a 32-bit client build, comparing a rule literal against a wide context attribute (such as `n gt 2147483647` with `n = 2147483648`) can still miss |
| Float context value compared with an integer rule literal | differs | The relay compares exact numeric values (`5.5 eq 5` is `false`); GO Feature Flag's in-process evaluator truncates floats (`5.5 eq 5` is `true`) |
| Integers outside the 32-bit range (variation value or rule literal) | no | `DISABLED`; `metadata.semaphore_in_process_refused` starts with `the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), which an in-process client built for 32 bits reads wrongly; evaluate it on the relay; the number is in: ...` |
| Static and `snapshot` segments within bounds, on a keyed flag set | yes | Members are written into rules as `(attr in [...])`; snapshots follow refreshes |
| Static or `snapshot` segments above a bound, or with ineligible members or rules | no | `DISABLED`; metadata starts with `the flag uses segments that an in-process provider cannot evaluate and that cannot be written into its rules: ...; evaluate it on the relay` |
| Unserved `snapshot` segment (not loaded yet or ineligible) | no | `DISABLED`; metadata is the inline refusal above (when not loaded yet) or `the flag uses a snapshot segment, which an in-process provider cannot evaluate; evaluate it on the relay` |
| `lookup` segments | no | `DISABLED`; metadata is `the flag uses a lookup segment, which needs remote evaluation (an in-process provider cannot ask the store); evaluate it on the relay` |
| Unresolved segments | no | `DISABLED`; metadata is `the flag uses segments, which an in-process provider cannot evaluate; evaluate it on the relay` |
| Segments in a public flag set (no API keys) | no | `DISABLED`; metadata is `the flag uses segments and is in a public flag set (a flag set without an API key): the segment members are never written into its rules; evaluate it on the relay` |
| Segment named only in a disabled rule | same as an active rule | A scheduled step can enable the rule later |

- **Segment inlining:** static and `snapshot` segments are rewritten into the rules sent to in-process providers.
  - Each `segment("name")` term becomes a list check on the same attribute, such as `targetingKey in ["alice","bob"]`.
  - Scheduled steps are rewritten too, so the provider needs no store and no `segment` function.
  - Inlined flags keep `segments` and `requiresServerEvaluation: false`; their tag follows the members.
  - **Privacy:** every holder of the flag set's API key receives the members of every inlined static or snapshot segment.
  - Public flag sets (no API keys) never get members inlined, and `lookup` segments are never sent.
  - Leave `server.inProcessEvaluation` off if segment members must not leave the relay.
- **Snapshot segments:** a snapshot is written with the members the relay holds now.
  - A refresh with new members rebuilds the flag sets, updates the ETag, and sends a WebSocket change notice.
  - A refresh with the same members changes nothing.
  - Before the first pull, the flag is refused rather than served with an empty segment.
  - After a pull, a failing store keeps the held members in place, matching the relay.
  - On start, `/readyz` waits for needed snapshot pulls up to `startTimeout`, even with `segments.waitForStores: false`.
  - That wait skips stores that failed their first dial and flags refused for another reason (public set, lookup segment).
  - Connections with `startup: wait` fail the start at `startTimeout`; `startup: skip` (the default) does not hold the relay.
  - A flag set loaded after the relay is ready does not make `/readyz` unready again.
  - A snapshot is not inlined when `onError` is not `notMember`, `segments.resolver.default.normalize` is `trimLower`, or a member exceeds `segments.resolver.maxIdBytes`.
- **Inlining bounds:** members are written only within the configured limits.
  - `maxInlinedSegmentSize`: defaults `1000` ids and `64KiB` of ids per segment.
  - `maxInlinedFlagBytes`: default `256KiB` written into the rules of one flag.
  - `maxInlinedFlagSetBytes`: default `8MiB` written across one flag set; later flags in key order are refused.
- **Ineligible members and rules:** a flag is refused instead of inlined when any check fails.
  - A member contains a quote, backslash, control character, or invalid UTF-8.
  - A member is spelled as a number (`42`, `42.5`, `1e3`), because the relay and query language read numbers differently.
  - A segment test targets a nested attribute (such as `user.id`), because the query language reads maps only.
  - The rule uses JSON Logic, or the rewritten rule exceeds query-language limits.
  - A rule with a segment test holds a carriage return inside a quoted value.
  - A disabled rule with a segment test is not accepted by the query language.
  - The refusal reason says why and never names a member.
- **32-bit number boundary:** the route refuses integers outside `-2147483648` to `2147483647`.
  - Why: 32-bit in-process builds (including the WebAssembly module) wrap integer variations (`2147483648` becomes `-2147483648`) and can miss comparisons.
  - Even for a 32-bit literal, a 32-bit build can miss a comparison against a wide context attribute (for example `n gt 2147483647` with `n = 2147483648`).
  - Because the route cannot tell the client's width, it refuses affected flags for every in-process client.
  - The check runs at load time over variations, rules, the default rule, and scheduled steps (`gt`, `ge`, `lt`, `le`, `eq`, `ne`, `in`).
  - It names where the number sits (for example `variation "big"`, `rule 0`, or `the default rule`), never the number itself.
  - Digits in attribute names (`sku-3000000000`) and version literals (`1.2.3000000000`) are ignored.
  - Fractional floats are served; whole-number floats (`1.5e10`, `15000000000.0`, `1e10`) count as integers because the wire form cannot tell them apart.
  - Numbers inside object or array variations are served because every client reads them as floats.
- **Refused flag shape and updates:** refusals apply per flag and leave other flags usable.
  - Refused flags are served with `disable: true`, no rules, and `metadata.semaphore_in_process_refused` set to the reason.
  - They keep `segments` and `requiresServerEvaluation` (`true` for uninlined dynamic segments, unresolved segments, or public sets).
  - The application receives its code default with the reason `DISABLED`.
  - The relay logs one warning per applied load with the count of refused flags in the reloaded flag sets.
  - With `server.inProcessEvaluation` on, WebSocket change notices carry the same inlined or refused form on both sides of an update.
  - A flag that gains or loses a segment rule is reported as an update.
  - OFREP and the other remote evaluation endpoints are unaffected; evaluate refused flags there.

An evaluation body is at most 64 KiB by default (`server.evaluation.maxBodySize`). A larger body gets `413` on the relay proxy API and `400` on OFREP.

A web page of any origin can call the main listener (no cookies are granted). A script can read `ETag` (send it back
in `If-None-Match` to get a `304` from a bulk evaluation) and `Retry-After` (on a stream the replica refuses with `503`)
besides the headers every browser can read.

## Event collector

`POST /v1/data/collector` is served with `server.inProcessEvaluation: true`. It takes the events that a client or an SDK sends. The relay keeps an evaluation event only when
its flag is one of the flags of the flag set of the caller (the flag set of its API key, or the public flag set when it
sends none). It drops the other evaluation events, counts them in `semaphore_events_dropped_total{reason="not_public"}`,
and does not count them in `ingestedContentCount` of the answer. The answer is the same whether the flag exists in
another flag set or not. A tracking event has no flag key and is kept. The limits `server.collector.maxBodySize` and
`server.collector.maxEvents` apply, and `server.collector.maxInFlightSize` bounds the bodies being decoded at one time (`503`), see [bootstrap settings](bootstrap-config.md).

## Change streams

A client can follow flag changes instead of polling. The key selects the flag set, so open one connection for each
flag set.

| Transport | Path |
|---|---|
| WebSocket | `/stream/v1/ws/flag/change` |
| Server-sent events | `/stream/v1/sse/flag/change` |

Send the key in `X-API-Key` or as a bearer token. A browser `EventSource` cannot set headers: use the `apiKey` query
parameter. A server-sent event carries an `id`. After a reconnect, send it as `Last-Event-ID`.

### Switch a transport on

Both transports are off unless you turn them on: a relay whose clients only poll serves no stream at all. Each
transport has a block of its own:

<!-- full-example -->
```yaml
version: 2
connections:
  control: {type: file, path: /srv/control}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
server:
  streams:
    sse: {enabled: true}
    websocket: {enabled: false}
```

A transport that is off has no route: its paths answer `404` like any unknown path, the OpenAPI document does not list
them and the relay starts nothing for it (no worker, no metric series). The WebSocket switch also covers the
`/ws/v1/flag/change` path. `sse.publicUrl` makes the OFREP bulk answers advertise the SSE stream, so it needs
`sse.enabled: true`: without it the relay refuses to start. Restart the relay to change a switch.

A stream setting that has no effect is named in the start log:

- With both streams off: every other `server.streams` setting.
- `allowedOrigins` while the WebSocket stream is off.
- `sse.inactivityDelaySec` while the SSE stream is off or `sse.publicUrl` is not set.

The advertised URL carries the caller's API key in its query, so the key appears in the access logs of proxies in front
of the relay.

### Limits for each caller

One caller cannot take every stream. `server.streams.maxConnectionsPerKey` limits the streams of one API key
(default: half of `maxConnections`, at least 1; none when `maxConnections` is `0`).
`server.streams.maxAnonymousConnections` limits all callers without a key together (default: a quarter, at least 1; none
when `maxConnections` is `0`). `0` turns a limit off. With `maxConnections: 10000` the defaults are 5,000
for each key and 2,500 without a key.

```yaml
version: 2
connections:
  control: {type: file, path: /srv/control}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
server:
  streams:
    sse: {enabled: true}
    maxConnections: 10000
    maxConnectionsPerKey: 8000
    maxAnonymousConnections: 500
    allowedOrigins:
      - https://app.example.com
```

A caller over its limit gets `503` with `Retry-After`, as for the cap. The body says `Too many open streams for this
caller, retry later`. The refusal adds to `semaphore_streams_refused_total` with the reason `key_cap` or
`anonymous_cap`, and the log line carries `capPerKey` and `capAnonymous`. A relay without API keys has only the cap.

Raise the limit when one key serves a large fleet, or when a public flag set has many clients that send no key. Each of
them holds one stream.

### WebSocket guards

- A browser may open the WebSocket stream only from the origin of the relay. List other origins in
  `server.streams.allowedOrigins` (`scheme://host[:port]`). A request with no `Origin` header, such as a server or a
  mobile app, is not affected. A web app on another origin gets a refusal until you add its origin.
- The relay knows its own scheme only for a connection that is TLS. Then the origin must be `https`.
  - When the relay receives plain HTTP, also behind a TLS-terminating proxy, it accepts both `http` and `https`
    origins with its own host.
- A client may send a data message of at most 512 bytes. A larger one closes the connection with code `1009`.
- The change message carries the flag definitions only with `server.inProcessEvaluation: true`. Without it the message
  names the flags: `{"deleted":{"a":{}},"added":{},"updated":{"b":{}}}`. A client that needs the definitions must refetch
  them. The SSE stream says only `refetchEvaluation`.

### Server timeouts

The listeners use fixed timeouts, not settings: 10 seconds to read the request headers, 120 seconds idle between two
requests on one connection, and (API listener only) 60 seconds to write an answer that is not a change stream. The ops
listener has no write timeout, so a long answer such as a profile can finish. The idle time is above the
60 seconds that most load balancers keep a connection, so a client that polls does not reconnect for each request.

## Cache headers

Every answer of the main listener but the health and probe endpoints (`/health`, `/livez`, `/readyz`, `/startupz`)
carries `Vary: Authorization, X-API-Key, Origin`. The health and probe answers do not list `Authorization` or
`X-API-Key` in `Vary`, and they send `Cache-Control: no-store`, whatever the request holds.
The rest of this section is about the other answers. An answer to a request with a
credential, or any answer when the relay requires keys, also carries `Cache-Control: private, no-store`. A relay without
keys, asked without a credential, gives a public answer and sends no `Cache-Control`. A change stream keeps
`Cache-Control: no-cache`. The admin API and the manifest on the ops listener always send `private, no-store`. `ETag`
and `If-None-Match` work as before.

## Ops listener

| Method and path | Use | Auth |
|---|---|---|
| `POST /admin/v1/flags/validate` | Check a flag file (YAML, JSON or TOML) without serving it | Admin key |
| `POST /admin/v1/retriever/refresh` | Look at the flag sources now | Admin key |
| `GET /admin/v1/usage/{flagSet}/flags` | Usage totals per flag, from a usage exporter's store | Admin key |
| `GET /admin/v1/usage/{flagSet}/flags/{flagKey}` | Usage of one flag | Admin key |
| `GET /admin/v1/usage/{flagSet}/last-used` | When each flag was last used | Admin key |
| `GET /admin/v1/usage/{flagSet}/unused` | Flags with no use in the period | Admin key |
| `GET /info` | Status of the relay | None |
| `GET /metrics` | Prometheus metrics, when `observability.metrics.enabled` is true | None |
| `GET /openfeature/v0/manifest` | OpenFeature flag manifest for tooling | Key |
| `GET /debug/pprof/` | Go profiler, when `server.ops.pprof.enabled` is true | None |
| `GET /swagger/index.html` | [API document and Swagger UI](#swagger), when `server.ops.swagger.enabled` is true | None |
| `GET /health`, `/livez`, `/readyz`, `/startupz` | The same probes as on the main listener | None |

Keep the ops listener on a private address: `/info` and `/metrics` need no key. See [security](security.md).

In `/info`, `config.flagSources` shows `passes` (looks started) and `passesSeen` (looks the relay finished handling; when
equal, none is still being handled), and for a running pass `runningSince` and `attempts`. A `kubernetesConfigMap`
connection with a watch shows `staleReads`: reads refused because they answered an older `resourceVersion`.

The ops listener sends no CORS headers: a web page on another origin can not read its answers, so a page on any website
can not read `/metrics`, `/info` or the profiler of a relay that the visitor's browser can reach. Call it from `curl`,
a scraper or the Swagger UI the listener serves itself. The listener also answers `403` to a request that the browser
marks as sent by a page of another site (`Sec-Fetch-Site: cross-site`), whatever the method, so such a page can not make
it run work such as a profile either. Clients that send no such header (`curl`, Prometheus, probes) are not affected. A link from another site to
the ops listener is refused too: open the address directly in the browser. Browsers send this header only to `https`
addresses and to `localhost`, so the guard works when the ops listener serves TLS or is on loopback; on a cleartext
listener at a network address it does nothing, so keep that listener private.

```shell
curl -s -X POST -H "X-API-Key: $SEMAPHORE_ADMIN_KEY" http://localhost:1032/admin/v1/retriever/refresh
curl -s -X POST -H "X-API-Key: $SEMAPHORE_ADMIN_KEY" -H 'Content-Type: application/yaml' \
  --data-binary @checkout.yaml http://localhost:1032/admin/v1/flags/validate
```

## Swagger

The ops listener can serve the OpenAPI document and a Swagger UI. The main listener never serves them.

```yaml
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: "127.0.0.1:1032", role: ops}
  ops:
    swagger:
      enabled: true
      publicUrl: https://flags.example.com   # where clients reach the main listener
```

- The document lists the routes that are on.
- With `publicUrl`, "Try it out" sends client operations to that address, and the page may call its own address and
  that one only. Without it, their descriptions name the main
  listener, and "Try it out" on them answers `404`.
- The main listener accepts browser calls from any origin, so no other setting is needed. Send the API key as usual.
- An ops page served over HTTPS can not call a plain HTTP `publicUrl`: the browser blocks it.

Accepted `publicUrl` forms, for example `https://flags.example.com:8443`:

- `http` or `https`, then a DNS name or an IPv4 address, then an optional port from 1 to 65535 and an optional path.
- A name holds ASCII letters, digits, hyphens and dots, with no dot at the end. Write an internationalised name in
  punycode (`xn--...`).
- Refused: an IPv6 address, an underscore, `user:<password>@`, a query and a fragment.
  - Why: the address goes into the page's content security policy, which can not name them or must not hold them.

## Limits

- Without an `ops` listener, ops paths on the main port answer `404`.
- An admin key does not evaluate flags (it answers `401`, as an unknown key does), and an API key never opens an admin path.
- A flag set key opens one flag set only.
- Bodies over the limits of `server.validateFlags` and `server.collector` get `413`.

Next: [probes and metrics](probes-and-metrics.md) and [security](security.md).
