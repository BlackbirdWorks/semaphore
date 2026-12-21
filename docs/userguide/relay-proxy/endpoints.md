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

"Key" is the API key of the flag set (none needed when the flag set is public).

| Method and path | Use | Auth |
|---|---|---|
| `POST /ofrep/v1/evaluate/flags/{key}` | OFREP evaluation of one flag | Key |
| `POST /ofrep/v1/evaluate/flags` | OFREP evaluation of all flags | Key |
| `POST /v1/feature/{flag_key}/eval` | Evaluate one flag (legacy API) | Key |
| `POST /v1/allflags` | Evaluate all flags (legacy API) | Key |
| `POST /v1/data/collector` | Send evaluation and tracking events to the exporters | Key |
| `GET /v1/flag/change` | Hash of the current flags, for cheap change detection (legacy API) | Key |
| `POST /v1/flag/configuration` | The current flag configuration, for in-process providers of GO Feature Flag (legacy API, off by default) | Key |
| `GET /health`, `/livez`, `/readyz`, `/startupz` | Health and probes | None |

The legacy API is the one of the earlier relay proxy that existing clients call. New clients use OFREP.

`POST /v1/flag/configuration` hands the flags with their targeting rules to the in-process providers of GO Feature Flag.
It is not part of OFREP, so the relay proxy does not serve it unless you turn it on (a request gets the `404` of any
route that is not there). Its body is at most 1 MiB.

```yaml
server:
  inProcessEvaluation: true
```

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

| Feature | Works in-process |
|---|---|
| Boolean, string, number and object flags | yes |
| Targeting by query | yes |
| Percentage, progressive and scheduled rollouts | yes |
| Integers inside the 32-bit range (-2147483648 to 2147483647), and floats with a fraction | yes |
| An integer outside the 32-bit range, as a variation value or as a number in a query | no (served disabled, reason in metadata) |
| Static segments (`segment(...)` in a rule) within the bounds below | yes (the members are written into the rules) |
| Static segments above a bound, dynamic (`lookup`, `snapshot`) or unresolved segments | no (served disabled, reason in metadata) |
| Segment named only in a disabled rule | same as any other rule (a scheduled step can enable the rule) |

- A flag that uses only static or snapshot segments is served with the members written into its rules: each `segment("name")` term becomes a test of the same attribute against the list of ids, such as `targetingKey in ["alice","bob"]`. This covers the rules of the flag and of its scheduled steps. The in-process provider needs no store and no `segment` function, and answers as the relay does. With `server.inProcessEvaluation` on, the segment members of every inlined (static or snapshot) segment are sent only to the clients that hold the API key of that flag set. A flag set without API keys is public and never gets members inlined: its flags that use segments are served in the refused form below. Lookup segments are never sent: their members stay in the store. **Privacy:** every holder of a key of the flag set receives the member list of each eligible static or snapshot segment in the answer, and a client can ask for it at any time. Keep the flag set's key as private as the data of its segments, and leave `server.inProcessEvaluation` off if those members must not leave the relay (a flag set without keys is not affected: its members are never inlined, but it also cannot use in-process providers for flags with segments). The flag keeps `segments` (the names) and `requiresServerEvaluation: false`, and its tag follows the members, so a change of a member is a change of the flag. OFREP and the other evaluation endpoints are not affected.
- A snapshot segment is written with the members that the relay holds now:
  - When a refresh brings other members, the flag sets that use the segment are built again, the tag changes and the websocket change notice goes out, as for any change of a flag. A refresh with the same members changes nothing.
  - With `server.inProcessEvaluation` on, `/readyz` also waits for the snapshot segments that the flags of the served flag sets need inlined: the relay is ready once each has completed its first pull and the flag sets are built with its members, so the first configuration answer after ready already carries them. It also holds with `segments.waitForStores: false`: that setting only skips the wait for the first dial of the segment stores, the snapshot segments are part of the flags when in-process evaluation is on. The wait ends at `startTimeout`, and does not apply to a segment whose store failed its first dial or whose flags are refused for another reason (a public flag set, a lookup segment). A connection with `startup: wait` fails the start at `startTimeout` as before, and one with `startup: skip` (the default) does not hold the relay. A flag set that is loaded later and uses a snapshot segment that is not loaded yet does not make a ready relay unready: readiness is about the start.
  - Before the first pull the flag is served in its refused form, never with an empty segment. After a pull, a store that is down leaves the held members in place, as on the relay.
  - A snapshot segment is not written when its `onError` is not `notMember`, when the relay normalizes its ids (`segments.resolver.default.normalize: trimLower`), or when a member is longer than `segments.resolver.maxIdBytes`.
- The members are written only within bounds, which are the settings `maxInlinedSegmentSize` (default at most 1000 ids and 64 KiB of ids for each segment), `maxInlinedFlagBytes` (default at most 256 KiB written into the rules of one flag) and `maxInlinedFlagSetBytes` (default at most 8 MiB written into the rules of all the flags of one flag set), shown above. Past the last bound, the flags that come later in the order of their keys are served in the refused form.
- A flag is served in the refused form below, not inlined, when a segment is above a bound; a member holds a quote, a backslash, a line break or another control character, or text that is not valid UTF-8; a member is spelled as a number (`42`, `42.5`, `1e3`: the relay and the query language read the numbers of a context differently); a segment test is on a nested attribute such as `user.id` (the relay reads the typed objects of a context through their JSON form, the query language reads maps only); the rule is a JSON Logic query; or the rewritten rule is over a limit of the query language. The reason in the metadata says which and never names a member. The refusal is always safe: the flag evaluates on the relay as before.
- A flag that uses a lookup segment, a snapshot segment that cannot be written, or a segment that no source defines, or is in a public flag set, or is refused as above, is served disabled, without rules, with `metadata.semaphore_in_process_refused` set to the reason. The reason says what the flag needs: for a lookup segment, that it needs remote evaluation ("the flag uses a lookup segment, which needs remote evaluation (an in-process provider cannot ask the store); evaluate it on the relay"); for a snapshot segment, "the flag uses a snapshot segment, which an in-process provider cannot evaluate; evaluate it on the relay"; for a static set that cannot be written into the rules, "the flag uses segments that an in-process provider cannot evaluate and that cannot be written into its rules: the cause; evaluate it on the relay". The application gets its code default with the reason `DISABLED`. Every other flag of the flag set is served as usual.
- A flag that holds an integer outside the 32-bit range is served disabled in the same way, and the reason names where the number is, not the number (for example `the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), which an in-process client built for 32 bits reads wrongly; evaluate it on the relay; the number is in: variation "big"`; a query says `rule 0` or `the default rule` in its place). The in-process module is built for a 32-bit target: it reads an integer variation above 2147483647 or below -2147483648 wrongly (2147483648 becomes -2147483648), and a comparison with such a number in a query can miss. The route cannot tell the width of the client, so it refuses the flag for every in-process client. The check covers the value of every variation, the numbers in the queries of the rules, the default rule and the scheduled steps (`gt`, `ge`, `lt`, `le`, `eq`, `ne`, `in`; the digits of an attribute name such as `sku-3000000000`, and the parts of a version literal such as `1.2.3000000000`, are no numbers: every client reads a version part as a 64-bit number), and happens when the flags are loaded. A number with a fraction is read the same on both sides and is served. A number with no fraction (`1.5e10`, `15000000000.0` and `1e10` alike) cannot be told from an integer in the answer, so it counts as one. A number inside an object or an array variation does not count: every client reads it as a float, and the integration tests check it on a 32-bit build. The change notices of the websocket stream show such a flag in the same refused form as this route. The flag evaluates as before over OFREP and the other endpoints.
- A refused flag keeps `segments` (the names) and `requiresServerEvaluation` (`true` when a segment is dynamic or unresolved, or the flag set is public), which say why.
- The relay logs one warning for each applied load with the number of such flags in the flag sets that load rebuilt. OFREP and the other evaluation endpoints are not affected: the flag evaluates there as before.
- With `server.inProcessEvaluation` on, the websocket change notice carries the flag definitions. A flag whose rules name a segment has the same form there as on the configuration route: the members written into the rules, or, for a flag that cannot be inlined, the refused form (disabled, without rules, with the reason in `metadata.semaphore_in_process_refused`), on both sides of an update; the other flags keep their full body. A flag that gains or loses a segment rule is an update.
- Evaluate flags that use dynamic segments, or static segments above a bound, with a remote provider.

An evaluation body is at most 64 KiB by default (`server.evaluation.maxBodySize`). A larger body gets `413` on the relay proxy API and `400` on OFREP.

A web page of any origin can call the main listener (no cookies are granted). A script can read `ETag` (send it back
in `If-None-Match` to get a `304` from a bulk evaluation) and `Retry-After` (on a stream the replica refuses with `503`)
besides the headers every browser can read.

## Event collector

`POST /v1/data/collector` takes the events that a client or an SDK sends. The relay keeps an evaluation event only when
its flag is one of the flags of the flag set of the caller (the flag set of its API key, or the public flag set when it
sends none). It drops the other evaluation events, counts them in `semaphore_events_dropped_total{reason="not_public"}`,
and does not count them in `ingestedContentCount` of the answer. The answer is the same whether the flag exists in
another flag set or not. A tracking event has no flag key and is kept. The limits `server.collector.maxBodySize` and
`server.collector.maxEvents` apply, see [bootstrap settings](bootstrap-config.md).

## Change streams

A client can follow flag changes instead of polling. The key selects the flag set, so open one connection for each
flag set.

| Transport | Path |
|---|---|
| WebSocket | `/stream/v1/ws/flag/change` |
| Server-sent events | `/stream/v1/sse/flag/change` |

Send the key in `X-API-Key` or as a bearer token. A browser `EventSource` cannot set headers: use the `apiKey` query
parameter. A server-sent event carries an `id`. After a reconnect, send it as `Last-Event-ID`.

### Switch a transport off

A relay whose clients only poll can serve no stream at all. Each transport has a switch, on by default:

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
    websocket: false
```

A transport that is off has no route: its paths answer `404` like any unknown path, the OpenAPI document does not list
them and the relay starts nothing for it (no worker, no metric series). `websocket: false` also removes the old
`/ws/v1/flag/change` path. With `sse: false`, `server.ofrepEventStream.baseUrl` must not be set, because the OFREP
answers would point clients at a stream that is not served: the relay refuses to start. With both off, `maxConnections`,
`reconnectMin` and `reconnectMax` have no effect, and the start log says so. Restart the relay to change a switch.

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

## Limits

- Without an `ops` listener, ops paths on the main port answer `404`.
- An admin key does not evaluate flags (it answers `401`, as an unknown key does), and an API key never opens an admin path.
- A flag set key opens one flag set only.
- Bodies over the limits of `server.validateFlags` and `server.collector` get `413`.

Next: [probes and metrics](probes-and-metrics.md) and [security](security.md).
