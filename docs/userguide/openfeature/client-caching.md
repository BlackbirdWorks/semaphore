# Client caching

A client that keeps flag values in memory avoids a call for every evaluation. Three things help it stay correct
without fetching too often: the `ETag` of the bulk call, the flag change stream and a polling interval.

## ETag on the bulk call

The bulk evaluation (`POST /ofrep/v1/evaluate/flags`) answers with an `ETag` header. Send it back as `If-None-Match`
on the next call. When the values for that context did not change, the relay answers `304` with no body.

```shell
curl -si -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags \
  -H 'X-API-Key: <your-api-key>' -H 'Content-Type: application/json' \
  -H 'If-None-Match: "266-44a9224b2be19d48459c617726c385b89e97c0f9"' \
  -d '{"context":{"targetingKey":"user-123"}}'
```

```text
HTTP/1.1 304 Not Modified
Etag: "266-44a9224b2be19d48459c617726c385b89e97c0f9"
```

A change to a flag that does not alter the answer for this context keeps the tag, so the client keeps its cache.
`If-None-Match` takes one tag, a comma separated list, or `*`.

## The change stream

A client can listen for changes instead of polling. The relay sends one event on a server-sent events (SSE) stream
when the flags of the flag set change. A WebSocket stream also exists.

Both streams are off by default: without a setting their paths answer `404` and a client gets no change notice. Turn
on the ones your clients use in the bootstrap file:

```yaml
server:
  streams: {sse: {enabled: true}, websocket: {enabled: true}}
```

| Transport | Path |
|---|---|
| Server-sent events | `/stream/v1/sse/flag/change` |
| WebSocket | `/stream/v1/ws/flag/change` |

Send the API key in `X-API-Key` or as a bearer token. A browser `EventSource` cannot set headers, so it passes
`?apiKey=<your-api-key>` in the URL. Every user of the page can see that URL and it is logged, so use a key meant for clients. One connection serves one flag set. This is what the stream sent after the flag file changed
(`banner-text` went from variation `short` to `long`):

```shell
curl -sN -H 'X-API-Key: <your-api-key>' http://127.0.0.1:1031/stream/v1/sse/flag/change
```

```text
: connected

retry: 11551

id: 727cd67b5a1cd16a
data: {"type":"refetchEvaluation","etag":"727cd67b5a1cd16a","lastModified":1796532511}
event: message
```

The event says that something changed, not what. The client evaluates again. After a reconnect it sends the last `id`
as the `Last-Event-ID` header to learn about changes it missed. `lastModified` is a Unix time in seconds (UTC).

The OFREP browser provider needs no code for this: when the bootstrap file sets `server.streams.sse.publicUrl`, the
bulk reply names the stream in `eventStreams` and the provider follows it.

```yaml
# bootstrap file
server:
  streams:
    sse: {enabled: true, publicUrl: "https://flags.example.com"}
```

## Polling

Without a stream, evaluate in bulk on a timer and send `If-None-Match`, so an unchanged answer costs a `304`. A
relay looks at its flag sources every `flagSets.pollInterval` (see [bootstrap file](../relay-proxy/bootstrap-config.md)),
so polling the relay faster than that finds nothing new. A client interval of 30 to 60 seconds suits most
applications; use the stream when it must be faster.

## Which answers can a client cache

A single evaluation is cacheable when its metadata has `semaphore_cacheable: true`. A flag that depends on a
[dynamic segment](../configure-flags/segments-dynamic.md) is never cacheable. The bulk reply carries no per-flag metadata, so it does not say which answers are cacheable.

## Settings

All in the bootstrap file, under `server`:

| Key | Default | Meaning |
|---|---|---|
| `streams.sse.enabled` | `false` | serves the SSE change stream |
| `streams.sse.publicUrl` | none | public URL of the relay; adds `eventStreams` to the bulk reply. The URL it names carries the caller's API key in its query, so the key appears in the access logs of proxies in front of the relay |
| `streams.sse.inactivityDelaySec` | `0` (not sent) | seconds after which a client takes the stream as inactive |
| `streams.maxConnections` | `10000` | most open streams on one relay, `0` is no limit; more get `503` |
| `streams.reconnectMin` | `1s` | shortest `retry:` hint sent to a client |
| `streams.reconnectMax` | `15s` | longest `retry:` hint, `0s` sends none |

A change to these keys applies after a restart.

Next: [flag usage tracking](../tracking/flag-usage-tracking.md).
