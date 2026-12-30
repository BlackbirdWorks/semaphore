# Change stream limits

Each replica caps its open change streams (SSE and the legacy WebSocket) and tells their clients when to come back.
A stream over the cap is refused with `503` and a `Retry-After`. The `retry:` hint and the spread closing at shutdown
keep the clients of a restarted replica from returning at the same moment.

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
    maxConnections: 5000
    reconnectMin: 2s
    reconnectMax: 30s
```

## Settings

| Key | Type | Default | Allowed |
|---|---|---|---|
| `server.streams.sse.enabled` | boolean | `false` | serves the SSE change stream |
| `server.streams.websocket.enabled` | boolean | `false` | serves the WebSocket change stream |
| `server.streams.maxConnections` | integer | `10000` | `0` turns the cap off, or a positive number |
| `server.streams.reconnectMin` | duration | `1s` | `0s` up to `reconnectMax` |
| `server.streams.reconnectMax` | duration | `15s` | `0s` turns the hint off, at most `10m` |

- The cap counts the SSE and the WebSocket streams together, per replica. It is not shared between replicas.
- A change of these keys on `SIGHUP` is listed in `pendingRestart` as `server.streams` and applies after a restart.
- Size the cap from the memory and the file limit of the replica. An open stream holds a connection and some memory.

## What a client sees

| Case | Answer |
|---|---|
| Under the cap | `200` and the stream (SSE), `101` after a successful upgrade (WebSocket) |
| Over the cap | `503`, `Retry-After`, body `{"message":"Too many open streams, retry later"}` |
| The replica is shutting down | `503`, `Retry-After`, body `{"message":"Shutting down, retry later"}` |
| A wrong API key | `401`, as before: it never takes a slot |

- Every SSE stream sends `retry: <milliseconds>` once, after `: connected`. The value is drawn for each connection from
  the window `reconnectMin` to `reconnectMax`. A browser `EventSource` uses it for its next reconnection.
- `Retry-After` is a delay from the same window, rounded up to whole seconds (the header allows no fraction).
  - It can be up to a second above `reconnectMax`: a window of `1500ms` to `1500ms` sends `Retry-After: 2`.
  - A window of `0s` sends no `retry:` field and `Retry-After: 1`.
- A refused client still evaluates and polls as before: only the push of changes waits.

## Closing a WebSocket

- When the relay closes a WebSocket (shutdown, revoked access, a message over the limit), it sends a close frame, then
  waits up to 500 ms for the answer before it closes the socket. The stream no longer counts against the limits then.
- Exception: a connection with a stuck write (over 20 ms) or a broken one is closed at once, with no close frame.

## Shutdown

- With `server.shutdown.drainDelay` set, the relay refuses new streams from the start of the delay and closes the open
  streams (SSE and WebSocket) one by one at random moments inside it. Their clients reconnect to other replicas over the delay.
- A client closed during the delay can reconnect to the same replica while the load balancer still routes there. It gets
  `503` and retries.
- With no drain delay all streams close together, at the stop.

## Clients that cannot keep up

The relay writes a change to every WebSocket client of the flag set without waiting for any of them. A client that does
not take a message within the write timeout (ten seconds), or that has 64 messages waiting, is disconnected. It should
reconnect and fetch the flags again: a client that reconnects loses no change. A client that is only slow, not dead, is
closed too: 64 broadcasts within the write timeout fill its queue. That is by design.

The relay has 64 writers, and a stalled client holds one until its write times out. One flag set holds at most 16 of
them (a quarter of the pool), even when no other flag set has work. So the clients of one flag set that do not read
cannot hold the pool: the clients of the other flag sets get their messages while the 16 writers are blocked. The
clients of the stalled flag set wait for a free one of its 16, for at most the write timeout.

There is no limit of connections for each API key, only `server.streams.maxConnections` for the whole relay. A holder of
a key can therefore open many connections to its own flag set and stall them: it can delay the other clients of that
flag set by up to the write timeout, and it cannot delay the clients of any other flag set. Use `maxConnections` and
the limits of your proxy to bound it.

## Order of the events

A change stream never goes backwards: a client is always told of every change that is newer than the state it connected
at, and never of an older one. A late event of an older state is not sent.

- The change of the state the client connected at is sent too. The client may get one redundant signal for that state:
  an SSE event that tells it to fetch again, or a WebSocket diff it has already applied (a diff names the flags with
  their new values, so applying it twice gives the same result). Why: the relay cannot tell whether the client's fetch
  came before or after that change.
- Fetch the flags after the stream is open, or resume with `Last-Event-ID` (SSE): a change that landed before the stream
  opened is in the state you fetch, and is not replayed.
- A client that reads slowly may skip the changes in between: an SSE event only says to fetch again, and a WebSocket
  client that falls too far behind is closed (see above) and fetches the flags when it reconnects. Over WebSocket every
  message that is sent is a diff, so none is skipped on the way.

## Metrics and logs

- `semaphore_streams_open{transport}` is the number of open streams (`sse`, `websocket`).
- `semaphore_streams_registered{transport}` is the number of those streams that are registered for events: a change
  published now reaches them. A stream counts in `open` a moment before it counts here.
- `semaphore_streams_refused_total{transport,reason}` counts the refusals (`cap`, `draining`).
- `semaphore_streams_max` is the cap, `0` for none. Alert on `semaphore_streams_open` near it.
- `semaphore_streams_websocket_writes_total` counts the flag change messages that WebSocket clients took.
- `semaphore_streams_websocket_closed_total{reason}` counts the WebSocket clients that the relay closed because they
  did not keep up (`write_timeout`, `write_error`, `queue_full`). A steady rate means clients that read too slowly.
- `semaphore_streams_websocket_pending_messages` is the number of messages queued for clients, and
  `semaphore_streams_websocket_writers` the writer goroutines (at most 64).
- `semaphore_streams_websocket_flagsets` is the number of flag sets that have a connected WebSocket client.
- `semaphore_streams_websocket_index_slots` is the room that those flag sets have for clients, the memory of the client
  index. It follows the connected clients: it is at most four times them (64 slots for a flag set of fewer than sixteen
  clients), also after most clients of a flag set left.
- `semaphore_streams_websocket_broadcast_visited_total` counts the WebSocket clients that flag change broadcasts looked
  at. A broadcast looks at the clients of its own flag set only, so the rate follows the clients of the flag sets that
  change, not all the clients of the relay.
- `semaphore_streams_websocket_writes_deferred_total` counts the clients that waited for a writer because their flag set
  already held its 16. A rising rate means a flag set with clients that do not read.
- `semaphore_streams_stale_events_total{transport}` counts the events that a stream did not write to a client because
  the client already had a newer state. A client always ends on the newest state; this is the number of events it
  skipped.
- `semaphore_streams_resume_state_errors_total` counts the SSE streams that resumed with a `Last-Event-ID` while the
  relay could not read the state of their flag set. The stream connects and the client gets no catch-up event, so it may
  miss a change until the next one; it is logged as a warning that carries no stream name, no key and no error text. A rising rate means
  flag set lookups are failing. It and the series below exist only when `server.streams.sse` is on.
- `semaphore_streams_start_write_errors_total` counts the SSE streams that ended because their first frame could not
  be written: the client was gone or its key was revoked at that moment.
- The log has at most one line a minute about refusals and at most one line a minute about resumed streams whose state
  could not be read; each line has the count since its previous line. No key is ever in them.

## Keys in headers

A stream takes the API key in `X-API-Key` or as a bearer token, so it is in no URL and no access log:

```shell
curl -N -H 'X-API-Key: <your-api-key>' http://localhost:1031/stream/v1/sse/flag/change
```

- A client that cannot set headers (a browser `EventSource`) keeps using the `apiKey` query parameter. The relay masks it
  in its access logs; keep it out of the logs of any proxy in front of the relay.
- The header wins when both are sent. A bearer token in the `Authorization` header takes precedence over `?apiKey=`, so a gateway
  that adds its own `Authorization` header breaks streams that send the key in the query.
