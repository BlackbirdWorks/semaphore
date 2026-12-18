# Relay internals

For people who work on the relay proxy. These details were removed from the user pages: a user of the relay does not need them.

## Events and exporters

- Every event is exported or counted. Per exporter: events handed = exported + `overflow` + `block_timeout` +
  `retry_exhausted` + `skipped` + `drain` + still queued.

## Flag data

- An object whose version marker did not move is not read again, and a look whose content did not change builds nothing.

## Dynamic segments

- `internal/relay/flagruntime` holds the flags, the reconcile engine and the evaluator, and builds the catalog of the
  segments of each flag set. The dynamic segments themselves (the bindings to the stores, the view a flag set serves
  from, the version poll and the lookup batch) are `internal/relay/segmentruntime`; `flagruntime` imports it (the builder
  makes the views, the runtime hands them to the poll loop) and it never imports `flagruntime`. The stores reach it
  through its `Binder` and `Stores` interfaces.

## OFREP bulk evaluation

- The relay remembers the last 8192 answers, so a revalidation of a remembered request evaluates no flag. Flags with a
  scheduled rollout, an experimentation, a progressive rollout or a dynamic segment are evaluated on every request.
- The conformance suite (`task ofrep-conformance`) starts real relays and checks every response against the OFREP
  document.

## Admin API

- Raising the YAML or TOML limit of `/admin/v1/flags/validate` makes parsing more expensive, because the cost grows
  quadratically with the body size.

## Change streams

- The relay keeps a keyed hash of the key a client authenticated with (never the key), and checks it when the runtime
  is swapped, not per message. The check never waits for a client: the sockets are closed by a worker of their own.
- A connection that registers with a key receives nothing until the relay checked the key again after the registration,
  so a key revoked by a swap that ran before it never gets a change.
- Every write of an SSE stream has a 10 second deadline, renewed per write: a client that stopped reading is dropped,
  and a revoked stream ends at once even if its write is blocked on the network.

## Segment import tool

- The keys of an import (`<key>:import:...`) keep the cluster slot of the live key, so the scripts work on a cluster.
- The version key is a string: a time, a dot and 16 random hex characters, so every bump is a different value.

## Percentage rollout

Semaphore uses deterministic hashing so the same user consistently gets the same variation across servers and relay proxy restarts.

### Hash computation

For each evaluation, Semaphore hashes the **flag name** and then the **targeting key** (or custom `bucketingKey`):

```
hash = hash(flagName + bucketingKey) % maxPercentage
```

This produces a value between `0` and `maxPercentage` (the sum of all percentage weights).

### Bucket assignment

Variations in `percentage` are sorted in **reverse alphabetical order** to build contiguous buckets.

For example:

```yaml
percentage:
  varC: 20
  varB: 30
  varA: 50
```

After sorting in reverse alphabetical order, buckets are assigned as:

- **0 to 20:** `varC`
- **20 to 50:** `varB`
- **50 to 100:** `varA`

### Impact of changing percentages

- **Two variations:** Adjusting weights cleanly shifts traffic from one variation to the other.
- **More than two variations:** Changing weights recalculates all bucket boundaries, which can reassign some users to different variations.

For example, changing the weights above to:

```yaml
percentage:
  varC: 30
  varB: 30
  varA: 40
```

Shifts the bucket boundaries to:

- **0 to 30:** `varC`
- **30 to 60:** `varB`
- **60 to 100:** `varA`

> [!NOTE]
> Deterministic hashing guarantees consistent assignment for a fixed configuration, but editing percentages shifts bucket boundaries and may reassign some users.

## The broadcast to WebSocket clients

A change of a flag set reaches the WebSocket clients of that flag set (and only them: a client belongs to the flag set
of its key) through `stream.WebsocketBroker.BroadcastFlagChanges`. It never waits for a client.

- **An index by flag set.** The broker keeps the clients of each flag set as a slice in `index`
  (`internal/relay/service/stream/websocket.go`), so a broadcast reads the clients of its own flag set under a read
  lock and visits no client of another flag set. A broadcast to a flag set with no client returns before it encodes
  anything. The cost of a broadcast does not grow with the clients of the other flag sets.

- **One message for all.** The diff is encoded once with the JSON encoder of the standard library (the bytes that a
  per-client `WriteJSON` made, newline included) and prepared once as a `websocket.PreparedMessage` (the library builds its frame on the first write and shares it with
  every connection of the same setting). Every client of the
  flag set is handed that same message: nothing is encoded or framed per client, and no per-client byte is spliced in.
  The payload is the same for every client of a flag set, so the wire format did not change.
- **A queue per client.** Each client has a ring of `WebsocketQueueDepth` (64) messages, allocated when it registers.
  A broadcast puts the message in the ring of each client and wakes a writer: the cost per client is one lock and no
  allocation.
- **A fixed pool of writers.** `DefaultWebsocketWriters` (64, `stream.WithWebsocketWriters`) goroutines take clients that
  have messages, write one message each and put the client at the back of the run queue when more wait. A write is
  network I/O, not CPU work, and a client that does not read holds its writer until the write timeout, so the pool is
  larger than the number of cores. Writers start when there is work and end when the service closes.
- **Flag sets do not stall each other.** The run queue is one FIFO per flag set, and a rotation lists the flag sets
  that have clients waiting. A writer takes the first flag set of the rotation, serves the oldest client of it, and the
  flag set goes to the back of the rotation if it still has clients waiting. A flag set holds at most a quarter of the
  pool in flight (`max(1, maxWriters/4)`: 16 of 64, and 1 for a pool below 4): at its cap it leaves the rotation, and re-enters when one of its writers
  ends. So stalled clients of one flag set cannot pin every writer, a flag set under its cap with work always gets the
  next free writer, and the order of one client and of one flag set does not change. The cap holds when only one flag
  set has work. `Stats().CapDeferred` counts the clients that waited for it.
- **Closing a retired client.** A client that is removed for a full queue is out of the registry and counted by the
  broadcaster, but the broadcaster does no network I/O: a client that waits for a writer gets a close job in the run
  queue of its flag set, served by a writer like a write; a client inside a write is closed by one goroutine for it,
  which ends the write. `BroadcastFlagChanges` must be called from one goroutine for the service (the relay's single
  lane does).
- **A client that joins.** The handler registers the connection, then reads the snapshot (the number of the swap) of
  the state it serves, and gives it to the service (`Baseline`). From the registration until the baseline the
  connection is held (`RegisterAnonymous` and `RegisterKeyed` hold it): broadcasts are queued for it, and no writer
  takes one before the baseline is known. Then the messages of swaps that are older than the baseline are dropped
  (the client has their changes), and the others are written in order, once each: a swap is published before it is
  broadcast, so a change that is broadcast after the registration is either in the baseline (and then its own diff is
  still sent: the client may not have it, and a repeat names the same flags with the same values) or newer than it.
  A change that is broadcast before the registration is in the state that the baseline names. A keyed connection is
  held from `RegisterKeyed`, not from the check of its key: a change that comes between the two waits for it, and a
  key that was revoked by then ends the connection before anything is written. The change worker merges the changes
  of one flag set that wait together, so a client can get two swaps as one message; the service itself never merges,
  reorders, drops (but for the older swaps above) or repeats a message. A burst of more than `WebsocketQueueDepth` swaps while
  a connection is held closes it like any slow client.
- **Order and one writer per connection.** A client is in the run queue once, so its writes are serial and in the order
  of the broadcasts. The ping loop shares the connection mutex of `threadSafeConn`, so a ping and a broadcast never
  interleave.
- **The write deadline.** Each write runs under the write timeout (`stream.WithWriteTimeout`, ten seconds by default,
  set on the connection as a deadline).
- **The slow client rule.** A message is a diff: it can be neither merged with the next one nor dropped. A client whose
  write fails or times out, or that has `WebsocketQueueDepth` messages waiting when another arrives, is closed and removed. It reconnects and
  fetches the state again, which is the recovery of the protocol. The others are not delayed by it, except that a stalled client holds a
  writer until its write times out: the clients of its own flag set wait if the flag set's share of the writers is
  stalled, the other flag sets do not.
- **Observable.** `WebsocketBroker.Stats` counts the writes, the timeouts, the write errors, the clients closed
  for a full queue, the messages pending, the live writers, the flag sets that have a client and the clients that
  broadcasts visited; the `semaphore_streams_websocket_*` metrics expose them.
  `WaitIdle` waits until nothing is queued.
- **Shutdown.** `Streams.Close(ctx)` stops the change workers, waits (within ctx) for the writers to take what was
  queued, then closes the SSE service and the websocket service, each with `Close(ctx)`: it removes the clients, closes
  the connection of a client that is being written to (which ends its write) and lets the writers close the others,
  each with a close frame when no write is in progress on it; queued messages are dropped; it returns when the
  writers and the closes ended, or with an error at the end of ctx. A connection that registers after the close is
  closed at once.
