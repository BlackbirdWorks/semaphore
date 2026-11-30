# Relay internals

For people who work on the relay proxy. These details were removed from the user pages: a user of the relay does not need them.

## Events and exporters

- Every event is exported or counted. Per exporter: events handed = exported + `overflow` + `block_timeout` +
  `retry_exhausted` + `drain` + still queued.

## Flag data

- An object whose version marker did not move is not read again, and a look whose content did not change builds nothing.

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

