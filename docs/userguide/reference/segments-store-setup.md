# Segments - dynamic

A dynamic segment is a segment of type `redis` or `valkey`: the members stay in the store and are looked up while a flag
is evaluated.

- See [Segments](../configure-flags/segments.md) for what a segment is, the rule syntax and the two answers (member, not a member) and the
  opt-in for unknown.
- For small lists that change rarely use a [static segment](../configure-flags/segments-static.md).
- [Inline lists or dynamic segments](segments-choosing.md) helps you choose.

- One flag, or all the flags of a bulk request, give one batched call to the store for each connection the request
  reaches.
- When the store cannot answer a lookup, the lookup is not a member by default.
  - The failure policy of the segment (`onError`) can change that (`unknown` is the opt-in of the three-valued logic).
  - The evaluation status is `STORE_ERROR` for the lookups that were not answered.
  - A snapshot that was loaded and then failed to refresh keeps answering from the last known good set and the status is
    `STALE`.
  - With the store down, a request takes at most its deadline plus a small margin.
  - A request that ends first (the client disconnects, or its own deadline passes) stops waiting at once. Its lookups are
    unanswered (`STORE_ERROR`).
  - Exception: for a `valkey` segment whose store stops reading, the wait can last
    until `timeouts.io` closes the connection (ten lookup timeouts, at least 1 second, by default), see
    [Limits](segments-valkey.md#limits).
- The provider only reads, so a read-only ACL user is enough.

## Modes

A segment that lives in a store has a mode. A definition with no `mode` is a `snapshot` segment.

| | `snapshot` (default) | `lookup` |
|---|---|---|
| Where the members live | in relay memory, one immutable set, pulled from the store like a retriever | in the store; the relay keeps a bounded LRU of answers |
| Cost per evaluation | a hash lookup, no store call, no allocation more than a static segment of the same size | a cache hit costs the same; a miss is one batched network call |
| Memory | the whole set (guarded by a maximum of members and bytes) | the LRU only (the least of the two modes) |
| Freshness | as of the last pull; the relay polls the version and pulls again only when it changed | as of the version of the cached entry; entries of another version are misses, and the time-to-live is the fallback |
| Change detection | version token, compared for equality | the same version token, learned off the request path |
| Store down or an error (timeout, broken stream, over the memory guard, malformed reply) | the last known good set keeps answering; the failure class is reported, never a member id | cached answers keep answering until they expire; a miss is not a member, or unknown with the `onError: unknown` opt-in |
| Segment missing in the store (the store answered) | the old set is dropped and nobody is in the segment (not a member); it is served again when the segment comes back. With `missingKey: unknown` the lookups are unknown instead | not a member, or unknown with `missingKey: unknown` |

- **Snapshot refresh.** The relay reads the version of each held set every `version.interval` (5s when it is not
  written) and pulls the members only when it changed, then swaps the new set in at once. A segment with no version
  pulls the whole set on every refresh.
  - A set that is replaced while a pull is in progress can be served as a mix of old and new members until the next
    poll sees the new version, at most one `version.interval` later. A writer bumps the version after the swap.
  - The first load happens off the request path. Until it succeeds the segment answers not a member with
    `STORE_ERROR`; the relay is ready, and the loop retries every second.
  - A held set that cannot be refreshed keeps answering with `STALE`, and so does one that was not refreshed
    successfully for three poll intervals.
  - A `redis` or `valkey` set is published only when it was read whole. All pages of one read go over one connection.
  - A `valkey` read, its connection included, has the one minute of the refresh, not the `lookupTimeout`.
  - When the server redirects that read (a cluster failover, a slot migration) or the connection is lost, the relay
    throws away what it read and starts again, at most two more times.
  - If it still cannot finish, the last good set stays and the next refresh tries again, also with no version change.
    While a slot is being migrated a refresh can fail until the migration ends.
  - A new or changed snapshot definition starts empty. An unchanged definition keeps its held set across a new
    generation.
- **One broken set is not a store that fails.** When the store answers with an error about one set (a key of the wrong
  type), the relay logs one `a segment could not be refreshed` line (the segment name and the class, never a member),
  counts the set as not loaded in `/info` and the metrics, and keeps the connection up. A connection is down, with one
  `a segment store fails` line, only when its lookups fail or every set that was tried fails because the store does.
- **Cold start.** A lookup that arrives while the first connection to the store is being made waits for it, at most
  `connections.<name>.lookupTimeout` (default 100ms) and the call timeout of the resolver
  (`segments.resolver.callTimeout`, default 2s). The same two bound every lookup later: the evaluation waits, for each connection it
  needs (the connections are asked one after the other), for the smaller of them, also when the store client blocks where its timeout does not reach (a Valkey that stalls). Then it answers as a store that is down does (not a member with
  `STORE_ERROR`). `/readyz` waits for the first dial of every store the served generation needs, unless
  `segments.waitForStores` is `false` (see [Probes](probes.md)). One dial attempt is bounded by
  `timeouts.connect` (plus `timeouts.read` for `redis`).
- **Snapshot memory is bounded.** A set of more than 10,000,000 distinct members is refused: the last good set stays and
  the answers are `STALE`. The refusal is logged once per state change.
- **A segment that does not exist in the store has no member.** The default `missingKey` is `notMember` for both modes;
  `missingKey: unknown` sends the lookups to the failure policy (`onError`). An expired or deleted set means "nobody is
  in the segment". Replace a segment atomically (build the new set under another key and rename it over the old one),
  not by deleting it and adding the members again.
- **The `keys` layout is lookup-only.** A definition with the `keys` layout and the `snapshot` mode (the default) is
  invalid. The default member key is `<prefix><name>:<id>`.
- **Version.** A version is an opaque string: `version.value` (bumped by whoever writes the definition), a key in the store that the
  writer bumps (`version.key`, polled every `version.interval`, 100ms to 24h), or none (time-to-live only). A version
  key that does not exist in the store is the token `absent`, so the writer must set the key whenever it changes or
  deletes the set.
- **ACL.** The snapshot mode needs `SSCAN` for the set and `GET` for a version key, on top of the lookup commands. A
  missing permission is an error at the start that names the command.
- Membership changes do not change the ETag of a flag file or the change streams. A flag whose rules use a dynamic
  segment is never cacheable (see below).

## In a flag set file

A dynamic segment is a definition with a `connection` (a connection of the relay bootstrap file) in a segments file of
kind `Segments`; the flag set file lists the file in `segments`.
See [the document format](../go-module/flagspec.md#segments-document).

A `snapshot` segment (the default mode) with a version key that the writer of the members bumps:

<!-- segments-doc -->
```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: churned
    connection: audiences
    key: semaphore:segment:{churned}
    version:
      key: semaphore:segment:churned:version
      interval: 5s
```

A `lookup` segment with a cache and the `keys` layout (the `keys` layout is lookup only):

<!-- segments-doc -->
```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: staff
    connection: audiences
    mode: lookup
    layout: keys
    key: "staff:"
    version:
      value: "2026-11-27"
    lru:
      maxEntries: 50000
      ttl: 30s
```

`mode` is not written when it is `snapshot`, `missingKey` is `notMember` unless you set `unknown`, and a definition
with the `keys` layout and the `snapshot` mode is rejected when the document is validated.

## Make the relay pull a segment again

Two ways. After either, a snapshot segment pulls the set again and a `lookup` segment drops its cached answers.

1. Bump the version key after you change the members (the relay reads it every `version.interval`):

   ```shell
   valkey-cli -h valkey.internal SET semaphore:segment:churned:version "$(date +%s)"
   ```

2. Swap to a new key: build the new set under another key, then save the definition with that key. The relay reads
   the new key at the next look, with no version bump:

   ```yaml
   apiVersion: semaphore/v1
   kind: Segments
   segments:
     - name: churned
       connection: audiences
       key: semaphore:segment:{churned-v2}
   ```

   Going back is saving the old key again. With `version.value` instead of a key, change the value in the
   definition.

## Checks when the flag data is built

The relay checks a segments document when it reads it. The connections are settings of the process (the bootstrap file), the definitions are files in the bucket that several relays share: a relay that lacks a connection must not stop serving its flag sets. So there are two levels.

The document is checked as a whole. It is valid only when all of these hold:

- the names are valid and the exclusive fields are not both set
- the `keys` layout is not used with the `snapshot` mode (invalid: the `keys` layout is lookup-only)
- a valid `missingKey`
- a valid `version` block (`value` and `key` are exclusive, `interval` needs a `key`, 100ms to 24h)
- a valid `lru` mapping (a duration above zero, `maxEntries` and `shards` of 1 or more; a key that is not known is an error)

A document that is not valid is rejected whole and follows the last-known-good rules of the other objects:

- The flag sets keep serving the content they had.
- The object is `invalid` in `/info` and in the `objects` metric.
- A document that was never good is an invalid entry (the flag sets that list it keep the flags they had, or serve
  none).

Each dynamic definition is then checked against the connections of the bootstrap file, one by one. In this order, and each failure names the field in the document (`segments[2].connection`):

- The `connection` is a connection of the bootstrap file.
- The type of the connection can serve segments (`redis` and `valkey`; a bucket or a stream cannot).
- The store of the connection serves the `mode` of the definition (`segment.RequireMode`: `lookup` needs a provider, `snapshot` a snapshot source).

A definition that fails is rejected alone. The document and its other definitions are applied (the static segments
work, the other dynamic ones too), and the flag set is served, on the first load and later.

- The rejected segment stays in the catalog as "not configured". It answers like a segment without a provider (not a
  member, status `NOT_CONFIGURED`), and the flags that use it are not cacheable.
- A rejected definition never grants membership, whatever its `onError` says (even `member`) and whatever the rule
  says.
  - A rejected segment answers a known "not a member", so a negated clause (`not (... in segment(...))`) matches.
  - `onError: match` does not apply.
- A rejection is logged once, when its file is read (`dynamic segment definitions rejected: ...`, with the object, the checksum and the path-addressed reasons), not for each evaluation and not for each poll that finds the same content.
- `/info` shows, for each flag set, the dynamic segments by state: `valid` and `rejected` (in `segments.dynamicStates`). The same counts are the series `semaphore_resource_count{kind="dynamicSegment", state="valid"|"rejected"}`. The reasons are in the log only.
- Fixing the file and saving it applies on the next poll, without a restart. Fixing a connection is a change of the bootstrap file, which needs a restart (a changed `connections` section is listed in `pendingRestart`): the relay keeps checking against the connections it started with.
- `semaphore-cli config validate` checks the bootstrap file but not the segments files: a file can be valid and have definitions that a relay rejects.

## Cacheable and flag configuration

- A flag whose rules use a dynamic segment answers without `semaphore_cacheable` (and without its legacy alias
  `gofeatureflag_cacheable`), and with `"cacheable": false` on `/v1/feature/{key}/eval`.
  - This holds even when the evaluation did not reach the segment.
  - This holds even when the flag wrote these keys in its own `metadata`: they are removed from the single and the
    bulk answers.
  - Why: its members live in a store and change without a new flag.
  - The bulk endpoints never send the cacheable keys of an evaluation.
  - A flag with static segments only, and a flag with none, answer as before.
- `POST /v1/flag/configuration` writes the members of eligible static and `snapshot` segments into the rules of a flag for keyed flag sets (see [endpoints](../relay-proxy/endpoints.md#in-process-providers)).
  - Flags that use a `lookup`, unresolved, or ineligible segment, or belong to a public flag set, are served disabled without rules and with `metadata.semaphore_in_process_refused` set to the reason.
  - `segments`: the sorted segment names, including names the flag set cannot resolve.
  - `requiresServerEvaluation`: `true` when a dynamic segment is not inlined, a segment is unresolved, or the flag set is public.
  - A flag that uses no segment has neither field.
  - Keys, key patterns, and `lookup` members are never listed. Inlined static and `snapshot` members are sent only to holders of the flag set's API key (see [endpoints](../relay-proxy/endpoints.md#in-process-providers)).

## Which type to choose

| | `redis` ([page](segments-redis.md)) | `valkey` ([page](segments-valkey.md)) |
|---|---|---|
| Atomic existence check (`missingKey: unknown`) | `atomic` (`MULTI`/`EXEC`, on by default; a transaction for each set on a cluster), `script` (a Lua script instead) | `atomic` (`MULTI`/`EXEC`, on by default; no script is sent) |
| A reply nobody asked for (broken server or proxy) | the connection is dropped, the call returns an error | the relay process ends |
| Client settings | `cluster`, `db`, `poolSize`, `maxRetries`, `timeouts.*` | `pipelining` (`always`, `auto`), `blockingPipeline`, `retry`, `timeouts.io` |
| Server | Redis 6.2+, Valkey 7.2+ | Redis 6.2+, Valkey 7.2+ |

- Pick `valkey` for a Valkey store with many concurrent calls.
- Pick `redis` when the store sits behind a proxy you do not trust, when you need the script form of the atomic check (`script`).
- Both have the same data model, layouts (`set` and `keys`), answers and failure classes and are read-only.
- A `mongodb` connection serves the `snapshot` mode only, see [MongoDB](segments-mongodb.md).

## Configure in the relay

The stores are `redis` and `valkey` [connections](../relay-proxy/bootstrap-config.md#connections-name) of the bootstrap file, because the clients own their connections and caching.

- The resolver settings are its `segments.resolver` section (see [its keys](../relay-proxy/bootstrap-config.md#segments)).
- The options of the providers are keys of the connection with the same names.

- The relay checks the connections and the section at the start, and `semaphore-cli config validate` checks them too.
- The password is a `fromEnv` or `fromFile` reference. It is never printed.
- The segment definitions are in segments files next to the flags, like any other flag content; the bootstrap file has no `segments.definitions`.

## What happens when the store is down

| Situation | Answer | Status | Relay |
|---|---|---|---|
| Healthy store | the members of the store | none | ready |
| Never connected, or gone, and the answer is not cached | not a member (or what `onError` says) | `STORE_ERROR` | ready |
| `snapshot`: never loaded | not a member (or what `onError` says) | `STORE_ERROR` | ready |
| `snapshot`: loaded, then the store is gone or the set is over the limit | the last good set | `STALE` | ready |
| `snapshot`: the store is back | the members of the store, after the next refresh | none | ready |
| `snapshot`: one set the store cannot give (wrong key type, over the limit) | the other sets as usual; this one not a member, or its last good set | `STORE_ERROR`, or `STALE` if it was loaded | ready |
| `snapshot`: a store call hangs | the held sets, after three intervals | `STALE` | ready |
| `snapshot`: the set was deleted | not a member | none | ready |
| Gone, and the answer is cached (a member for the TTL, a non-member for the negative TTL) | the cached answer | none | ready |
| Breaker open (consecutive failures) | not a member, the store is not called | `STORE_ERROR` | ready |
| Store is back | the members of the store, after the breaker cooldown | none | ready |
| Definition rejected (unknown connection, a kind that cannot serve the mode) | not a member | `NOT_CONFIGURED` | ready |

`/info` lists each connection and the served dynamic segments:

- `segmentStores`: each connection is `idle`, `connecting`, `connected`, `error` or `closed`.
- For each flag set, the served dynamic segments by health: `dynamicStates.healthy` and `dynamicStates.storeError` (a
  snapshot that is stale or never loaded counts as `storeError`).
- `segmentBindings.lookups`: each `lookup` segment with its `connection`, `name`, the number of cached `entries` and the
  `breaker` in force (`enabled`, `failures`, `cooldown`).
- `segmentBindings`: the number of live shared bindings (`live`) and, for each connection with snapshot segments, the
  held sets by state (`loaded`, `stale`, `missing`, `neverLoaded`) and `members`, all sets together.
  - A flag set that keeps its last good version looks up its segments as that version defined them (key, layout and
    the rest), also when another flag set follows a newer version of the same segments file.
  - A held set that both use is counted once. When the two definitions of a segment differ, the relay holds two sets
    and counts both, with their members.
  - The two share the lookup cache of a connection only while the file defines the same lookup segments there, each in
    the same way. When that stops being so, the newer version starts fresh for every lookup segment there: an empty
    cache, closed breakers and no held lookup sets. A polled version (`version.key` or the writer's) is unknown until
    the next poll; a `version.value` applies at once. A later change to the file then resets only the lookup segments it
    changes, unless another flag set is by then frozen on that newer version. While the flag set stays frozen, the held
    lookup sets of unchanged segments are held and read twice, and `breakers` counts an unchanged segment that is open
    in both twice.

The metrics are in [probes](probes.md).

<!-- full-example -->
```yaml
version: 2
connections:
  control: {type: s3, region: us-east-1, bucket: acme-control}
  segments-valkey:
    type: valkey
    addresses: ["valkey-1:6379", "valkey-2:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
    tls: {enable: true, caBundleFile: /etc/ssl/valkey-ca.pem}
    pipelining: auto
    lookupTimeout: 100ms
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
segments:
  lru: {ttl: 30s, negativeTtl: 5s}
  resolver:
    callTimeout: 2s
    default:
      breaker: {enabled: true, failures: 5, cooldown: 10s}
```

## Pages

- [Segments - dynamic: Redis](segments-redis.md): the data model, loading members, the missing key rule (shared by both types).
- [Segments - dynamic: Valkey](segments-valkey.md): the settings and limits of the `valkey` type.
- [Segments - dynamic: MongoDB](segments-mongodb.md): a collection for each segment, the `snapshot` mode.
- Segment stores in the Go module: the Go options, for embedding the engine.

## Security

- **Read-only ACL.** The relay only reads. The user cannot write.
  - The lines below are tested against a real store (`TestE2E_ReadOnlyACLIsSufficientAndMinimal`): with the line the
    relay serves the set and the `keys` layout, both modes and the existence check.
  - Without any one command (`hello` and `hmget` excepted, see below) the feature that needs it answers `STORE_ERROR`
    for a value that is in no set, and the relay stays ready.
  - Without `hmget` the relay does not answer `STORE_ERROR`: it logs one warning, stops following the SDK metadata of the
    segments, loads the members of a `snapshot` segment with no `version` at every refresh, and a `lookup` segment with a
    cache keeps its cached answers until their time-to-live.
  - A value that is in the set is a member whatever the existence check says (`SMISMEMBER` answered).

  `valkey` (replace `<password>`; the relay reads it from a `fromEnv` or `fromFile` reference):

  ```
  ACL SETUSER relay on ><password> ~* -@all +hello +smismember +exists +sscan +get +scard +hmget +multi +exec
  ```

  `redis`:

  ```
  ACL SETUSER relay on ><password> ~* -@all +smismember +exists +sscan +get +multi +exec
  ```

  | Command | Needed for |
  |---|---|
  | `hello` | `valkey` only: the client opens its connection with it. Without it the client falls back to an `AUTH` handshake and everything works (tested), so it is optional, and it is in the line for the normal path |
  | `smismember` | the `set` layout (every lookup of a set) |
  | `exists` | the `keys` layout, and `missingKey: unknown` |
  | `sscan`, `get` | the `snapshot` mode: the members, and the version key |
  | `scard` | `valkey` only: the member count that decides whether the relay can hold a set (`lru` with `hold`). Without it the relay logs the failure and looks ids up one at a time (one log line per change of the error, so two held segments of one connection with different refresh periods can log it again when their errors alternate) |
  | `hmget` | `valkey` only: the SDK metadata that a `snapshot` segment, and a `lookup` segment with a cache, with no `version` follow. Without it a snapshot segment is loaded at every refresh and a lookup segment keeps its answers until their time-to-live (one warning) |
  | `multi`, `exec` | the existence check of `missingKey: unknown` is one transaction (`atomic`, on by default, `redis` and `valkey`) |

  The relay checks each connection once when it is up (the start-up probe). It sends `PING` first: the lines above do not grant it, and a refusal is no failure, because the probes of the commands that follow already tell that the store answers. It then sends one probe of each command that the segments need and, for `valkey` with `hmget` granted, one read of the metadata. A user with the full line gets no warning from it, and a missing optional command (`hmget`, `multi`, `exec`) gives the one warning that the table above describes.

  Narrow `~*` to your key patterns (for example `~segments:*`) when the store is shared. A `redis` connection with `script: true` needs `+evalsha +eval` (or `+evalsha_ro +eval_ro`) instead of `+multi +exec`, see [the Redis page](segments-redis.md).
- **TLS.** `tls.enable: true` with `tls.caBundleFile` (and `tls.serverName` when the address is not the name of the
  certificate). The connection is tested against a TLS-only store:
  - The right CA serves the lookups.
  - A CA that did not sign the certificate, or no TLS against a TLS store, is refused with a classified error
    (`valkey: ... unavailable`) that names neither the address nor the certificate.
  - The segments answer `STORE_ERROR`, and the relay stays ready.
- **Secrets.** A password is a `fromEnv` or `fromFile` reference. A resolved value is a secret type: it prints as `[REDACTED]` in `config print --effective`, in `%v`, in JSON and YAML, in logs and in errors. An inline password is refused unless the development switch allows it.
- **Never logged, never in an API.**
  - No member id, key or key pattern is in a log line (at any level), in `/info`, in the metrics, in
    `POST /v1/flag/configuration` or in an error body. Lines carry the segment name and a class.
  - A test evaluates a recognisable id through every path (hit, miss, snapshot, typed attribute, rejected definition,
    outage) at debug level and scans all of them.
  - Metric labels are the connection and closed lists. Segment names are in a label only when you turn on
    `perSegmentLabels` (see [Metrics](probes.md#metrics)).
  - A segment name is not secret, but it is a label: keep the names of a tenant out of a shared metrics store if that
    matters.
- **A flag set sees its own segments only.**
  - A flag set resolves a segment name only in the segments files it lists in `segments`.
  - A flag that names a segment of an object it does not list stays unresolved: the lookup answers "not a member" and
    the members of another set never reach it (`TestE2E_FlagSetSeesOnlyItsOwnSegments`).
  - There is no allow list beyond `segments`, and the relay says so:
    - `/info` lists, for each flag set, `segments.unresolved` and the first names (`unresolvedNames`, sorted, at most
      5).
    - `semaphore_resource_count{kind="unresolvedSegment",state="unresolved"}` counts them.
    - Each applied generation that has some writes one WARN line with the flag sets and names (never ids).
  - On the eval endpoints such a flag is cacheable (the answer is a fixed "not a member"). `POST /v1/flag/configuration`
    lists the name in `segments` and sets `requiresServerEvaluation: true`.
