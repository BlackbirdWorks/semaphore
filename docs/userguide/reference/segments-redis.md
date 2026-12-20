# Segments - dynamic: Redis

A `redis` segment keeps its members in Redis (6.2 or later) or Valkey (7.2 or later) and the relay looks them up while a
flag is evaluated. See [Segments - dynamic](segments-store-setup.md) for what a dynamic segment is and
[Segments](../configure-flags/segments.md) for the rule syntax and the three answers (member, not a member, unknown).

Looking for the `valkey` type? See [Segments - dynamic: Valkey](segments-valkey.md); the data and the commands on this
page are the same for both.

## Example

The segment is defined in a segments file and names a connection of the bootstrap file.

The definition (a `Segments` file that the flag set file lists in `segments`):

<!-- segments-doc -->
```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    key: semaphore:segment:{beta}
    version:
      key: semaphore:segment:beta:version
      interval: 5s
```

The connection, in the bootstrap file:

```yaml
version: 2
connections:
  control: {type: s3, region: us-east-1, bucket: acme-control}
  audiences:
    type: redis
    addresses: ["redis.internal:6379"]
    username: semaphore
    password: {fromEnv: REDIS_PASSWORD}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
```

- The password is a `fromEnv` or `fromFile` reference. It is never printed.
- Every connection setting is in the [bootstrap file reference](../relay-proxy/bootstrap-config.md#connections-name).
- The same connection can also be a [flag source](../integrations/retrievers/redis.md).

## Data model

A segment is either a set (default) or one key per member.

| Layout | Key | Lookup |
|---|---|---|
| `set` | `<prefix>{<name>}` (the default) or the `key` you set | `SMISMEMBER key id...` |
| `keys` | `<prefix><name>:<id>` (the default) or `<your key prefix><id>` | `EXISTS key` for each id |

- The default prefix is `semaphore:segment:` (the `keyPrefix` of the connection).
- A segment that is not defined is never looked up. A flag cannot choose a key.
- With the `keys` layout an empty id is not looked up (it stays unknown).
- Members are compared byte for byte. A `snapshot` segment (the default) finds a member stored exactly as the caller
  sends the id, and also one stored in the normalised form (what the writer SDK and the CLI store).
- A `lookup` segment can trim and lower the id before the lookup: set `segments.resolver.default.normalize: trimLower`
  (see the [`segments`](../relay-proxy/bootstrap-config.md#segments) section) and load the members trimmed and lowered
  too.

## Load members

```shell
# set layout
redis-cli SADD 'semaphore:segment:{beta}' alice carol
# keys layout
redis-cli SET flag:alice 1
```

`semaphore-cli segment import` replaces a whole set from a file or an S3 object without readers seeing a half-built set,
see [Segment](../tooling/segment.md):

```shell
semaphore-cli segment import --config relay.yaml --segments segments.yaml --segment beta --from beta-ids.txt
```

To replace a set by hand, build it under a temporary key with the same hash tag, then rename it over the live key:

```shell
redis-cli SADD 'semaphore:segment:{beta}:tmp' alice carol dave   # in batches
redis-cli RENAME 'semaphore:segment:{beta}:tmp' 'semaphore:segment:{beta}'
```

`RENAME` is atomic: a reader sees the old set or the new one. Deleting the live key and then rebuilding it is not: for a
moment the segment is not loaded (see [Missing key](#missing-key)).

## Make the relay read a segment again

Two ways. After either, a snapshot segment pulls the set again and a `lookup` segment drops its cached answers.

1. Bump the version key after you change the members. The relay reads it every `version.interval`:

   ```shell
   redis-cli SET semaphore:segment:beta:version "$(date +%s)"
   ```

2. For a set, swap to a new key: build the new set under another key, then save the definition with that key
   (`key: semaphore:segment:{beta-v2}`). The relay reads the new key at the next look. Going back is saving the
   old key again.

See [Make the relay pull a segment again](segments-store-setup.md#make-the-relay-pull-a-segment-again) for the YAML.

## Options

The options of the connection are keys of the [bootstrap file](../relay-proxy/bootstrap-config.md#connections-name); the
cache and breaker are the [`segments.resolver`](../relay-proxy/bootstrap-config.md#segments) section.

| Setting | Default | What it does |
|---|---|---|
| `lookupTimeout` | `100ms` | Bounds one lookup call |
| `keyPrefix` | `semaphore:segment:` | Prefix of the default keys |
| `atomic` | `true` | The existence check of `missingKey: unknown` (see below) |
| `script` | `false` | The existence check as one Lua script |
| `cluster` | `false` | A single address that is a cluster endpoint |
| `db` | `0` | Not with a cluster |
| `timeouts.connect` | `5s` | `1s` or more |
| `timeouts.read`, `timeouts.write` | `5s` | `1s` or more |
| `maxRetries`, `poolSize` | client defaults | `maxRetries` -1 turns the retries off |

## Missing key

Redis and Valkey delete a set that becomes empty, so an emptied segment and a missing one are the same. By default
nobody is in a segment that does not exist: replace a segment with a rename, not by deleting it and adding the members
again.

| `missingKey` | A non-member of a set whose key does not exist is |
|---|---|
| `notMember` (default) | not a member, and no `EXISTS` is sent |
| `unknown` | unknown: the segment is not loaded, and the `onError` policy applies (opt-in) |

A member is always a member. The `keys` layout cannot tell a missing member from a segment that is not loaded.

### Atomic existence check

- With `missingKey: unknown` the existence check is one transaction (`MULTI`/`EXEC`) by default, so the answer comes
  from one state of the set. The user needs `+multi +exec`.
- `atomic: false` sends the two commands without a transaction: a segment loaded for the first time can read as not a
  member until the answer leaves the cache (`negativeTtl`), never as a false member.
- `script: true` uses one Lua script (`+evalsha +eval`) instead.
- A read-only ACL without `+multi +exec` fails the start with an error that names `MULTI/EXEC`: add the two commands, or
  set `atomic: false`. `atomic: true` used to mean the Lua script; the script is `script: true` now.

## Limits

- **Cache memory:** each segment has its own cache of at most `lru.maxEntries` answers: the value of the segment, else `segments.lru.maxEntries` (the default for every segment), else 10,000. Each entry takes about 110 bytes plus the bytes of the id, and nothing caps the total across segments: 20 segments at 10,000 entries with 64-byte ids take about 35 MB.
- Needs Redis 6.2 or Valkey 7.2 (`SMISMEMBER`), `MULTI`/`EXEC` for the atomic check, `EVALSHA`/`EVAL` for `script`.
- The relay only reads, so a read-only ACL user is enough: see [the ACL line](segments-store-setup.md#security).
- A change of members shows after the next `version.interval`, or after the cache time for a `lookup`
  segment without a version: `ttl` for a member (30 s by default, `lru.ttl` of the segment or `segments.lru.ttl`), `negativeTtl` for an id that was
  not a member (5 s).
- An id longer than 512 bytes (`segments.resolver.maxIdBytes`) is never looked up: it is not a member (it can never be stored), with a healthy status, and the relay logs one warning each minute for the segment.
- In the `redis` connection, `timeouts.connect`, `timeouts.read` and `timeouts.write` must be `1s` or more.
- When the store is down the lookups answer as in [What happens when the store is down](segments-store-setup.md#what-happens-when-the-store-is-down).
