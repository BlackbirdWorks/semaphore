# Flags in S3, audiences in Valkey

This page sets up one relay end to end: the flags are YAML files in an S3 bucket, and the members of the audiences
(segments) are in Valkey. The relay keeps nothing on disk. You write four files, load the members, start the relay and
check it. For a first run on your machine see [getting started with S3](getting-started-s3.md); this page is the
production shape.

You need `semaphore` (the relay) and `semaphore-cli` on your `PATH` ([install](install.md)), a bucket and a Valkey
server.

## 1. The flag file

A flag file lives in the bucket at `flags/checkout.yaml`. The rules name two segments, `beta` and `trial`:

```yaml
new-checkout:
  variations:
    enabled: true
    disabled: false
  targeting:
    - name: beta users
      query: targetingKey in segment("beta")
      variation: enabled
    - name: trial accounts
      query: targetingKey in segment("trial")
      variation: enabled
  defaultRule:
    variation: disabled
```

## 2. The flag set file and the segments file

A flag set file says which flag files and which segments files make one flag set. Put it in the bucket at
`flagsets/shop.yaml`. The flag set is named after the file, `shop`. Do not call it `default`: that name belongs to the
`flags` section of the bootstrap file. It has no `apiKeys`, so it is [public](public-flag-sets.md); add
`apiKeys: [<your-api-key>]` to require a key.

```yaml
flags:
  - key: flags/checkout.yaml
segments:
  - key: segments/audiences.yaml
```

The segments file defines two segments in lookup mode. Put it in the bucket at `segments/audiences.yaml`:

```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    connection: audiences
    mode: lookup
    layout: set
    key: "semaphore:segment:{beta}"
    missingKey: unknown
    onError: notMember
    lru: {ttl: 60s, negativeTtl: 10s}
  - name: trial
    connection: audiences
    mode: lookup
    layout: keys
    key: "semaphore:member:trial:"
    lru: {ttl: 60s, negativeTtl: 10s}
```

Save the three files as `checkout.yaml`, `shop.yaml` and `segments.yaml`, and copy them into the bucket:

```shell
aws s3 cp checkout.yaml s3://acme-flags/flags/checkout.yaml
aws s3 cp shop.yaml s3://acme-flags/flagsets/shop.yaml
aws s3 cp segments.yaml s3://acme-flags/segments/audiences.yaml
```

- `beta` is one Valkey set. `trial` is one Valkey key for each member: the key is the prefix plus the id.
- `mode: lookup` asks Valkey and keeps the answers in an LRU cache: `ttl` for a member, `negativeTtl` for a non-member.
  The defaults are `30s` and `5s`. See [cache of lookup segments](../configure-flags/segments-dynamic.md#cache-of-lookup-segments).
- One evaluation sends all its lookups for one segments file and one connection in a single round trip, whatever the
  mix of layouts and `missingKey` values. A lookup that the cache answers sends nothing.

`missingKey` says what a set that is not in Valkey means. `notMember` (the default) means nobody is in it, so the rule
does not match. `unknown` means the lookup is unanswered, and the `onError` of the segment decides (`notMember`,
`member` or `unknown`). A `keys` segment has no set to miss, so `missingKey` does not apply to it. Valkey removes an
empty set, so with `unknown` a segment that you emptied looks missing.

## 3. The bootstrap file

Save this as `bootstrap.yaml`. The relay reads the bucket and the Valkey server named here. Nothing else is stored: no disk is needed.

```yaml
version: 2
# cacheDir: /var/cache/semaphore   # optional: a saved copy that a restart serves at once
connections:
  control:
    type: s3
    region: eu-west-1
    bucket: acme-flags
  audiences:
    type: valkey
    addresses: ["valkey.internal:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
    tls: {enable: true}
    timeouts: {connect: 5s, io: 1s}
    lookupTimeout: 100ms
flagSets:
  pollInterval: 30s
  sources:
    - {connection: control, prefix: flagsets/}
```

- S3 credentials come from the environment of the relay (`credentials.type: chain`, the default): variables, or the role
  of the pod or machine (IRSA). The identity needs `s3:ListBucket` and `s3:GetObject`. See [AWS S3](../integrations/retrievers/aws-s3.md).
- `cacheDir` is optional. Leave it out and the relay keeps everything in memory.
- `tls.enable: true` turns TLS on. Add `tls.caBundleFile` for a private CA and `tls.serverName` when the certificate
  names another host. The password is read from the variable `VALKEY_PASSWORD`; it is never written in the file.
- `timeouts.connect` is the time for one dial (default `5s`). `timeouts.io` is the read and write time of one
  connection, from `1s` to `1m` and not below `lookupTimeout`. Unset, it is ten lookup timeouts, at least `1s`.
- `lookupTimeout` bounds one lookup of one evaluation (default `100ms`). A lookup that is not answered in time is
  unknown, the `onError` of the segment applies, and a late reply is dropped, never cached. Do not set it below three
  times the 99th percentile round trip that you measure. `segments.resolver.callTimeout` (default `2s`) is the outer
  bound. Waiters and the overdue check allow `50ms` (`DefaultWaitGrace`) past the effective timeout for a store finishing
  at its deadline or ignoring its context.
- The Valkey user needs `+multi +exec +smismember +exists +scard +sscan +hmget` and `+get` on the member keys of its
  segments, for the key patterns of your segments. At start the relay checks that a user can run `SSCAN` and `GET` for each
  segment in snapshot mode, and names the missing command. See [dynamic segments](../configure-flags/segments-dynamic.md#limits).

Check the file before you start. The command reports the path and line of every error:

```shell
semaphore-cli config validate bootstrap.yaml
```

```text
bootstrap.yaml: valid
```

### The `retry` block

Flags come from S3 here, so you do not need `retry` on the Valkey connection. A `retry` block turns on the client's
retry of a read that failed with a network error, for every use of the connection, lookups included. A retry runs
behind the lookup deadline and can repeat a stalled command, so leave it out for segments. Where Valkey also holds flag
files, write it as a block (`retry: true` is refused):

```yaml
connections:
  audiences:
    type: valkey
    addresses: ["valkey.internal:6379"]
    retry:
      attempts: 3     # re-reads of a changed flag key, 0 to 10; 0 turns all retry off
      backoff: 50ms   # pause between two tries, up to 10s
```

See [Valkey](../integrations/retrievers/valkey.md#when-a-value-changes-during-a-read) for the three states of the block.

## 4. Load the members

`semaphore-cli segment` reads the connection from the bootstrap file and the keys from the segments file. Keep a copy
of the segments file next to the bootstrap file, then:

```shell
semaphore-cli segment add --config bootstrap.yaml --segments segments.yaml --segment beta alice carol
semaphore-cli segment add --config bootstrap.yaml --segments segments.yaml --segment trial acme-42
semaphore-cli segment stat --config bootstrap.yaml --segments segments.yaml --segment beta
```

The relay only reads Valkey. A lookup segment is announced by the change itself: relays that follow the segment drop
its cached answers within one interval (`5s` by default). A change that you make by hand (`SADD`) is not announced:
see [how changes are picked up](../configure-flags/segments-dynamic.md#how-changes-are-picked-up). More commands,
`import` from a file or S3 included: [segment](../tooling/segment.md). To write members from Go: [write segments from Go](../configure-flags/segments-sdk.md).

## 5. Check that it works

Start the relay with an ops listener, and wait for readiness:

```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1031 --ops-listen 127.0.0.1:1032 &
until curl -sf http://127.0.0.1:1032/readyz > /dev/null; do sleep 1; done
```

The log has one line for each connection, for example `connection check passed connection=control kind=s3` and
`connection check passed connection=audiences kind=valkey`; a failed one says why (`error=auth`, `refused`, `dns`, `tls`,
`timeout`, `not_found`, `permission`), see [the connection check](troubleshooting.md#the-connection-check-at-start).
`/readyz` answers 200 only after every source was read once. A source that fails its first read (IAM, a wrong bucket)
keeps it at 503 `flag-source-unread` and the log names the source. With `segments.waitForStores` (default `true`) it
also waits for the first connection to each segment store (`waiting-for-segment-stores`). Once ready, it stays ready
through an outage and serves the last good flags. See [probes and metrics](probes-and-metrics.md).

Evaluate for a member of `beta`, and for someone who is in no segment:

```shell
curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'Content-Type: application/json' \
  -d '{"context": {"targetingKey": "alice"}}'
```

```json
{"key":"new-checkout","value":true,"reason":"TARGETING_MATCH","variant":"enabled","metadata":{"evaluatedRuleName":"beta users"}}
```

With `"targetingKey": "dave"` no rule matches and the default rule answers: `{"key":"new-checkout","value":false,"reason":"TARGETING_MATCH","variant":"disabled","metadata":{"semaphore_defaultRule":true}}`.
If you set `apiKeys`, send `-H 'X-API-Key: <your-api-key>'`. When Valkey cannot answer, the reply carries
`"metadata":{"semaphore_segmentStatus":"STORE_ERROR"}` and the rule follows `onError`.

## 6. Watch these five metrics

Prometheus scrapes `/metrics` on the ops listener. Start with these:

| Metric | Alert when |
|---|---|
| `semaphore_flagsource_pass_failures_total` | It rises: a pass over the bucket failed and the previous flags stay served |
| `semaphore_config_age_seconds` | It keeps growing: nothing was read for longer than your `pollInterval` |
| `semaphore_segment_unknown_total{connection,reason}` | It rises. `reason="timeout"` is a Valkey that answers too slowly for `lookupTimeout`; `store` is an error; `unanswered` is a store that replied without an answer (a missing set with `missingKey: unknown` is counted as `result="absent"` in `semaphore_segment_lookups_total`, not here); `circuit_open` is the breaker holding lookups back |
| `semaphore_segment_reconnects_total{connection,result}` | `failed` rises: after a cut connection the relay reopens it in the background under `timeouts.connect`, and it cannot. Lookups meanwhile end unknown at `lookupTimeout`. In a Valkey Cluster only the lookups for the shard that is reopening wait |
| `semaphore_requests_total{code}` | `5xx` rises. Labels include `code`, `method` and `url` |

`semaphore_segment_lookups_total{connection,result}` (`hit` is the cache) shows how much the cache saves. All names are
in [probes and metrics](probes-and-metrics.md#metrics).

## If it does not work

- `/readyz` stays `503` with `flag-source-unread`: the relay cannot read the bucket (wrong `bucket` or `region`, or no
  `s3:ListBucket`). The log names the source and says the pass failed. Check the bucket name and the identity.
- A flag set is missing and the log says "a flag set file is not usable": the file is refused and the others go on. A
  flag set file named `default` is refused (`default` is the flag set of the `flags` section of the bootstrap file), and
  so is a name that is not lowercase letters, digits and `-`. Name the file `shop.yaml`.
- The log reports a flag set file with invalid content, or with a flag file that is not there, once, after the same
  problem was found on two complete passes in a row, whatever the content of the file is in between (a tool that
  rewrites it on every cycle is told once, not on every cycle). Write the flag set file and its flag files in any
  order: a pass that falls between the two writes logs nothing. A flag set file that is gone or cannot be read is
  not given this wait: it is told on the first complete pass. The log
  line names the file, the flag set, the rule and what the relay serves meanwhile (the last good version, or nothing
  for a file that was never valid). When the content is fixed, one `info` line says so.
- Every evaluation of a segment rule answers as `onError` says and carries `"semaphore_segmentStatus":"STORE_ERROR"`:
  Valkey is unreachable (`semaphore_segment_unknown_total{reason="store"}` rises, then `timeout` for a slow server;
  `semaphore_segment_reconnects_total{result="failed"}` while the relay cannot reopen). `/readyz` stays `200`. Check
  `addresses`, `tls` and the ACL of the user.
- A member is not found, and the answer is `false`: a missing key is `notMember` by default, so the rule does not
  match and nothing is counted. With `missingKey: unknown` the lookup is unanswered (counted as `result="absent"` in
  `semaphore_segment_lookups_total`) and `onError` decides. Check the key and the prefix in the segments file with `semaphore-cli segment stat`.
- `401` on every request: the flag set has `apiKeys` and no flag set is public. Send `X-API-Key`, or add a flag set
  with `public: true` (see [public flag sets](public-flag-sets.md)). A wrong key is `401` too.

## Next steps

- [Dynamic segments](../configure-flags/segments-dynamic.md): every field, the `set` and `keys` layouts, cache and limits.
- [Deployment](deployment.md): probes, `cacheDir` and a read-only file system on Kubernetes.
