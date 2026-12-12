# Valkey

Reads flag files from the string keys of a Valkey server. It works like [Redis](redis.md). The same connection can also serve
[dynamic segments](../../configure-flags/segments-dynamic.md).

## Example

```yaml
version: 2
connections:
  valkey:
    type: valkey
    addresses: ["valkey.internal:6379"]
    username: semaphore
    password: {fromEnv: VALKEY_PASSWORD}
flags:
  sources:
    - {connection: valkey, prefix: flags/}
```

## What the server holds

One string key for each flag file. The key ends in `.yaml`, `.yml`, `.json` or `.toml`; the value is the file.

```shell
valkey-cli -x SET flags/checkout.yaml < checkout.yaml
```

```yaml
# checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

`flagFiles` stores one flag in each key, as for Redis.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `valkey` |
| `addresses` | list of strings | required unless `sentinel` | `host:port`; a cluster is found by the client |
| `sentinel.masterName`, `sentinel.addresses` | string, list | none | Valkey Sentinel instead of `addresses` |
| `username` | string | none | The login |
| `password` | secret | none | `fromEnv` or `fromFile` |
| `db` | integer | `0` | The database; not with a cluster |
| `tls.enable` | boolean | `false` | Turns TLS on |
| `tls.caBundleFile` | string | system roots | A PEM file; needs `tls.enable` |
| `tls.serverName` | string | none | Needs `tls.enable` |
| `timeouts.connect` | duration | `5s` | Time for one dial |
| `timeouts.io` | duration | `1s` | Read and write timeout, `1s` to `1m` |
| `pipelining` | string | `auto` | `auto` or `always` |
| `forceSingleClient` | boolean | `false` | One address only; skips the cluster probe |
| `retry` | boolean | `false` | Lets the client send a failed read again |
| `flagFiles[].key`, `flagFiles[].prefix` | string | none | One flag for each key |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Credentials and permissions

The relay only reads, with `SCAN`, `STRLEN`, `GETRANGE` and `EXISTS`, and for a `flagFiles` entry also with `MULTI`, `EXEC`, `ZCARD`, `ZRANGEBYSCORE` and `TIME` (it reads the sorted set `<prefix>:updated`, which the key pattern must cover):

```shell
valkey-cli ACL SETUSER semaphore on '>change-me' '~flags/*' -@all +getrange +strlen +exists +scan +multi +exec +zcard +zrangebyscore +time
```

Without the last five commands a flag file is still read, in full at every poll, and the relay logs an error once; it does not send the refused commands again for 10 minutes.

A single server needs nothing more. For a cluster, add `+cluster|slots` to the line.

## How changes are picked up

The relay reads the prefix of a `flagFiles` entry at every `flagSets.pollInterval`. A value is loaded again only when its content changed.

A key that changes at every one of the five reads of a poll is logged as `the key kept changing while it was read`: the flags stay as they were and the next poll reads it again.

### The index: a sorted set `<prefix>:updated`

A prefix that has the sorted set `<prefix>:updated` (a writer keeps it: its members are the flag keys, its scores the time of the change) is read from that set:

- A poll where nothing changed is one small transaction on the set.
- A full read (at the start, and every 10 minutes as a backstop) takes the flag keys from the members of the set and reads those keys, in batches. It costs the number of flags, not the number of keys of the database. Segments of the `keys` layout (one key for each member, possibly millions) can share the database.
- **A key the set does not list is still served.** Once at the start and then once each hour the relay runs one `SCAN MATCH <prefix>*` over the database (the drift scan) to find keys under the prefix with no member. It serves them, and it logs a warning with their number (`keys under the prefix have no member in the sorted set`). Add them to the set (`ZADD`) so that a poll sees their changes; until then every poll reads the whole file.
  - A key that the writer lists is seen within a poll.
  - A key that nobody lists is seen at the next full read after the hour of the last drift scan: up to one hour plus the interval between full reads (10 minutes) after it was written.
  - A deleted key is gone at the next read, listed or not. A member whose key is gone is not served, and the relay logs once that the set and the keys differ.
  - To add a flag, add its member first (with the time of the server), then its key (the writer rule is in the package documentation of `keysync`).
- Every command of the read is a read command, so a read-only replica serves it (the secondary region of a Global Datastore).

### A prefix with no index

A prefix without the set is found by `SCAN MATCH <prefix>*` over the **whole database**, at every poll, and every value under it is read again. The relay says so once in the log (`the prefix has no sorted set <prefix>:updated ... by a SCAN of the whole database`). The cost is every key of the database, every poll: keep such flags in a database of their own (`db`), or let the writer keep the sorted set. Verified against a real Valkey: with 200 flags and 100,000 other keys the first read of an indexed prefix sent the `SCAN` of the drift scan (at least 100 calls, one for each 1,000 keys) and a full read 10 minutes later sent none, and the read with no index sent that many at every full read.

The relay does not build the index. There is no command in this release that builds it from existing keys: have the writer keep it, or add the members once with `ZADD <prefix>:updated <unix milliseconds> <flag key>` for each key.

## Limits

- A listing reads every value under its prefix at each poll: keep the prefix to flag files.

Next: [Flag file format](../../configure-flags/create-flags.md).
