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

The relay scans the prefix at every `flagSets.pollInterval`. A value is loaded again only when its content changed.

## Limits

- A listing reads every value under its prefix at each poll: keep the prefix to flag files.

Next: [Flag file format](../../configure-flags/create-flags.md).
