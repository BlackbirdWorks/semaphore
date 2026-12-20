# Google Cloud Storage

Reads flag files from a Google Cloud Storage bucket.

## Example

```yaml
version: 2
connections:
  gcs:
    type: googleStorage
    bucket: acme-flags
    credentialsJson: {fromFile: /run/secrets/gcs-key.json}
flags:
  sources:
    - {connection: gcs, prefix: flags/}
```

## What the bucket holds

One object for each flag file, in `.yaml`, `.yml`, `.json` or `.toml`. A connection `prefix` puts every key below a
folder.

```text
acme-flags/
  flags/checkout.yaml
```

```yaml
# flags/checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `googleStorage` |
| `bucket` | string | required | The bucket name |
| `prefix` | string | none | A folder put before every key |
| `credentialsJson` | secret | ambient credentials | The key file of a service account |
| `endpoint` | string | Google | The JSON API address of an emulator; `https`, or `http` for a loopback host |
| `timeouts.request` | duration | `30s` | Time for one request, at most `10m` |
| `client` | block | none | HTTP transport settings, see [Client settings](#client-settings) |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

When `maxRequestsPerSecond` is smaller than what one poll needs, the next poll continues where the last one stopped: a round of reads keeps everything it paid for (the listing, the pages of a folder, the files it read) until a poll finishes without being cut, so no request is made twice in a round. Any value of 1 or more works. A full round takes about the requests of a round divided by the limit, in poll intervals, and a change in the bucket can take up to twice that to be served. The relay logs a warning, once for the round, when a round needs more than 3 polls: the limit is small for the number of flag set files.

## Client settings

The optional `client` block tunes the HTTP transport of the connection. Leave it out, or omit a key, and the relay keeps the transport it
has always built (the defaults in the table). A key that is not in the table, a value out of its range or a wrong type stops the start, and the error
names the key, never a value.

```yaml
version: 2
connections:
  flags-gcs:
    type: googleStorage
    bucket: acme-flags
    client:
      maxIdleConnsPerHost: 4
      responseHeaderTimeout: 30s
flags:
  sources:
    - {connection: flags-gcs, prefix: flags/}
```

| Key | Range | Meaning |
|---|---|---|
| `maxIdleConns` | 0 to 1024 (default 4) | Idle connections kept in all (0 is no limit) |
| `maxIdleConnsPerHost` | 0 to 1024 (default 4) | Idle connections kept for one host (0 is the Go default of 2, not no limit) |
| `maxConnsPerHost` | 0 to 1024 (default no limit) | Open connections to one host (0 is no limit) |
| `idleConnTimeout` | `0s` to `24h` (default `90s`) | How long an idle connection is kept (`0s` keeps it until the server closes it) |
| `tlsHandshakeTimeout`, `responseHeaderTimeout` | `0s` to `1m` | Waits of one request (defaults `10s`, `20s`; `0s` is no limit) |
| `expectContinueTimeout` | `0s` to `1m` | Wait for `100 Continue` (default none; `0s` sends the request body at once, without waiting) |
| `disableKeepAlives`, `forceAttemptHTTP2` | true or false (defaults `false`, `true`) | One connection for each request; HTTP/2 |
| `readBufferSize`, `writeBufferSize` | 0 to 1 MiB | Buffers of a connection (0 is the Go default) |

Every duration is a string such as `0s` or `2m`, and a number is an integer: a bare or quoted number for a duration and a quoted number for a count are refused. The retries stay with the relay, and no key changes the proxy, the dialer or the certificates.

## Credentials and permissions

Without `credentialsJson` the relay uses the application default credentials of its environment (the service account
of the pod or machine, or `GOOGLE_APPLICATION_CREDENTIALS`). The identity needs `storage.objects.list` and
`storage.objects.get` on the bucket; the role `roles/storage.objectViewer` has both.

## How changes are picked up

The relay lists the prefix at every `flagSets.pollInterval`. An object whose generation did not change is not
downloaded again.

## Limits

- A removed object removes its flags at the next poll.
- One source reads at most `flagSets.maxObjects` objects (default 20000) in a poll.
- With an `endpoint` and no `credentialsJson` the relay sends no credentials (for emulators).

Next: [Flag file format](../../configure-flags/create-flags.md).
