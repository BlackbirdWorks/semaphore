# Bitbucket

Reads flag files from one branch of a Bitbucket Cloud repository.

## Example

```yaml
version: 2
connections:
  repo:
    type: bitbucket
    repositorySlug: acme/flags
    branch: main
    bitbucketToken: {fromEnv: BITBUCKET_TOKEN}
flags:
  sources:
    - {connection: repo, key: flags/checkout.yaml}
```

## What the repository holds

One file for each flag file, on the branch. A repository cannot be listed, so you name every file with `key`.

```yaml
# flags/checkout.yaml
new-checkout:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `bitbucket` |
| `repositorySlug` | string | required | `workspace/repo` |
| `branch` | string | `main` | A branch, tag or commit |
| `bitbucketToken` | secret | none | Needed for a private repository |
| `endpoint` | string | `https://api.bitbucket.org` | The API address, without `/2.0` |
| `tls.caBundleFile` | string | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `timeouts.connect`, `responseHeader`, `request` | duration | `10s`, `20s`, `30s` | Time limits of one request |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Credentials and permissions

A public repository needs no token. For a private one use a repository or workspace access token with read access;
the relay sends it as a Bearer token.

## How changes are picked up

The relay asks again at every `flagSets.pollInterval`. A file that did not change is not downloaded again.

## Limits

- Every file is named with `key`; a `prefix` is refused.
- When the rate limit is used up, the source waits until the reset time the host sends, however far away it is, then tries once. Flags already loaded keep being served meanwhile. `SIGHUP` does not end the wait (connections change only on restart); restarting the relay does, and the first read after the restart asks the host again.
- A file that Bitbucket stops serving keeps its last flags until you remove its `key` line and send `SIGHUP`.

Next: [Flag file format](../../configure-flags/create-flags.md).
