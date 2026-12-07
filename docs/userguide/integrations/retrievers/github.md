# GitHub

Reads flag files from one branch of a GitHub repository. Use it when you review flag changes as commits and pull
requests.

## Example

```yaml
version: 2
connections:
  repo:
    type: github
    repositorySlug: acme/flags
    branch: main
    githubToken: {fromEnv: GITHUB_TOKEN}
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
| `type` | string | required | `github` |
| `repositorySlug` | string | required | `owner/repo` |
| `branch` | string | `main` | A branch, tag or commit |
| `githubToken` | secret | none | Needed for a private repository |
| `appId`, `installationId` | integer | none | GitHub App login, instead of a token |
| `appPrivateKey` | secret | none | The PEM key of the App; set all three App keys or none |
| `endpoint` | string | `https://api.github.com` | The API of GitHub Enterprise Server, `https://host/api/v3` |
| `tls.caBundleFile` | string | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `timeouts.connect`, `responseHeader`, `request` | duration | `10s`, `20s`, `30s` | Time limits of one request |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

## Credentials and permissions

A public repository needs no token. For a private one use a fine-grained token limited to the repository with
**Contents: read-only**, or a GitHub App with the same permission.

## How changes are picked up

The relay asks again at every `flagSets.pollInterval`. A file that did not change is not downloaded again.

## Limits

- Every file is named with `key`; a `prefix` is refused.
- When the rate limit is used up, the source waits until the reset time the host sends, however far away it is, then tries once. Flags already loaded keep being served meanwhile. `SIGHUP` does not end the wait (connections change only on restart); restarting the relay does, and the first read after the restart asks the host again.
- A file that GitHub stops serving keeps its last flags until you remove its `key` line and send `SIGHUP`.

Next: [Flag file format](../../configure-flags/create-flags.md).
