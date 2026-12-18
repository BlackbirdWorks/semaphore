# Flag sets from a GitHub repository

The relay can read its flag set files and flag files from files of one branch of a GitHub repository. Use a
connection of type `github`. How the relay serves the flags is the same as for S3: see
[flag sets from your buckets](flag-sources.md). The connection can also be the source of `flags.sources`.

- You add, change and remove flag sets by committing to the branch. No restart. Removing a flag set also needs its
  `key` line removed from `flagSets.sources`, then `SIGHUP`: a file that GitHub stops answering is a problem of the
  moment, and the flag set keeps its last flags.
- A repository cannot be listed here, so you name each flag set file: the source has a `key`, never a `prefix`.
- A file that did not change is not downloaded again, and with a token the check costs nothing against the GitHub rate limit.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the repository again.

## Example

```yaml
version: 2
connections:
  repo:
    type: github
    repositorySlug: acme/flags                   # owner/repo
    branch: main                                 # optional, default main (a branch, tag or commit)
    githubToken: {fromEnv: GITHUB_TOKEN}         # optional for a public repository
    maxRequestsPerSecond: 5                      # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: repo, key: flagsets/checkout.yaml}   # the file flagsets/checkout.yaml of the branch
    - {connection: repo, key: flagsets/search.yaml}
```

A flag set file in the repository is written as in [flag sets from your buckets](flag-sources.md#the-flag-set-file).
Its flag files are `key` entries, read from the same repository and branch:

```yaml
apiKeys: [<your-api-key>]
flags:
  - key: flags/checkout.yaml                     # the file flags/checkout.yaml of the branch
```

## The token

- A public repository needs no token. A private one does.
- Use a fine-grained personal access token, limited to the repository, with the permission **Contents: read-only**
  and nothing else. A classic token needs the `repo` scope for a private repository: prefer the fine-grained one.
- Write the token as `{fromEnv: NAME}` or `{fromFile: PATH}`, never as text in the bootstrap file.
- The token is sent to the GitHub address of the connection only. It is never written to a log, an error, `/info`,
  `/readyz`, `/metrics` or a trace.
- To use a GitHub App instead of a token, see [GitHub App authentication](#github-app-authentication).

## GitHub App authentication

A GitHub App has no personal token that expires with a person. The relay signs a short-lived JWT with the private key of
the App, exchanges it for an installation token and renews that token in memory before it expires.

1. In GitHub, create an App (Settings, Developer settings, GitHub Apps) with the repository permission **Contents:
   read-only** and nothing else. Note the **App ID**.
2. Generate a private key for the App and keep the `.pem` file.
3. Install the App on the repository (or the organisation). The number at the end of the address of the installation
   page is the **installation ID**.
4. Set the three settings. Set either them or `githubToken`, never both: a connection with both, or with only some of
   the three, is refused at start and the error names the connection.

```yaml
version: 2
connections:
  repo:
    type: github
    repositorySlug: acme/flags
    appId: 123456
    installationId: 7890123
    appPrivateKey: {fromFile: /run/secrets/github-app.pem}   # or {fromEnv: NAME}; never text in the file
flagSets:
  sources:
    - {connection: repo, key: flagsets/checkout.yaml}
```

- The key is a PEM file, as GitHub issues it (PKCS#1) or PKCS#8.
- The JWT lives 9 minutes and is dated one minute back, for a clock that runs ahead of GitHub.
- The installation token is asked for with the first read, kept in memory only and renewed 5 minutes before its
  `expires_at`. Reads that come while it is renewed wait for one exchange, and a read whose context ends (a
  shutdown, for example) stops waiting at once. GitHub issues tokens of one hour: a later expiry is taken as 70
  minutes, and the relay never starts two exchanges less than 10 seconds apart.
- When a renewal fails, the relay keeps using the token that is still valid and tries again after 10 seconds. When the
  token has expired and the exchange still fails, the read fails like any other store outage: the flag sets keep the
  flags they served and the relay tries again at the next poll.
- When GitHub answers a read with `401` (the token was revoked before it ended), the relay drops that token and asks
  for a new one, then repeats the read once. Inside the 10 seconds after the last exchange it does not ask: that
  read fails, and the next one after the pause gets a new token.
- A first exchange that GitHub answers with `403` and a rate limit (no request left, or a `Retry-After`) is a retryable
  error, not a refusal.
- A first exchange that GitHub refuses (`401`, `403`, `404` or `422`: a wrong key, App ID or installation ID) is
  reported as a refused store, like a wrong token.
- With `endpoint` set, the exchange goes to your GitHub Enterprise Server too.
- The key, the JWT and the installation token are never written to disk, a log, an error, `/info`, `/readyz`,
  `/metrics` or a trace. The exchange is a traced request like the others.
- If the App loses access to the repository (or the installation is removed from it), GitHub answers `404` to a file
  request, and the relay cannot tell that from a deleted file. The served flag sets keep their last flags and the
  status shows the problem, as for any `404`. Check the installation when `404` appears for every file at once.
- This was tested against a fake of the GitHub API only, never against a real GitHub App.

## GitHub Enterprise Server

Set `endpoint` to the API address of your server:

```yaml
version: 2
connections:
  repo:
    type: github
    repositorySlug: platform/flags
    endpoint: https://github.example.com/api/v3
    githubToken: {fromFile: /run/secrets/github-token}
    tls:
      caBundleFile: /etc/ssl/company-ca.pem      # when the server has a private certificate authority
flagSets:
  sources:
    - {connection: repo, key: flagsets/checkout.yaml}
```

## Explicit files only

- Every flag set file and every flag file is one path in the repository. The relay reads exactly the keys you name.
  A GitHub source has no directory setting, like the HTTP, GitLab and Bitbucket sources and like GO Feature Flag: it
  names its files with `key`.
- `flagSets.sources[].prefix` and a `prefix` entry in a flag set file are refused. The error names the setting.
- To add a flag set, commit its file and add a `key` line to `flagSets.sources`, then send `SIGHUP`. A flag file needs
  no change to the bootstrap file: name it in its flag set file.
- A key ends in `.yaml`, `.yml` or `.json` (and `.toml` for a flag file): the format is taken from the extension.
- Commit the flag files before the flag set file that names them. A flag file that is not there is asked for again,
  with a growing wait: at the latest after 8 polls.

## The rate limit

- GitHub limits the requests of a token (5,000 an hour for a personal access token, 60 an hour without one).
- The relay asks with the `ETag` of the file. An unchanged file is answered `304`.
- With a token, GitHub does not count a `304` against the limit: a poll that finds nothing new is free, and a poll
  interval of 30 seconds is fine.
- Without a token that exemption does not apply: a `304` can count against the 60 requests an hour. Use a token, or a
  long poll interval, for a public repository.
- Only a changed file is downloaded.
- When the limit is reached, GitHub answers `403` or `429` with the time it resets (or a `Retry-After`). The relay does
  not call GitHub again before that time, and the flags keep being served.
- The polls in between fail at once and are logged; the first poll after the reset time reads the repository again.
- `maxRequestsPerSecond` caps the requests of the connection if you share the token with other tools.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| `200` | The file is read (at most the size limits of [flag sources](flag-sources.md#limits)) |
| `304` | Unchanged |
| `404` | A flag set file that was served keeps its flags and the status shows the problem; a flag set file that was never there is not served yet. A missing flag file is a problem of the flag sets that name it |
| `401`, or `403` without a rate limit | Refused: the token is wrong, expired or has no access. A flag set file that was served keeps its flags |
| `403` or `429` with the rate limit used up, `5xx`, a timeout, a network error | The flag sets keep what they served and the relay tries again at the next poll, with the usual backoff. After a rate limit answer it sends no request before the reset time |

GitHub answers `404`, not `401`, for a private repository that the token cannot see: check the token before the
name.

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `repositorySlug` | required | `owner/repo` |
| `branch` | `main` | The branch, tag or commit that is read |
| `githubToken` | none | The access token, as a secret. Not together with the App settings |
| `appId`, `installationId` | none | The GitHub App and its installation: all three App settings or none |
| `appPrivateKey` | none | The private key of the App (PEM), as a secret |
| `endpoint` | `https://api.github.com` | The API address, for GitHub Enterprise Server: `https://host/api/v3` |
| `tls.caBundleFile` | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | `10s`, `20s`, `30s` | The longest a dial, the response headers and one request may take |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- A redirect to another host or port is not followed, and the token never leaves for another origin.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

When a flag set never appears and nothing is logged: a flag set file that answers `404` at start is waiting for the
file, so the relay shows nothing for it (no message, no entry in `/info`, and `/readyz` answers `200`). Check the
repository name, the branch, the `key` path, that the file is committed, and that the token can see a private
repository (GitHub answers `404`, not `403`).

A wrong token or App setting is reported: the relay logs `the pass failed` with a reason, keeps the last good flag sets and tries
again at the next poll.

- `the store refuses the object (denied)`: GitHub answered `401` or `403`. Check the token, its expiry and that it can
  read the contents of the repository.
- `the object does not exist` for a flag set file: only a flag set file that was served before and now answers `404`,
  or a flag file named by a flag set, shows this. The flag set keeps its flags, and `/info` shows it as invalid with
  `keptPrevious`.
- `the store could not be read now (error)` at every poll: the rate limit is used up, or GitHub is down. Wait, or
  lower the number of flag set files, or use a token of its own for the relay.
- A certificate error with GitHub Enterprise Server: set `tls.caBundleFile` to the authority that signed it.

See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `github` retriever reads one file. Here the repository is the connection and each file is a
`key`. As in GO Feature Flag, nothing is sent to GitHub before the reset time of the rate limit.
See [the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
