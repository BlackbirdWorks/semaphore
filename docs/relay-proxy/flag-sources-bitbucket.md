# Flag sets from a Bitbucket repository

The relay can read its flag set files and flag files from files of one branch of a Bitbucket Cloud repository
(bitbucket.org). Use a connection of type `bitbucket`. How the relay serves the flags is the same as for S3: see
[flag sets from your buckets](flag-sources.md). The connection can also be the source of `flags.sources`. The Go
module retriever and the `evaluate` command are another thing: see
[the Bitbucket retriever](../integrations/retrievers/bitbucket.md).

- You change a flag set by committing to the branch. No restart.
- A new flag set also needs a `key` line in `flagSets.sources`, then `SIGHUP`: committing the file does not select it.
- Removing a flag set needs its `key` line removed, then `SIGHUP`: a file that Bitbucket stops answering is a problem of
  the moment, and the flag set keeps its last flags.
- A repository cannot be listed here, so you name each flag set file: the source has a `key`, never a `prefix`.
- A file that did not change is never loaded twice: the relay asks with the `ETag` when Bitbucket sends one, and
  compares the content otherwise.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the repository again.

## Example

```yaml
version: 2
connections:
  repo:
    type: bitbucket
    repositorySlug: acme/flags                   # workspace/repository
    branch: main                                 # optional, default main (a branch, tag or commit)
    bitbucketToken: {fromEnv: BITBUCKET_TOKEN}   # optional for a public repository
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
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml                     # the file flags/checkout.yaml of the branch
```

Write the workspace, the repository and the file paths as they appear in Bitbucket: `acme/flags`,
`flag sets/my flags.yaml`. The relay encodes them. A branch with a slash, such as `release/2`, is sent as one path
segment (`release%2F2`).

- A branch name with a slash is ambiguous in the `src` path of Bitbucket. Not verified against the real service: that
  Bitbucket accepts the branch written so.
- A commit hash, or a branch without a slash, is the safe choice. If a branch with a slash is not found, set `branch`
  to the commit hash.

## The token

- A public repository needs no token. A private one does.
- Use a repository access token or a workspace access token with read access to the repository, and nothing more.
  Check in Bitbucket which scope that is called.
- The relay sends it as `Authorization: Bearer <token>`, as GO Feature Flag does.
- App passwords (a user name and a password) use Basic authentication. The relay does not send that, and neither does
  GO Feature Flag. Use an access token instead.
- Write the token as `{fromEnv: NAME}` or `{fromFile: PATH}`, never as text in the bootstrap file.
- The relay sends it to the Bitbucket address of the connection only. It is never written to a log, an error, `/info`,
  `/readyz`, `/metrics` or a trace.

## What is not supported

- Bitbucket Server and Bitbucket Data Center. They have another API (`/rest/api/1.0/projects/...`). GO Feature Flag
  reads Bitbucket Cloud only, and so does the relay.
- Basic authentication (app passwords), see above.
- A `prefix`: a repository cannot be listed.

## The endpoint

`endpoint` is the address of the API without `/2.0`. The default is `https://api.bitbucket.org`. Set it only for a
proxy or a test server. A path prefix is fine, `https` is required (or `http` for a loopback host), and it carries no
user name, password, query or fragment.

```yaml
version: 2
connections:
  repo:
    type: bitbucket
    repositorySlug: acme/flags
    endpoint: https://bitbucket-proxy.example.com/api
    bitbucketToken: {fromFile: /run/secrets/bitbucket-token}
    tls:
      caBundleFile: /etc/ssl/company-ca.pem      # when the server has a private certificate authority
flagSets:
  sources:
    - {connection: repo, key: flagsets/checkout.yaml}
```

## Explicit files only

- Every flag set file and every flag file is one path in the repository. The relay reads exactly the keys you name.
- `flagSets.sources[].prefix` and a `prefix` entry in a flag set file are refused. The error names the setting.
- A key that is a directory is refused when the answer has the shape of the listing that Bitbucket documents for a
  directory (a JSON object with `pagelen` and a `values` list of `commit_file` or `commit_directory` entries). Not
  verified against the real service. A file is never refused for its media type: JSON, YAML and TOML files are all fine.
- To add a flag set, commit its file and add a `key` line to `flagSets.sources`, then send `SIGHUP`. A flag file needs
  no change to the bootstrap file: name it in its flag set file.
- A key ends in `.yaml`, `.yml` or `.json` (and `.toml` for a flag file): the format is taken from the extension.
- Commit the flag files before the flag set file that names them. A flag file that is not there is asked for again,
  with a growing wait: at the latest after 8 polls.

## The rate limit

- Bitbucket limits the requests you may send. The numbers depend on the plan and are not given here (not verified
  against the real service).
- When the limit is reached, Bitbucket is expected to answer `429`. The relay then does not call Bitbucket again before the reset
  time in `X-RateLimit-Reset` (a Unix time, when the answer has it) or the wait in `Retry-After`, whichever is later,
  and the flags keep being served.
- The polls in between fail at once and are logged; the first poll after that time reads the repository again.
- The relay reads what GO Feature Flag reads: `X-RateLimit-Limit` is taken as the count of requests that remain, and
  when it is zero or less on any answer, a `200` too, the relay sends no request before `X-RateLimit-Reset`. A reset
  time in the past holds nothing. `X-RateLimit-NearLimit` is read by GO Feature Flag and used for nothing; the relay
  does not read it.
- On top of that the relay reads `X-RateLimit-Remaining` and `Retry-After`, as the other repository sources do, and
  stops on every `429`.
- Not verified against the real service: which headers Bitbucket sends with a `429` on each plan. Without them the
  relay still stops on the `429` itself and uses `Retry-After` when it is there.
- `maxRequestsPerSecond` caps the requests of the connection if you share the token with other tools.
- A long `pollInterval` is the simplest way to stay far from the limit.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| `200` | The file is read (at most the size limits of [flag sources](flag-sources.md#limits)) |
| `304` | Unchanged |
| `404` | A flag set file that was served keeps its flags and the status shows the problem; a flag set file that was never there is not served yet. A missing flag file is a problem of the flag sets that name it |
| `401`, `403` | Refused: the token is wrong, expired or has no access. A flag set file that was served keeps its flags |
| `429`, `5xx`, a timeout, a network error | The flag sets keep what they served and the relay tries again at the next poll, with the usual backoff. After a `429` it sends no request before the reset time |

- Bitbucket may answer a branch name with a redirect to the address of the commit (not verified against the real
  service). The relay follows a redirect to the
  same host and port, with the token, and never one to another origin.
- Not verified against the real service: whether Bitbucket sends an `ETag` for a file. If it does not, the relay
  compares the content, so an unchanged file still causes no reload.

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `repositorySlug` | required | `workspace/repository` |
| `branch` | `main` | The branch, tag or commit that is read |
| `bitbucketToken` | none | The access token, as a secret |
| `endpoint` | `https://api.bitbucket.org` | The address of the API, without `/2.0` |
| `tls.caBundleFile` | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | `10s`, `20s`, `30s` | The longest a dial, the response headers and one request may take |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

When a flag set never appears and nothing is logged: a flag set file that answers `404` at start is waiting for the
file, so the relay shows nothing for it (no message, no entry in `/info`, and `/readyz` answers `200`). Check, in this
order:

1. `repositorySlug`: a typo, or the wrong workspace.
2. `branch`.
3. The `key` path, and that it is a file, not a directory.
4. That the file is committed on that branch.
5. That the token can read the repository.

A wrong token is reported: the relay logs `the pass failed` with a reason, keeps the last good flag sets and tries
again at the next poll.

- `the store refuses the object (denied)`: Bitbucket answered `401` or `403`. Check the token, its expiry and its read
  scope. An app password does not work: see [the token](#the-token).
- `the object does not exist` for a flag set file: only a flag set file that was served before and now answers `404`,
  or a flag file named by a flag set, shows this. The flag set keeps its flags, and `/info` shows it as invalid with
  `keptPrevious`. Check the same things as above.
- `the key is a directory`: the `key` names a directory.
- `the store could not be read now (error)` at every poll: the rate limit is used up, or Bitbucket is down. Wait, or
  lower the number of flag set files, or use a token of its own for the relay.
- A certificate error behind a proxy: set `tls.caBundleFile` to the authority that signed it.

See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `bitbucket` retriever reads one file. Here the repository is the connection and each file is a
`key`. The settings are the same ones: the repository slug, the branch (default `main`), the token and the address of
the API. See [the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
