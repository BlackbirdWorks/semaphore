# Flag sets from a GitLab project

The relay can read its flag set files and flag files from files of one branch of a GitLab project (gitlab.com or a
self-managed GitLab). Use a connection of type `gitlab`. How the relay serves the flags is the same as for S3: see
[flag sets from your buckets](flag-sources.md). The connection can also be the source of `flags.sources`.

- You change a flag set by committing to the branch. No restart.
- A new flag set also needs a `key` line in `flagSets.sources`, then `SIGHUP`: committing the file does not select it.
- Removing a flag set needs its `key` line removed, then `SIGHUP`: a file that GitLab stops answering is a problem of
  the moment, and the flag set keeps its last flags.
- A project cannot be listed here, so you name each flag set file: the source has a `key`, never a `prefix`.
- A file that did not change is never loaded twice: the relay asks with the `ETag` when GitLab answers it, and compares
  the content otherwise.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the project again.

## Example

```yaml
version: 2
connections:
  repo:
    type: gitlab
    repositorySlug: acme/platform/flags          # group/project, nested groups allowed, or a numeric project ID
    branch: main                                 # optional, default main (a branch, tag or commit)
    gitlabToken: {fromEnv: GITLAB_TOKEN}         # optional for a public project
    maxRequestsPerSecond: 5                      # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: repo, key: flagsets/checkout.yaml}   # the file flagsets/checkout.yaml of the branch
    - {connection: repo, key: flagsets/search.yaml}
```

A flag set file in the project is written as in [flag sets from your buckets](flag-sources.md#the-flag-set-file).
Its flag files are `key` entries, read from the same project and branch:

```yaml
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml                     # the file flags/checkout.yaml of the branch
```

Write the project and the file paths as they appear in GitLab: `acme/platform/flags`, `flag sets/my flags.yaml`.
The relay encodes them. The numeric project ID of the project (`"12345"`) works in place of the path.

## The token

- A public project needs no token. A private one does.
- Use a project access token, a group access token or a personal access token with the scope **`read_repository`**
  and nothing else. GitLab documents this scope for reading repository files; check in GitLab which role your token
  needs on the project. The scope `api` also works, but gives more than needed.
- Write the token as `{fromEnv: NAME}` or `{fromFile: PATH}`, never as text in the bootstrap file.
- The relay sends it in the `PRIVATE-TOKEN` header to the GitLab address of the connection only. It is never written to
  a log, an error, `/info`, `/readyz`, `/metrics` or a trace.

## Self-managed GitLab

Set `endpoint` to the address of your instance, without `/api/v4`. A path prefix is fine:

```yaml
version: 2
connections:
  repo:
    type: gitlab
    repositorySlug: platform/flags
    endpoint: https://example.com/gitlab         # or https://gitlab.example.com
    gitlabToken: {fromFile: /run/secrets/gitlab-token}
    tls:
      caBundleFile: /etc/ssl/company-ca.pem      # when the server has a private certificate authority
flagSets:
  sources:
    - {connection: repo, key: flagsets/checkout.yaml}
```

## Explicit files only

- Every flag set file and every flag file is one path in the project. The relay reads exactly the keys you name.
- `flagSets.sources[].prefix` and a `prefix` entry in a flag set file are refused. The error names the setting.
- To add a flag set, commit its file and add a `key` line to `flagSets.sources`, then send `SIGHUP`. A flag file needs
  no change to the bootstrap file: name it in its flag set file.
- A key ends in `.yaml`, `.yml` or `.json` (and `.toml` for a flag file): the format is taken from the extension.
- Commit the flag files before the flag set file that names them. A flag file that is not there is asked for again,
  with a growing wait: at the latest after 8 polls.

## The rate limit

- GitLab limits the requests a user or an address may send in a minute. The limits are set by the GitLab
  administrator.
- When the limit is reached, GitLab answers `429` with `Retry-After` and the time it resets. The relay does not call
  GitLab again before that time, and the flags keep being served.
- The polls in between fail at once and are logged; the first poll after the reset time reads the project again.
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

GitLab answers `404`, not `401`, for a private project that the request cannot see, and also for a path that is a
directory: check the token and the path before anything else.

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `repositorySlug` | required | `group/project`, or `group/subgroup/project`, or the numeric project ID (write it in quotes: `"12345"`) |
| `branch` | `main` | The branch, tag or commit that is read |
| `gitlabToken` | none | The access token, as a secret |
| `endpoint` | `https://gitlab.com` | The address of a self-managed GitLab, without `/api/v4` |
| `tls.caBundleFile` | system roots | A PEM file of extra certificate authorities |
| `tls.minVersion` | `1.2` | `1.2` or `1.3` |
| `timeouts.connect`, `timeouts.responseHeader`, `timeouts.request` | `10s`, `20s`, `30s` | The longest a dial, the response headers and one request may take |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- A redirect to another host or port is not followed, and the token never leaves for another origin.
- `endpoint` is `https`, or `http` for a loopback host, and carries no user name, password, query or fragment.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

When a flag set never appears and nothing is logged: a flag set file that answers `404` at start is waiting for the
file, so the relay shows nothing for it (no message, no entry in `/info`, and `/readyz` answers `200`). Check, in this
order:

1. `repositorySlug`: a typo, or the wrong group.
2. `branch`.
3. The `key` path, and that it is a file, not a directory.
4. That the file is committed on that branch.
5. That the token can read the project. GitLab answers `404`, not `403`, for a project the token cannot see.

A wrong token is reported: the relay logs `the pass failed` with a reason, keeps the last good flag sets and tries
again at the next poll.

- `the store refuses the object (denied)`: GitLab answered `401` or `403`. Check the token, its expiry and its
  `read_repository` scope.
- `the object does not exist` for a flag set file: only a flag set file that was served before and now answers `404`,
  or a flag file named by a flag set, shows this. The flag set keeps its flags, and `/info` shows it as invalid with
  `keptPrevious`. Check the same things as above.
- `the store could not be read now (error)` at every poll: the rate limit is used up, or GitLab is down. Wait, or lower
  the number of flag set files, or use a token of its own for the relay.
- A certificate error with a self-managed GitLab: set `tls.caBundleFile` to the authority that signed it.

See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `gitlab` retriever reads one file. Here the project is the connection and each file is a `key`. The
settings are the same ones: the project path, the branch (default `main`), the token and the address of the instance.
See [the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
