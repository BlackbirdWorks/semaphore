# Evaluate

`semaphore-cli evaluate` tells you what a flag returns for a context. Use it to test a flag file or to debug.

The flag file `flags.yaml`:

```yaml
my-flag:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    percentage:
      enabled: 50
      disabled: 50
```

```shell
semaphore-cli evaluate --kind file --path flags.yaml --flag my-flag --ctx '{"targetingKey":"user-1"}'
```

It prints JSON:

```json
{
  "my-flag": {
    "trackEvents": true,
    "variationType": "enabled",
    "failed": false,
    "version": "",
    "reason": "SPLIT",
    "errorCode": "",
    "value": true,
    "cacheable": true
  }
}
```

Leave out `--flag` to evaluate every flag.

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `--kind`, `-k` | string | `file` | Where the flag file is: `file`, `http`, `github`, `gitlab`, `bitbucket`, `s3`, `googleStorage`, `configmap`, `mongodb`, `azureBlobStorage`, `postgresql` |
| `--path`, `-p` | string | none | Flag file path. Required for `file` |
| `--format`, `-f` | string | `yaml` | `yaml`, `json` or `toml` |
| `--flag` | string | all flags | Flag to evaluate |
| `--ctx` | JSON | `{}` | Evaluation context, for example `{"targetingKey":"user-1","country":"FR"}` |
| `--check-mode` | bool | `false` | Print the configuration that was read and do not evaluate |

Each other kind has its own options:

| Kind | Options |
|---|---|
| `http` | `--url`, `--method` (default `GET`), `--header` (repeatable), `--body`, `--timeout` |
| `github`, `gitlab`, `bitbucket` | `--repository-slug`, `--branch`, `--path`, `--auth-token`, `--base-url` (GitLab) |
| `s3` | `--bucket`, `--item` |
| `googleStorage` | `--bucket`, `--object` |
| `configmap` | `--namespace` (default `default`), `--config-map`, `--key` |
| `mongodb` | `--uri`, `--database`, `--collection` |
| `azureBlobStorage` | `--container`, `--object`, `--account-name`, `--account-key` |
| `postgresql` | `--uri`, `--table`, `--column` (repeatable) |

`--timeout` counts whole seconds (`--timeout 5` is five seconds); without it the call is bounded at 10 seconds.

## Limits

- Pass secrets with care: `--auth-token` and `--account-key` show in the process list.
- To test a date, put `{"semaphore":{"currentDateTime":"2030-01-01T00:00:00Z"}}` in the context. See
  [rollouts](../configure-flags/rollouts.md).
- It does not read segments, so a rule with a segment term sees "not a member".

Next: [lint](lint.md).
