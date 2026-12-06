# Config

`semaphore-cli config` checks the [bootstrap file](../relay-proxy/bootstrap-config.md) with the same strict reader the
relay uses. Run it before you start or reload a relay.

```shell
semaphore-cli config validate bootstrap.yaml
```

A good file prints `bootstrap.yaml: valid` and exits 0. A bad file prints the first error with the key path and the
line, and exits 2. With `bogus: 1` as the sixth line of a connection, the error on stderr is:

```text
ERROR error executing command: bootstrap.yaml: connections.control.bogus (line 6): unknown key: "bogus"
```

## Print the effective file

```shell
semaphore-cli config print --effective bootstrap.yaml
```

This prints what the relay would run with: defaults filled in and `SEMAPHORE_*` environment variables applied. Secrets
and admin keys print as `[REDACTED]`. References such as `fromEnv` print as written and are not resolved.

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `<file>` | path | none | The bootstrap file |
| `--output`, `-o` | `text` or `json` | `text` | `text` prints YAML for `print`. `json` prints one JSON document |
| `--effective` | bool | `false` | `print` only. Required |

With `--output json`, `validate` prints `{"file", "valid", "error": {"path", "line", "message"}}`. The `error` is there
only when the file is invalid.

## Limits

- Unknown keys, bad values and inline secrets are errors. A file without `version: 2` fails with `version 2 required`.
- Secret references are checked for their shape, not resolved.
- A file that cannot be read exits 1.
- It does not check flag set files or segments files.
- A short fragment of a file (only `segments`, say) fails: a full file names `flagSets.sources` or `flags.sources`.

Next: [lint](lint.md).
