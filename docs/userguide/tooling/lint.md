# Lint

`semaphore-cli lint` checks that a flag file can be read and that every flag is valid. Run it in your pipeline before
you ship flag changes.

```shell
semaphore-cli lint flags.yaml
semaphore-cli lint flags.json --format json
```

A good file prints `Valid Semaphore configuration` and exits 0. A bad file prints one `ERROR` line for each problem and
exits 1:

```text
ERROR  flags.yaml: invalid flag f: validating the flag: all variations should have the same type
```

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `<config_file>` | path | none | The flag file |
| `--format`, `-f` | string | `yaml` | `yaml`, `json` or `toml` |

## What it catches

- A file that does not parse.
- A flag that is not valid: no variations, mixed types, no `defaultRule`, a bad query, bad percentages, an unknown
  variation name, a repeated rule name.
- A name written twice in one object, for example two `defaultRule` in a flag. The message gives the line (YAML,
  TOML) or the byte offset (JSON).

## Use it in CI

```yaml
- run: semaphore-cli lint flags/prod.yaml
```

## Limits

- It checks one file at a time and only the flag format. Segments files are checked when the relay reads them.
- A flag file that lints cleanly can still be refused by a relay if its date has no time zone. Write dates with a zone,
  see [rollouts](../configure-flags/rollouts.md).
