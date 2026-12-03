# Linter

Use [`semaphore-cli`](cli.md) `lint` to verify that Semaphore can parse and validate your flag configuration file.

> [!TIP]
> Run `semaphore-cli lint` in CI/CD pipelines to catch invalid flag configurations before deploying.

## Install the Command Line

See the [installation guide](cli.md) to install `semaphore-cli`.

## Use the linter

Pass the path to your flag configuration file and its format (`yaml`, `json`, or `toml`):

```shell
semaphore-cli lint /input/my-flag-config.yaml --format=yaml
```

## What it catches

- A file that does not parse.
- A flag the engine rejects: no variations, a missing default rule, a bad query, bad percentages, a duplicated rule name.
- A name written twice in the same object: a flag name at the top level, or a member name inside a flag (two `defaultRule`, two variations with the same name, two keys in `metadata`).

Example, a flag file whose flag has two `defaultRule` members:

```shell
$ semaphore-cli lint flags.yaml --format=yaml
ERROR: flags.yaml: invalid flag my-flag: duplicate name in field my-flag.defaultRule (repeated at line 7)
```

- The message names the flag, the dotted path of the field and where the repeat is: a line for YAML and TOML, a byte offset for JSON.
- Without this check the relay would load a JSON file with a repeated name and keep the last definition. The linter reports it so you can remove the one you do not want.
- JSON and TOML report the first repeat only; YAML lists every repeat.
- A JSON repeat that comes after a flag with a wrongly typed field is not reported until that flag is fixed.
- A name repeated inside the value of a variation (a variation whose value is an object) is reported too: the relay keeps the last one.
- When a file repeats a name and has another parse problem, both are reported, the repeats first.
- For TOML a repeat and another error cannot be shown together: the reader stops at its first failure.
- JSON reads `defaultRule`, `defaultrule` and `default_rule` as one name, so two of them in a flag are reported, and the message names the repeat as written (`f.default_rule`). YAML and TOML compare the names as written.
- A YAML anchor with a merge key (`<<: *base`) that overrides a member is not a duplicate.

The [validate endpoint](../relay-proxy/advanced-usage.md#validate-a-flag-file) applies the same checks.

## Use the linter in CI

Build `semaphore-cli` in your pipeline and run it against your flag files:

```yaml
name: "Lint flags"
on:
  pull_request:
jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          repository: BlackbirdWorks/semaphore
          path: semaphore
      - uses: actions/setup-go@v5
        with:
          go-version-file: semaphore/go.mod
      - run: cd semaphore && go build -o ../semaphore-cli ./cmd/cli
      - uses: actions/checkout@v4
        with:
          path: flags
      - run: ./semaphore-cli lint flags/path/to/your/config.yaml --format=yaml
```

## Lint feature flags programmatically

You can also validate a flag file in Go using the flag format model in the [Go module](../go-module/getting-started.md).
