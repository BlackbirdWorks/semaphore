# Command line

`semaphore-cli` checks flag files, evaluates flags in a terminal, checks the bootstrap file of the relay and edits the
members of dynamic segments.

```shell
semaphore-cli lint flags.yaml
semaphore-cli evaluate --path flags.yaml --flag my-flag --ctx '{"targetingKey":"user-1"}'
semaphore-cli config validate bootstrap.yaml
```

## Install

- Download `semaphore-cli_<version>_<Os>_<arch>.tar.gz` (`.zip` on Windows) from
  [GitHub Releases](https://github.com/BlackbirdWorks/semaphore/releases).
- Or use the container image `ghcr.io/blackbirdworks/semaphore-cli:v<version>`. Its entry point is `/semaphore-cli`.
- `semaphore-cli --version` prints the version.

See also [install](../relay-proxy/install.md).

## Commands

| Command | What it does |
|---|---|
| [`evaluate`](evaluate.md) | Evaluate flags from a flag file |
| [`lint`](lint.md) | Check that a flag file is valid |
| [`config validate`, `config print`](config.md) | Check and print the bootstrap file |
| [`segment`](segment.md) | Import, add, remove and inspect the members of a dynamic segment |
| [`generate manifest`](generate.md) | (experimental) Build an OpenFeature flag manifest from a flag file |

## Output and exit codes

- Results go to stdout. Errors and messages go to stderr.
- Every command that fails exits with 1.
- `config validate` and `config print` exit with 2 for an invalid file.

## Limits

- `lint` and `evaluate` read flag files. They do not read the bootstrap file or segments files. Use `config validate`
  for the bootstrap file.

Next: [lint](lint.md), then [evaluate](evaluate.md).
