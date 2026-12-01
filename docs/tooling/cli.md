# Command Line

The Semaphore CLI (`semaphore-cli`) lets you work with Semaphore in your terminal.

Supported commands:

- [`evaluate`](evaluate.md): Evaluate feature flags directly in your terminal.
- [`lint`](linter.md): Validate a flag configuration file format.
- [`generate`](generate.md): Generate an OpenFeature flag manifest for the OpenFeature CLI **(experimental)**.
- [`config`](config.md): Validate and print the effective bootstrap file of the relay.
- [`segment`](segment.md): Load and edit the members of a dynamic segment (import with an atomic swap, add, remove, stat).

## Output streams and exit codes

stdout carries results only; stderr carries every diagnostic.

| Command | stdout (result) | stderr (diagnostics) |
|---|---|---|
| `evaluate` | the evaluation result (JSON) | the final error line |
| `lint` | `Valid Semaphore configuration` | the findings (one `ERROR` line each) and the final error line |
| `generate manifest` | `Manifest has been created` | warnings and notes (for example `flag ignored: no default value provided`), the final error line |
| `config` | the result, or with `--output json` exactly one JSON value | the final error line |

- The final `error executing command` line of every command is on stderr, as are usage and parse errors.
- With `--output json` every failure of `config` writes one JSON error object on stdout (a `config validate` report
  is its own JSON document).
- Every failure exits with 1, except `config validate` and `config print`, which exit 2 for an invalid file (see [config](config.md)).

## Install the Command Line

From a release (see [Installation](../relay-proxy/install.md#release-archives)):

- Download `semaphore-cli_<version>_<Os>_<arch>.tar.gz` (`.zip` on Windows) from [GitHub Releases](https://github.com/BlackbirdWorks/semaphore/releases), or
- use the container image `ghcr.io/blackbirdworks/semaphore-cli:v<version>` (entrypoint `/semaphore-cli`; `semaphore-cli --version` prints the version).

## Build the Command Line

```shell
task build-cli   # binary: out/bin/semaphore-cli
```

The docs below refer to the binary as `semaphore-cli`; substitute `out/bin/semaphore-cli` when running a local build.
