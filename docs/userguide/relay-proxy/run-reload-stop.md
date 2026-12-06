# Run, reload and stop

Start the relay with the path of the [bootstrap file](bootstrap-config.md). It runs until it gets a stop signal.

```shell
semaphore --config bootstrap.yaml
```

## Start

- An invalid file exits with a non-zero status and starts nothing. Every error names the key and the line.
- Once started, the relay does not exit because a source is unreachable. `/readyz` shows the state, see
  [probes and metrics](probes-and-metrics.md).
- With a `cacheDir`, a restart serves the saved flags at once.

## Reload

Send `SIGHUP` to read the bootstrap file again.

```shell
kill -HUP "$(cat relay.pid)"
```

| Applies live | Needs a restart |
|---|---|
| `auth`, `flags`, `flagSets.sources` | everything else, including `connections`, `server`, `observability`, `exporters`, `notifiers`, `evaluation`, `segments`, `cacheDir`, `startTimeout` and the other keys of `flagSets` |

- A new source may only use a connection that the running relay already has.
- A setting that changed but needs a restart is listed in `pendingRestart` in `/info`.
- A file that does not load is logged and refused. The relay keeps what it has.
- A change of the file on disk alone is not noticed. Flag files and flag set files in your sources need no signal.
- To look at the sources now instead of at the next poll, call `POST /admin/v1/retriever/refresh` with an admin key.

## Stop

`SIGTERM` or `SIGINT` starts a graceful shutdown. A second signal stops the relay at once.

1. `/readyz` answers 503 `shutting-down`. The relay keeps serving for `server.shutdown.drainDelay`. Then the change
   streams close and requests in flight finish, within `server.shutdown.timeout`.
2. Exporters and notifiers send what they hold, each within its `drainTimeout` (default `10s`).
3. Everything else stops and OpenTelemetry flushes.

| Key | Variable | Default | Meaning |
|---|---|---|---|
| `server.shutdown.drainDelay` | `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` | `0s` | Time to keep serving after the signal, up to `10m` |
| `server.shutdown.timeout` | `SEMAPHORE_SHUTDOWN_TIMEOUT` | `15s` | Time for requests in flight, up to `10m` |
| `exporters.<name>.drainTimeout` | | `10s` | Time for one exporter to send what it holds |

A clean shutdown exits with 0. A shutdown that cut a request or an exporter exits with 1.

## Limits

- The longest shutdown is about `drainDelay + timeout + the longest drainTimeout + 3 seconds`. In Kubernetes set
  `terminationGracePeriodSeconds` above it.
- A new connection (a bucket, a database) always needs a restart.
