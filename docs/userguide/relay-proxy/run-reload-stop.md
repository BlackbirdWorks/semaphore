# Run, reload and stop

Start the relay with the path of the [bootstrap file](bootstrap-config.md). It runs in the foreground until it gets a
stop signal (press Ctrl+C to stop it).

```shell
semaphore --config bootstrap.yaml
```

## Start

- An invalid file exits with a non-zero status and starts nothing. Every error names the key and the line.
- Once started, the relay does not exit because a source is unreachable. `/readyz` shows the state, see
  [probes and metrics](probes-and-metrics.md).
- With a `cacheDir`, a restart serves the saved flags at once.

## Reload

Send `SIGHUP` to read the bootstrap file again. Use the process id you saved, or `pkill -HUP semaphore`.

```shell
kill -HUP "$(cat relay.pid)"
```

- Applies live: `auth`, `flags` and `flagSets.sources`.
- Needs a restart: everything else, including `connections`, `server`, `observability`, `exporters`, `notifiers`,
  `evaluation`, `segments`, `cacheDir`, `startTimeout` and the other keys of `flagSets`.

- A new source may only use a connection that the running relay already has.
- A setting that changed but needs a restart is listed in `pendingRestart` in `/info`.
- A file that does not load is logged and refused. The relay keeps what it has.
- Changing the bootstrap file on disk does nothing until you send `SIGHUP`. Flag files need no signal.
- To look at the sources now instead of at the next poll, call `POST /admin/v1/retriever/refresh` with an admin key.

## Stop

`SIGTERM` or `SIGINT` starts a graceful shutdown. A second signal stops the relay at once, and it exits
with 1.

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

- With the defaults a shutdown takes about 30 seconds at most. If you change `drainDelay`, `timeout` or a `drainTimeout`,
  add them up and a few seconds. In Kubernetes set `terminationGracePeriodSeconds` above it.
- A new connection (a bucket, a database) always needs a restart.

Next: [public flag sets](public-flag-sets.md) and [troubleshooting](troubleshooting.md).
