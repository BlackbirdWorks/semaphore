# Endpoints

The relay has two listeners. The main (`api`) listener serves what client SDKs call. The optional `ops` listener serves
admin, monitoring and the profiler. Define it in the [bootstrap file](bootstrap-config.md#server) with `role: ops`.

```shell
curl -s -X POST http://localhost:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'Content-Type: application/json' -H 'X-API-Key: <api-key>' \
  -d '{"context": {"targetingKey": "user-123"}}'
```

An API key goes in the `X-API-Key` header or as `Authorization: Bearer <key>`. A flag set without keys needs none, see
[public flag sets](public-flag-sets.md). A wrong key answers `401`.

## Main listener

| Method and path | Use |
|---|---|
| `POST /ofrep/v1/evaluate/flags/{key}` | OFREP evaluation of one flag |
| `POST /ofrep/v1/evaluate/flags` | OFREP evaluation of all flags |
| `POST /v1/feature/{flag_key}/eval` | Evaluate one flag (relay proxy API) |
| `POST /v1/allflags` | Evaluate all flags (relay proxy API) |
| `POST /v1/data/collector` | Send evaluation and tracking events to the exporters |
| `GET /v1/flag/change` | Hash of the current flags, for cheap change detection |
| `POST /v1/flag/configuration` | The current flag configuration |
| `GET /health`, `/livez`, `/readyz`, `/startupz` | Health and probes, no key needed |

An evaluation body is at most 1 MiB. A larger body gets `413` on the relay proxy API and `400` on OFREP.

## Change streams

A client can follow flag changes instead of polling. The key selects the flag set, so open one connection for each
flag set.

| Transport | Path |
|---|---|
| WebSocket | `/stream/v1/ws/flag/change` |
| Server-sent events | `/stream/v1/sse/flag/change` |

Send the key in `X-API-Key` or as a bearer token. A browser `EventSource` cannot set headers: use the `apiKey` query
parameter. A server-sent event carries an `id`. After a reconnect, send it as `Last-Event-ID`.

## Ops listener

| Method and path | Use |
|---|---|
| `POST /admin/v1/flags/validate` | Check a flag file (YAML, JSON or TOML) without serving it. Admin key |
| `POST /admin/v1/retriever/refresh` | Look at the flag sources now. Admin key |
| `GET /info` | Status of the relay |
| `GET /metrics` | Prometheus metrics, when `observability.metrics.enabled` is true |
| `GET /openfeature/v0/manifest` | OpenFeature flag manifest for tooling |
| `GET /debug/pprof/` | Go profiler, when `server.ops.pprof.enabled` is true |
| `GET /health`, `/livez`, `/readyz`, `/startupz` | The same probes as on the main listener |

```shell
curl -s -X POST -H "X-API-Key: $ADMIN_KEY" http://localhost:1032/admin/v1/retriever/refresh
curl -s -X POST -H "X-API-Key: $ADMIN_KEY" -H 'Content-Type: application/yaml' \
  --data-binary @checkout.yaml http://localhost:1032/admin/v1/flags/validate
```

## Limits

- Without an `ops` listener, ops paths on the main port answer `404`.
- An admin key does not evaluate flags, and an API key never opens an admin path.
- A flag set key opens one flag set only.
- Bodies over the limits of `server.validateFlags` and `server.collector` get `413`.
