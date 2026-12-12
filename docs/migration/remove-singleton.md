# Migration: removal of the package-level singleton client

The Go module no longer keeps a process-wide client. State (the cache, exporters, and evaluation caches) is owned by the `Client` instance returned by `semaphore.New` and passed to callers that need it. The relay proxy and CLI never used the singleton, so the HTTP API, configuration keys, and CLI output are unchanged.

## Removed

| Removed package function | Use instead |
|---|---|
| `semaphore.Init(cfg)` | `client, err := semaphore.New(cfg)` |
| `semaphore.Close()` | `client.Close()` |
| `semaphore.BoolVariation`, `IntVariation`, `Float64Variation`, `StringVariation`, `JSONVariation`, `JSONArrayVariation` and their `...Details` forms | The methods with the same name on the client |
| `semaphore.AllFlagsState`, `semaphore.GetFlagsFromCache`, `semaphore.GetFlagsFromCacheWithContext` | `client.AllFlagsState`, `client.FlagsFromCache`, `client.FlagsFromCacheWithContext` |
| `semaphore.Track` | `client.Track` |
| `semaphore.SetOffline`, `semaphore.SetOfflineWithContext` | `client.SetOffline(offline)`. An offline client reads no retriever: the background polling skips its ticks while the client is offline and goes on at the next tick once it is back online. A poll that is already running when the client goes offline finishes. A client created offline (`Config.Offline` true in `New`) has no retrievers: `SetOffline` does nothing for it. `SetOfflineWithContext` no longer exists |
| `semaphore.IsOffline` | `client.IsOffline` |
| `semaphore.GetCacheRefreshDate`, `semaphore.ForceRefresh` | `client.CacheRefreshDate`, `client.ForceRefresh` (`ForceRefresh` returns `false` while offline) |

```go
client, err := semaphore.New(&semaphore.Config{
    PollingInterval: 3 * time.Second,
    Retriever:       &fileretriever.Retriever{Path: "flag-config.yaml"},
})
if err != nil {
    return err
}
defer client.Close()

enabled, _ := client.BoolVariation("my-flag", ffcontext.NewEvaluationContext("user-key"), false)
```

## Other Go API changes of the same refactor

Nothing exposed by the relay proxy HTTP API, configuration keys, metrics, or CLI output changed. Internal Go packages changed as follows (nothing outside this repository is expected to import them):

| Before | After |
|---|---|
| Process-wide caches of rule evaluation (parsed queries, scheduled rollouts, compiled JsonLogic, pools) | Owned by a `flagdef.Service`, created by each client (`Client.EvaluationService()`), passed to evaluations in `flagdef.Context.Service` |
| `InternalFlag.IsValid()`, `Rule.IsValid(defaultRule, variations)`, `Rule.Evaluate(key, ctx, name, isDefault)` | Same signatures with `*flagdef.Service` as the first argument |
| `cache.New(notifications, file, logger)`, `cache.NewInMemoryCache(logger)` | `cache.New(..., cache.WithService(svc))` (own `Service` by default), `cache.NewInMemoryCache(svc, logger)` |
| `legacy.Default`, `Warner.SetLogFunc` | `legacy.Warner` owned by the relay config loader, CLI command, or `flagdef.Service`; `legacy.NewWarner(nil)` drops warnings |
| `ffcontext.ContextSpecifics` (was `GoffContextSpecifics`) | New field `UsedLegacyKey` (`true` when the `gofeatureflag` attribute was used) |
| Evaluation errors logged through the global `slog` logger | Logged through `Config.LeveledLogger` (nothing is logged when the client has no logger) |
| `configfile.ConfigFileDefaultLocations` (variable), `configfile.LoadConfigFile(path, format, locations)` | `flagfile.DefaultLocations()` (function), `flagfile.LoadConfigFile(path, format, locations, warner)` (package `flagspec/flagfile`) |
| `retrieverconf.DefaultRetrieverConfig.{Timeout,HTTPMethod,GitBranch}` | Constants `DefaultTimeout`, `DefaultHTTPMethod`, `DefaultGitBranch` |
| `retrieverInit.InitRetriever(conf)` | `InitRetriever(conf, opts...)` with `WithPostgresPools` |
| `postgresqlretriever.GetPool/ReleasePool` (process-wide) | Methods of `PoolRegistry`; `Retriever.Pools` (the relay shares one registry between its flag sets) |
| `config.DefaultExporter` (variable), `kafka.SHA256/SHA512` (variables), `kinesisexporter.DefaultPartitionKey` (variable) | Functions with the same names |
| `metric.MetricsOpts` + `promversion.Version = ...` | `MetricsOpts.Version` |
| `OtelService.Init(ctx, logger, config)` setting global providers and `OTEL_EXPORTER_OTLP_ENDPOINT` | `opentelemetry.ExportEnvironment(config)` and `api.WithGlobalTelemetry()`, both used by `main` only |
| `evalcore.ContextToMapInto`, `evalcore.ContextToMapWithKey` | Removed: `evalcore.ContextToMap(ctx)` returns the attribute map, and `flagdef.PrepareContext` builds it once for all the flags of a request |
| `time.Now()` in the engine | `clock.Now()` (`modules/core/clock`), the only package-level variable of the module |
