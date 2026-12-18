# Go module configuration

Pass a `semaphore.Config` to `semaphore.New`. `semaphore.NewWithContext(ctx, cfg)` does the same with your own context
for the first load.

```go
client, err := semaphore.New(&semaphore.Config{
	PollingInterval: 30 * time.Second,
	LeveledLogger:   slog.Default(),
	Environment:     os.Getenv("MYAPP_ENV"),
	Retriever:       &fileretriever.Retriever{Path: "flag-config.yaml"},
	FileFormat:      "yaml",
})
```

## Fields

| Field | Type | Default | Meaning |
|---|---|---|---|
| `Retriever` | retriever | none | Where the flags are read. One of `Retriever` or `Retrievers` is needed |
| `Retrievers` | list | none | Several sources. `Retriever` is read first, then these in order. A later file wins on a repeated flag key |
| `FileFormat` | string | `yaml` | `yaml`, `json` or `toml` |
| `PollingInterval` | duration | `60s` | Time between refreshes. Minimum `1s`. Negative turns polling off |
| `EnablePollingJitter` | bool | `false` | Changes each interval by plus or minus 10% at random |
| `Environment` | string | empty | Becomes the `env` attribute of every context |
| `EvaluationContextEnrichment` | map | none | Attributes added to every context. The context of the call wins on the same name |
| `Segments` | catalog | none | Segment definitions, see [targeting](targeting.md) |
| `SegmentProvider` | provider | none | Answers segment lookups, see [targeting](targeting.md) |
| `DataExporter`, `DataExporters` | exporters | none | Where evaluation events go |
| `EventQueueSize` | int | `65536` | Events waiting for the exporters. When it is full an event is dropped. `client.DroppedEvents()` counts them |
| `Notifiers` | list | none | Called when flags change |
| `DisableNotifierOnInit` | bool | `false` | No notifier call for the first load |
| `StartWithRetrieverError` | bool | `false` | Start even if the first read fails. Defaults are served until flags load |
| `PersistentFlagConfigurationFile` | string | none | A file that keeps the last flags to start with when the sources are down. It can be old. It is always written and read as YAML, whatever the format of the sources |
| `Offline` | bool | `false` | No reads, no exports, no notifications. Defaults are served |
| `LeveledLogger` | `*slog.Logger` | none | Library logs. None means no logs |
| `Name` | `*string` | none | Name of this client |

## Client methods

| Method | Use |
|---|---|
| `ForceRefresh()` | Read the sources now |
| `SetOffline(bool)`, `IsOffline()` | Go offline (no reads, exports or notifications) or read the state. Polling skips its ticks while offline and goes on at the next tick once back online. A client created offline has no sources, so going online does not give it any |
| `Close()` | Stop polling and flush exporters |
| `CacheRefreshDate()` | When the flags were last read |

## Limits

- You can create several clients in one program, each with its own sources.
- Exporters and notifiers are described with each kind: see [exporters](../integrations/exporters/README.md) and [notifiers](../integrations/notifiers/README.md).

Next: [evaluate flags and target users](targeting.md).
