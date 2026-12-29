package corehttp

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// ErrNoStreams is returned by [New] when the configuration has no streams: the server does not make services
// (they run goroutines) that nobody owns.
var ErrNoStreams = errors.New("corehttp: the configuration has no streams")

// Config is what the server needs besides the core.
type Config struct {
	// Settings are the settings of the HTTP layer.
	Settings *api.Settings
	// Logger is the logger of the server; nil discards the logs.
	Logger *slog.Logger
	// Streams serves the streams of flag changes, it is required. To get changes it must also be the Broadcast of
	// the core. The caller owns it and closes it ([Streams.Close]) after the server stopped.
	Streams *Streams
	// Metrics are the metrics of the handlers; nil makes them. The server registers the collector of the config
	// status ([NewConfigCollector]) in its registry.
	Metrics *metric.Metrics
	// Usage is the ledger of the per-flag usage counters of the core ([relaycore.Core.Usage]): the answers that hold a
	// flag are counted on it, and the exporters of event type usage write what it holds. Nil counts nothing.
	Usage *usage.Ledger
	// UsageStore gives the admin API the readers of the stores that the usage exporters write to
	// ([relaycore.Core.UsageReaders]). Nil: the usage endpoints answer that there is no such store.
	UsageStore service.UsageReaders
	// Readiness is the readiness the probes answer from. The caller keeps it to call [Readiness.BeginShutdown] first
	// on SIGTERM, before the listeners close; nil makes one that follows the core only ([relaycore.Status]).
	Readiness *Readiness
	// SpanAttributes are the request headers and flag metadata keys that the evaluation spans carry, from the
	// bootstrap configuration; nil for none. The flags add their own.
	SpanAttributes *spanattr.AttributeLists
	// SpanRefusals are the header names that the operator refuses on span attributes besides the built-in ones; nil
	// for none. A flag that was accepted under another list never puts such a header on a span.
	SpanRefusals *spanattr.Refusals
}

// New builds the HTTP server of a core. The server serves the evaluation API, the flag configuration, the flag change,
// the collection of events and the streams from the runtime of the core. The caller starts it (Start) and stops it
// before the core.
func New(src Source, cfg *Config, opts ...api.Option) (api.Server, error) {
	adapter := NewAdapter(src)

	logger := cfg.Logger
	logger = nilguard.LoggerOrDiscard(logger)

	streams := cfg.Streams
	if streams == nil {
		return api.Server{}, ErrNoStreams
	}

	metrics := cfg.Metrics
	if metrics == nil {
		made, err := metric.NewMetrics(metric.MetricsOpts{
			Version: "", EnableBulkMetricFlagNames: false,
			DisableInProcessEvaluation: cfg.Settings != nil && !cfg.Settings.InProcessEvaluation,
		})
		if err != nil {
			return api.Server{}, fmt.Errorf("making the metrics: %w", err)
		}

		metrics = made
	}

	// the views count on the series that they resolve when they are made
	adapter.CountWith(metrics)
	adapter.SpanAttributesWith(cfg.SpanAttributes, cfg.SpanRefusals)
	adapter.UsageWith(cfg.Usage)

	ready := cfg.Readiness
	if ready == nil {
		ready = NewReadiness(src)
	}

	if metrics.Enabled() {
		err := metrics.Registry.Register(NewConfigCollectorSharing(src, ready))
		if err != nil {
			return api.Server{}, fmt.Errorf("registering the config metrics: %w", err)
		}

		err = metrics.Registry.Register(NewSegmentCollector(src))
		if err != nil {
			return api.Server{}, fmt.Errorf("registering the segment metrics: %w", err)
		}
	}

	services := &service.Services{
		MonitoringService: monitoring{Readiness: ready, holder: src.Holder()},
		WebsocketService:  streams.ws,
		SSEService:        streams.sse,
		StreamLimiter:     streams.limiter,
		Metrics:           metrics,
	}

	all := append([]api.Option{api.WithFlagSetResolver(adapter), api.WithUsage(cfg.UsageStore, adapter, nil)}, opts...)

	srv, err := api.New(cfg.Settings, service.NewAPIKeysFrom(adapter), services, logger, all...)
	if err != nil {
		return api.Server{}, fmt.Errorf("build the HTTP server: %w", err)
	}

	return srv, nil
}
