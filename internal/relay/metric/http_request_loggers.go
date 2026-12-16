package metric

import (
	"fmt"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/prometheus/client_golang/prometheus"
)

// registerRequestLoggers registers the counter of the request loggers that the logging middleware built, read from
// stats whenever the metrics are scraped. The figure rises on the first request-logger lookup of a request (code that
// asks for the logger to write a record, or to enrich it); a request that never asks builds none. The access log line
// is written through a handler of its own, so it does not count.
func registerRequestLoggers(reg *prometheus.Registry, stats *logging.Stats) error {
	err := reg.Register(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name:      "http_request_loggers_built_total",
		Help:      "Request loggers that the relay built: one per request whose code asked for its request logger.",
		Subsystem: SubSystem,
	}, func() float64 { return float64(stats.LoggersBuilt()) }))
	if err != nil {
		return fmt.Errorf("register request loggers counter: %w", err)
	}

	return nil
}

// RequestLoggerStats is what the logging middleware of the relay counts its built request loggers in. It is nil when
// the metrics are not set up, which the middleware accepts and counts nothing.
func (m *Metrics) RequestLoggerStats() *logging.Stats {
	if m == nil {
		return nil
	}

	return m.requestLoggers
}
