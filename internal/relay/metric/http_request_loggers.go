package metric

import (
	"fmt"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	prom "github.com/prometheus/client_golang/prometheus"
)

// registerRequestLoggers registers the counter of the request loggers that the logging middleware built, read from
// stats whenever the metrics are scraped. A request that logs nothing builds no logger, so the figure rises with the
// requests that log (an error, a debug line, an access log line that is written).
func registerRequestLoggers(reg *prom.Registry, stats *logging.Stats) error {
	err := reg.Register(prom.NewCounterFunc(prom.CounterOpts{
		Name:      "http_request_loggers_built_total",
		Help:      "Request loggers that the relay built: one per request that wrote a log record or asked for its logger.",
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
