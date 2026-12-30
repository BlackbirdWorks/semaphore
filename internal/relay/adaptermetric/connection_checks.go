package adaptermetric

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

var _ prometheus.Collector = (*ConnectionChecks)(nil)

// ConnectionChecks shows the result of the startup check of each connection in
// semaphore_connection_check{connection,kind,use,exporter,result}: 1 for the result of the check
// (passed, failed, skipped),
// absent until the check ended. The labels are the name and the kind of the connection (fixed by the bootstrap file),
// what uses it
// (flagSource, segments, exporter) and a closed set. It is a [prometheus.Collector] so that the core can unregister it.
type ConnectionChecks struct {
	gauge *prometheus.GaugeVec
}

// NewConnectionChecks creates the gauge and registers it on reg.
func NewConnectionChecks(reg prometheus.Registerer) (*ConnectionChecks, error) {
	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metric.SubSystem,
		Name:      "connection_check",
		Help: "Result of the check of a connection at the start of the relay, 1 for its result (passed, failed, " +
			"skipped); the check runs once and never changes readiness.",
	}, []string{"connection", "kind", "use", "exporter", "result"})

	err := reg.Register(gauge)
	if err != nil {
		return nil, fmt.Errorf("register connection check metric: %w", err)
	}

	return &ConnectionChecks{gauge: gauge}, nil
}

// Describe implements [prometheus.Collector].
func (c *ConnectionChecks) Describe(ch chan<- *prometheus.Desc) { c.gauge.Describe(ch) }

// Collect implements [prometheus.Collector].
func (c *ConnectionChecks) Collect(ch chan<- prometheus.Metric) { c.gauge.Collect(ch) }

// Record sets the series of one result.
func (c *ConnectionChecks) Record(res *connectcheck.Result) {
	c.gauge.WithLabelValues(res.Name, res.Kind, res.Use, res.Exporter, string(res.Result)).Set(1)
}
