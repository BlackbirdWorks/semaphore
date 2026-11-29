package metric

import (
	"fmt"

	prom "github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

// Streams exposes the open change streams of the replica and the refused ones, read at scrape time: the stream
// handlers write atomics of the limiter and nothing else. The labels are two closed sets, the transport (sse,
// websocket) and the reason of a refusal (cap, draining); there is no label of the key, the flag set or the client.
type Streams struct {
	stats    func() stream.Stats
	open     *prom.Desc
	refused  *prom.Desc
	capacity *prom.Desc
}

var _ prom.Collector = (*Streams)(nil)

// NewStreams registers the collector of the streams on reg. stats is called at every scrape and must not block
// ([stream.Limiter.Stats] does not).
func NewStreams(reg prom.Registerer, stats func() stream.Stats) (*Streams, error) {
	collector := &Streams{
		stats: stats,
		open: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "open"),
			"Change streams open on this replica, by transport (sse, websocket).", []string{"transport"}, nil),
		refused: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "refused_total"),
			"Change streams refused with 503 and a Retry-After, by transport and reason (cap: the replica has as many "+
				"streams as server.streams.maxConnections, draining: the replica is shutting down).",
			[]string{"transport", "reason"}, nil),
		capacity: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "max"),
			"The cap of open change streams of this replica (server.streams.maxConnections), 0 for none.", nil, nil),
	}

	err := reg.Register(collector)
	if err != nil {
		return nil, fmt.Errorf("register streams metrics: %w", err)
	}

	return collector, nil
}

// Describe implements [prom.Collector].
func (s *Streams) Describe(descs chan<- *prom.Desc) {
	descs <- s.open

	descs <- s.refused

	descs <- s.capacity
}

// Collect implements [prom.Collector].
func (s *Streams) Collect(metrics chan<- prom.Metric) {
	stats := s.stats()

	metrics <- prom.MustNewConstMetric(s.capacity, prom.GaugeValue, float64(stats.Max))

	for _, transport := range []stream.Transport{stream.TransportSSE, stream.TransportWebsocket} {
		metrics <- prom.MustNewConstMetric(s.open, prom.GaugeValue, float64(stats.Open[transport]), transport.String())

		for _, reason := range []stream.Reason{stream.ReasonCap, stream.ReasonDraining} {
			metrics <- prom.MustNewConstMetric(s.refused, prom.CounterValue,
				float64(stats.Refused[transport][reason]), transport.String(), reason.String())
		}
	}
}
