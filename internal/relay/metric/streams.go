package metric

import (
	"fmt"

	prom "github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// labelTransport is the label of the kind of stream (sse, websocket).
const labelTransport = "transport"

// Streams exposes the open change streams of the replica and the refused ones, read at scrape time: the stream
// handlers write atomics of the limiter and nothing else. The labels are two closed sets, the transport (sse,
// websocket) and the reason of a refusal (cap, draining); there is no label of the key, the flag set or the client.
type Streams struct {
	stats        func() stream.Stats
	open         *prom.Desc
	refused      *prom.Desc
	capacity     *prom.Desc
	resumeErrors *prom.Desc
	stale        *prom.Desc
}

var _ prom.Collector = (*Streams)(nil)

// NewStreams registers the collector of the streams on reg. stats is called at every scrape and must not block
// ([stream.Limiter.Stats] does not).
func NewStreams(reg prom.Registerer, stats func() stream.Stats) (*Streams, error) {
	collector := &Streams{
		stats: stats,
		open: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "open"),
			"Change streams open on this replica, by transport (sse, websocket).", []string{labelTransport}, nil),
		refused: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "refused_total"),
			"Change streams refused with 503 and a Retry-After, by transport and reason (cap: the replica has as many "+
				"streams as server.streams.maxConnections, draining: the replica is shutting down).",
			[]string{labelTransport, "reason"}, nil),
		capacity: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "max"),
			"The cap of open change streams of this replica (server.streams.maxConnections), 0 for none.", nil, nil),
		resumeErrors: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "resume_state_errors_total"),
			"SSE streams that resumed with a Last-Event-ID while the state of their flag set could not be read: they "+
				"connected and got no catch-up.", nil, nil),
		stale: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "stale_events_total"),
			"Change events that a stream did not write to a client, by transport (sse, websocket), because the client "+
				"already had a newer state: it connected at one, or a newer event was queued for it. A client always "+
				"ends on the newest state.", []string{labelTransport}, nil),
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

	descs <- s.resumeErrors

	descs <- s.stale
}

// Collect implements [prom.Collector].
func (s *Streams) Collect(metrics chan<- prom.Metric) {
	stats := s.stats()

	metrics <- prom.MustNewConstMetric(s.capacity, prom.GaugeValue, float64(stats.Max))

	metrics <- prom.MustNewConstMetric(s.resumeErrors, prom.CounterValue, float64(stats.ResumeStateErrors))

	for _, transport := range []stream.Transport{stream.TransportSSE, stream.TransportWebsocket} {
		metrics <- prom.MustNewConstMetric(s.open, prom.GaugeValue, float64(stats.Open[transport]), transport.String())

		metrics <- prom.MustNewConstMetric(s.stale, prom.CounterValue, float64(stats.Stale[transport]), transport.String())

		for _, reason := range []stream.Reason{stream.ReasonCap, stream.ReasonDraining} {
			metrics <- prom.MustNewConstMetric(s.refused, prom.CounterValue,
				float64(stats.Refused[transport][reason]), transport.String(), reason.String())
		}
	}
}

// WebsocketBroadcast exposes the counters of the broadcast to the websocket clients, read at scrape time: a client
// that does not keep up is closed (it reconnects), and these series tell how often. The only label is the closed set
// of the reasons of a close.
type WebsocketBroadcast struct {
	stats    func() stream.WebsocketStats
	deferred *prom.Desc
	writes   *prom.Desc
	closed   *prom.Desc
	pending  *prom.Desc
	writers  *prom.Desc
	flagsets *prom.Desc
	slots    *prom.Desc
	visited  *prom.Desc
}

var _ prom.Collector = (*WebsocketBroadcast)(nil)

// NewWebsocketBroadcast registers the collector of the websocket broadcast on reg. stats is called at every scrape and
// must not block ([stream.WebsocketService.Stats] does not).
func NewWebsocketBroadcast(reg prom.Registerer, stats func() stream.WebsocketStats) (*WebsocketBroadcast, error) {
	collector := &WebsocketBroadcast{
		stats: stats,
		writes: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "websocket_writes_total"),
			"Flag change messages that websocket clients took.", nil, nil),
		closed: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "websocket_closed_total"),
			"Websocket clients closed by the broadcast, by reason (write_timeout: the client did not take a message "+
				"within the write timeout, write_error: a write failed, queue_full: the client had the maximum of "+
				"messages waiting). The client reconnects.", []string{"reason"}, nil),
		deferred: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "websocket_writes_deferred_total"),
			"Websocket clients that waited for a writer because their flag set already held its share of the pool.",
			nil, nil),
		pending: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "websocket_pending_messages"),
			"Flag change messages queued for websocket clients or being written.", nil, nil),
		writers: prom.NewDesc(
			prom.BuildFQName(SubSystem, "streams", "websocket_writers"),
			"Goroutines that write flag change messages to websocket clients (at most the size of the pool).",
			nil,
			nil,
		),
		flagsets: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "websocket_flagsets"),
			"Flag sets that have connected websocket clients.", nil, nil),
		slots: prom.NewDesc(prom.BuildFQName(SubSystem, "streams", "websocket_index_slots"),
			"Room that the flag sets have for websocket clients: the memory of the client index, which follows the "+
				"clients and is at most four times them.", nil, nil),
		visited: prom.NewDesc(
			prom.BuildFQName(SubSystem, "streams", "websocket_broadcast_visited_total"),
			"Websocket clients that flag change broadcasts looked at: a broadcast looks at the clients of its own flag "+
				"set only.",
			nil,
			nil,
		),
	}

	err := reg.Register(collector)
	if err != nil {
		return nil, fmt.Errorf("register websocket broadcast metrics: %w", err)
	}

	return collector, nil
}

// Describe implements [prom.Collector].
func (s *WebsocketBroadcast) Describe(descs chan<- *prom.Desc) {
	descs <- s.writes

	descs <- s.closed

	descs <- s.deferred

	descs <- s.pending

	descs <- s.writers

	descs <- s.flagsets

	descs <- s.slots

	descs <- s.visited
}

// Collect implements [prom.Collector].
func (s *WebsocketBroadcast) Collect(metrics chan<- prom.Metric) {
	stats := s.stats()

	metrics <- prom.MustNewConstMetric(s.writes, prom.CounterValue, float64(stats.Writes))

	metrics <- prom.MustNewConstMetric(s.deferred, prom.CounterValue, float64(stats.CapDeferred))

	metrics <- prom.MustNewConstMetric(s.pending, prom.GaugeValue, float64(stats.Pending))

	metrics <- prom.MustNewConstMetric(s.writers, prom.GaugeValue, float64(stats.Writers))

	metrics <- prom.MustNewConstMetric(s.flagsets, prom.GaugeValue, float64(stats.FlagSets))

	metrics <- prom.MustNewConstMetric(s.slots, prom.GaugeValue, float64(stats.IndexSlots))

	metrics <- prom.MustNewConstMetric(s.visited, prom.CounterValue, float64(stats.Visited))

	metrics <- prom.MustNewConstMetric(s.closed, prom.CounterValue, float64(stats.WriteTimeouts), "write_timeout")

	metrics <- prom.MustNewConstMetric(s.closed, prom.CounterValue, float64(stats.WriteErrors), "write_error")

	metrics <- prom.MustNewConstMetric(s.closed, prom.CounterValue, float64(stats.QueueFull), "queue_full")
}
