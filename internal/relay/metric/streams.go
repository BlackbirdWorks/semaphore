package metric

import (
	"fmt"
	"slices"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// labelTransport is the label of the kind of stream (sse, websocket).
const labelTransport = "transport"

// Streams exposes the open change streams of the replica and the refused ones, read at scrape time: the stream
// handlers write atomics of the limiter and nothing else. The labels are two closed sets, the transport (sse,
// websocket) and the reason of a refusal (cap, draining, key_cap, anonymous_cap); there is no label of the key, the
// flag set or the client.
type Streams struct {
	stats        func() stream.Stats
	open         *prometheus.Desc
	registered   *prometheus.Desc
	refused      *prometheus.Desc
	capacity     *prometheus.Desc
	resumeErrors *prometheus.Desc
	startErrors  *prometheus.Desc
	stale        *prometheus.Desc
	transports   []stream.Transport
}

var _ prometheus.Collector = (*Streams)(nil)

// NewStreams registers the collector of the streams on reg. stats is called at every scrape and must not block
// ([stream.Limiter.Stats] does not). The series are those of the transports given; none given means both.
func NewStreams(
	reg prometheus.Registerer,
	stats func() stream.Stats,
	transports ...stream.Transport,
) (*Streams, error) {
	if len(transports) == 0 {
		transports = []stream.Transport{stream.TransportSSE, stream.TransportWebsocket}
	}

	collector := &Streams{
		stats: stats, transports: transports,
		open: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "open"),
			"Change streams open on this replica, by transport (sse, websocket).", []string{labelTransport}, nil),
		registered: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "registered"),
			"Change streams registered for events on this replica, by transport (sse, websocket): a change published "+
				"now reaches them. A stream counts in semaphore_streams_open a moment before this.",
			[]string{labelTransport}, nil),
		refused: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "refused_total"),
			"Change streams refused with 503 and a Retry-After, by transport and reason (cap: the replica has as many "+
				"streams as server.streams.maxConnections, draining: the replica is shutting down, key_cap: one API key "+
				"holds as many streams as server.streams.maxConnectionsPerKey, anonymous_cap: the callers without a "+
				"key hold as many as server.streams.maxAnonymousConnections).",
			[]string{labelTransport, "reason"}, nil),
		capacity: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "max"),
			"The cap of open change streams of this replica (server.streams.maxConnections), 0 for none.", nil, nil),
		resumeErrors: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "resume_state_errors_total"),
			"SSE streams that resumed with a Last-Event-ID while the state of their flag set could not be read: they "+
				"connected and got no catch-up.", nil, nil),
		startErrors: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "start_write_errors_total"),
			"SSE streams that ended because their first frame could not be written (the client was gone or revoked).",
			nil, nil),
		stale: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "stale_events_total"),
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

// Describe implements [prometheus.Collector].
func (s *Streams) Describe(descs chan<- *prometheus.Desc) {
	descs <- s.open

	descs <- s.registered

	descs <- s.refused

	descs <- s.capacity

	if s.sseOn() {
		// the series that belong to SSE only exist when SSE is served
		descs <- s.resumeErrors

		descs <- s.startErrors
	}

	descs <- s.stale
}

// Collect implements [prometheus.Collector].
func (s *Streams) Collect(metrics chan<- prometheus.Metric) {
	stats := s.stats()

	metrics <- prometheus.MustNewConstMetric(s.capacity, prometheus.GaugeValue, float64(stats.Max))

	if s.sseOn() {
		metrics <- prometheus.MustNewConstMetric(s.resumeErrors, prometheus.CounterValue, float64(stats.ResumeStateErrors))

		metrics <- prometheus.MustNewConstMetric(s.startErrors, prometheus.CounterValue, float64(stats.StartWriteErrors))
	}

	for _, transport := range s.transports {
		metrics <- prometheus.MustNewConstMetric(
			s.open,
			prometheus.GaugeValue,
			float64(stats.Open[transport]),
			transport.String(),
		)

		metrics <- prometheus.MustNewConstMetric(
			s.registered,
			prometheus.GaugeValue,
			float64(stats.Registered[transport]),
			transport.String(),
		)

		metrics <- prometheus.MustNewConstMetric(
			s.stale,
			prometheus.CounterValue,
			float64(stats.Stale[transport]),
			transport.String(),
		)

		for _, reason := range []stream.Reason{
			stream.ReasonCap, stream.ReasonDraining, stream.ReasonKeyCap, stream.ReasonAnonymousCap,
		} {
			metrics <- prometheus.MustNewConstMetric(s.refused, prometheus.CounterValue,
				float64(stats.Refused[transport][reason]), transport.String(), reason.String())
		}
	}
}

// sseOn reports whether the collector describes SSE streams.
func (s *Streams) sseOn() bool { return slices.Contains(s.transports, stream.TransportSSE) }

// WebsocketBroadcast exposes the counters of the broadcast to the websocket clients, read at scrape time: a client
// that does not keep up is closed (it reconnects), and these series tell how often. The only label is the closed set
// of the reasons of a close.
type WebsocketBroadcast struct {
	stats    func() stream.WebsocketStats
	deferred *prometheus.Desc
	writes   *prometheus.Desc
	closed   *prometheus.Desc
	pending  *prometheus.Desc
	writers  *prometheus.Desc
	flagsets *prometheus.Desc
	slots    *prometheus.Desc
	visited  *prometheus.Desc
}

var _ prometheus.Collector = (*WebsocketBroadcast)(nil)

// NewWebsocketBroadcast registers the collector of the websocket broadcast on reg. stats is called at every scrape and
// must not block ([stream.WebsocketService.Stats] does not).
func NewWebsocketBroadcast(reg prometheus.Registerer, stats func() stream.WebsocketStats) (*WebsocketBroadcast, error) {
	collector := &WebsocketBroadcast{
		stats: stats,
		writes: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "websocket_writes_total"),
			"Flag change messages that websocket clients took.", nil, nil),
		closed: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "websocket_closed_total"),
			"Websocket clients closed by the broadcast, by reason (write_timeout: the client did not take a message "+
				"within the write timeout, write_error: a write failed, queue_full: the client had the maximum of "+
				"messages waiting). The client reconnects.", []string{"reason"}, nil),
		deferred: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "websocket_writes_deferred_total"),
			"Websocket clients that waited for a writer because their flag set already held its share of the pool.",
			nil, nil),
		pending: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "websocket_pending_messages"),
			"Flag change messages queued for websocket clients or being written.", nil, nil),
		writers: prometheus.NewDesc(
			prometheus.BuildFQName(SubSystem, "streams", "websocket_writers"),
			"Goroutines that write flag change messages to websocket clients (at most the size of the pool).",
			nil,
			nil,
		),
		flagsets: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "websocket_flagsets"),
			"Flag sets that have connected websocket clients.", nil, nil),
		slots: prometheus.NewDesc(prometheus.BuildFQName(SubSystem, "streams", "websocket_index_slots"),
			"Room that the flag sets have for websocket clients: the memory of the client index, which follows the "+
				"clients and is at most four times them.", nil, nil),
		visited: prometheus.NewDesc(
			prometheus.BuildFQName(SubSystem, "streams", "websocket_broadcast_visited_total"),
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

// Describe implements [prometheus.Collector].
func (s *WebsocketBroadcast) Describe(descs chan<- *prometheus.Desc) {
	descs <- s.writes

	descs <- s.closed

	descs <- s.deferred

	descs <- s.pending

	descs <- s.writers

	descs <- s.flagsets

	descs <- s.slots

	descs <- s.visited
}

// Collect implements [prometheus.Collector].
func (s *WebsocketBroadcast) Collect(metrics chan<- prometheus.Metric) {
	stats := s.stats()

	metrics <- prometheus.MustNewConstMetric(s.writes, prometheus.CounterValue, float64(stats.Writes))

	metrics <- prometheus.MustNewConstMetric(s.deferred, prometheus.CounterValue, float64(stats.CapDeferred))

	metrics <- prometheus.MustNewConstMetric(s.pending, prometheus.GaugeValue, float64(stats.Pending))

	metrics <- prometheus.MustNewConstMetric(s.writers, prometheus.GaugeValue, float64(stats.Writers))

	metrics <- prometheus.MustNewConstMetric(s.flagsets, prometheus.GaugeValue, float64(stats.FlagSets))

	metrics <- prometheus.MustNewConstMetric(s.slots, prometheus.GaugeValue, float64(stats.IndexSlots))

	metrics <- prometheus.MustNewConstMetric(s.visited, prometheus.CounterValue, float64(stats.Visited))

	metrics <- prometheus.MustNewConstMetric(
		s.closed,
		prometheus.CounterValue,
		float64(stats.WriteTimeouts),
		"write_timeout",
	)

	metrics <- prometheus.MustNewConstMetric(s.closed, prometheus.CounterValue, float64(stats.WriteErrors), "write_error")

	metrics <- prometheus.MustNewConstMetric(s.closed, prometheus.CounterValue, float64(stats.QueueFull), "queue_full")
}
