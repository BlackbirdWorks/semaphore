package metric_test

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// refusedHelp is the help text of semaphore_streams_refused_total.
const refusedHelp = "Change streams refused with 503 and a Retry-After, by transport and reason (cap: the replica " +
	"has as many streams as server.streams.maxConnections, draining: the replica is shutting down, key_cap: one API " +
	"key holds as many streams as server.streams.maxConnectionsPerKey, anonymous_cap: the callers without a key " +
	"hold as many as server.streams.maxAnonymousConnections)."

// registeredHelp is the help text of semaphore_streams_registered.
const registeredHelp = "Change streams registered for events on this replica, by transport (sse, websocket): a " +
	"change published now reaches them. A stream counts in semaphore_streams_open a moment before this."

// resumeErrorsHelp is the help text of semaphore_streams_resume_state_errors_total.
const resumeErrorsHelp = "SSE streams that resumed with a Last-Event-ID while the state of their flag set could " +
	"not be read: they connected and got no catch-up."

// startErrorsHelp is the help text of semaphore_streams_start_write_errors_total.
const startErrorsHelp = "SSE streams that ended because their first frame could not be written (the client was " +
	"gone or revoked)."

// staleHelp is the help text of semaphore_streams_stale_events_total.
const staleHelp = "Change events that a stream did not write to a client, by transport (sse, websocket), because the " +
	"client already had a newer state: it connected at one, or a newer event was queued for it. A client always ends " +
	"on the newest state."

func TestNewStreams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  string
		stats stream.Stats
	}{
		{
			name: "no stream: every series exists at zero, with the two closed label sets",
			want: `
# HELP semaphore_streams_max The cap of open change streams of this replica (server.streams.maxConnections), 0 for none.
# TYPE semaphore_streams_max gauge
semaphore_streams_max 0
# HELP semaphore_streams_open Change streams open on this replica, by transport (sse, websocket).
# TYPE semaphore_streams_open gauge
semaphore_streams_open{transport="sse"} 0
semaphore_streams_open{transport="websocket"} 0
# HELP semaphore_streams_refused_total ` + refusedHelp + `
# TYPE semaphore_streams_refused_total counter
semaphore_streams_refused_total{reason="anonymous_cap",transport="sse"} 0
semaphore_streams_refused_total{reason="anonymous_cap",transport="websocket"} 0
semaphore_streams_refused_total{reason="cap",transport="sse"} 0
semaphore_streams_refused_total{reason="cap",transport="websocket"} 0
semaphore_streams_refused_total{reason="draining",transport="sse"} 0
semaphore_streams_refused_total{reason="draining",transport="websocket"} 0
semaphore_streams_refused_total{reason="key_cap",transport="sse"} 0
semaphore_streams_refused_total{reason="key_cap",transport="websocket"} 0
# HELP semaphore_streams_registered ` + registeredHelp + `
# TYPE semaphore_streams_registered gauge
semaphore_streams_registered{transport="sse"} 0
semaphore_streams_registered{transport="websocket"} 0
# HELP semaphore_streams_resume_state_errors_total ` + resumeErrorsHelp + `
# TYPE semaphore_streams_resume_state_errors_total counter
semaphore_streams_resume_state_errors_total 0
# HELP semaphore_streams_start_write_errors_total ` + startErrorsHelp + `
# TYPE semaphore_streams_start_write_errors_total counter
semaphore_streams_start_write_errors_total 0
# HELP semaphore_streams_stale_events_total ` + staleHelp + `
# TYPE semaphore_streams_stale_events_total counter
semaphore_streams_stale_events_total{transport="sse"} 0
semaphore_streams_stale_events_total{transport="websocket"} 0
`,
		},
		{
			name: "open and refused streams",
			stats: stream.Stats{
				Max: 100, Open: [2]int64{7, 3},
				Refused: [2][4]uint64{{5, 1, 3, 4}, {2, 0, 0, 6}}, ResumeStateErrors: 4, StartWriteErrors: 2,
				Stale: [2]uint64{9, 2}, Registered: [2]int64{5, 2},
			},
			want: `
# HELP semaphore_streams_max The cap of open change streams of this replica (server.streams.maxConnections), 0 for none.
# TYPE semaphore_streams_max gauge
semaphore_streams_max 100
# HELP semaphore_streams_open Change streams open on this replica, by transport (sse, websocket).
# TYPE semaphore_streams_open gauge
semaphore_streams_open{transport="sse"} 7
semaphore_streams_open{transport="websocket"} 3
# HELP semaphore_streams_refused_total ` + refusedHelp + `
# TYPE semaphore_streams_refused_total counter
semaphore_streams_refused_total{reason="anonymous_cap",transport="sse"} 4
semaphore_streams_refused_total{reason="anonymous_cap",transport="websocket"} 6
semaphore_streams_refused_total{reason="cap",transport="sse"} 5
semaphore_streams_refused_total{reason="cap",transport="websocket"} 2
semaphore_streams_refused_total{reason="draining",transport="sse"} 1
semaphore_streams_refused_total{reason="draining",transport="websocket"} 0
semaphore_streams_refused_total{reason="key_cap",transport="sse"} 3
semaphore_streams_refused_total{reason="key_cap",transport="websocket"} 0
# HELP semaphore_streams_registered ` + registeredHelp + `
# TYPE semaphore_streams_registered gauge
semaphore_streams_registered{transport="sse"} 5
semaphore_streams_registered{transport="websocket"} 2
# HELP semaphore_streams_resume_state_errors_total ` + resumeErrorsHelp + `
# TYPE semaphore_streams_resume_state_errors_total counter
semaphore_streams_resume_state_errors_total 4
# HELP semaphore_streams_start_write_errors_total ` + startErrorsHelp + `
# TYPE semaphore_streams_start_write_errors_total counter
semaphore_streams_start_write_errors_total 2
# HELP semaphore_streams_stale_events_total ` + staleHelp + `
# TYPE semaphore_streams_stale_events_total counter
semaphore_streams_stale_events_total{transport="sse"} 9
semaphore_streams_stale_events_total{transport="websocket"} 2
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			_, err := metric.NewStreams(reg, func() stream.Stats { return tt.stats })
			require.NoError(t, err)

			assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(tt.want)))
		})
	}
}

// The websocket broadcast series are read from the stats of the service at scrape time, one series per reason.
func TestNewWebsocketBroadcast(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewPedanticRegistry()
	stats := stream.WebsocketStats{
		Writes: 40, WriteTimeouts: 2, WriteErrors: 1, QueueFull: 3, CapDeferred: 7, Pending: 5, Writers: 4,
		FlagSets: 6, IndexSlots: 24, Visited: 90,
	}

	_, err := metric.NewWebsocketBroadcast(reg, func() stream.WebsocketStats { return stats })
	require.NoError(t, err)

	families, err := reg.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, family := range families {
		for _, series := range family.GetMetric() {
			parts := make([]string, 0, 1+len(series.GetLabel()))
			parts = append(parts, family.GetName())

			for _, label := range series.GetLabel() {
				parts = append(parts, label.GetValue())
			}

			name := strings.Join(parts, "/")

			if series.GetCounter() != nil {
				got[name] = series.GetCounter().GetValue()
			} else {
				got[name] = series.GetGauge().GetValue()
			}
		}
	}

	assert.Equal(t, map[string]float64{
		"semaphore_streams_websocket_writes_total":               40,
		"semaphore_streams_websocket_closed_total/write_timeout": 2,
		"semaphore_streams_websocket_closed_total/write_error":   1,
		"semaphore_streams_websocket_closed_total/queue_full":    3,
		"semaphore_streams_websocket_pending_messages":           5,
		"semaphore_streams_websocket_writers":                    4,
		"semaphore_streams_websocket_writes_deferred_total":      7,
		"semaphore_streams_websocket_flagsets":                   6,
		"semaphore_streams_websocket_index_slots":                24,
		"semaphore_streams_websocket_broadcast_visited_total":    90,
	}, got)

	_, err = metric.NewWebsocketBroadcast(reg, func() stream.WebsocketStats { return stats })
	require.Error(t, err, "a second registration is refused")
}

// The series of SSE exist only when SSE is served: a replica with the websocket stream alone exposes none of them.
func TestNewStreamsWebsocketOnlyHasNoSSESeries(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	_, err := metric.NewStreams(reg, func() stream.Stats {
		return stream.Stats{ResumeStateErrors: 3, StartWriteErrors: 1}
	}, stream.TransportWebsocket)
	require.NoError(t, err)

	families, err := reg.Gather()
	require.NoError(t, err)

	names := make([]string, 0, len(families))
	for _, family := range families {
		names = append(names, family.GetName())
	}

	assert.NotContains(t, names, "semaphore_streams_resume_state_errors_total")
	assert.NotContains(t, names, "semaphore_streams_start_write_errors_total")
	assert.Contains(t, names, "semaphore_streams_open")
}
