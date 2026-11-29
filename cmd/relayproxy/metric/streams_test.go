package metric_test

import (
	"strings"
	"testing"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

func TestNewStreams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		stats stream.Stats
		want  string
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
# HELP semaphore_streams_refused_total Change streams refused with 503 and a Retry-After, by transport and reason (cap: the replica has as many streams as server.streams.maxConnections, draining: the replica is shutting down).
# TYPE semaphore_streams_refused_total counter
semaphore_streams_refused_total{reason="cap",transport="sse"} 0
semaphore_streams_refused_total{reason="cap",transport="websocket"} 0
semaphore_streams_refused_total{reason="draining",transport="sse"} 0
semaphore_streams_refused_total{reason="draining",transport="websocket"} 0
`,
		},
		{
			name: "open and refused streams",
			stats: stream.Stats{
				Max: 100, Open: [2]int64{7, 3},
				Refused: [2][2]uint64{{5, 1}, {2, 0}},
			},
			want: `
# HELP semaphore_streams_max The cap of open change streams of this replica (server.streams.maxConnections), 0 for none.
# TYPE semaphore_streams_max gauge
semaphore_streams_max 100
# HELP semaphore_streams_open Change streams open on this replica, by transport (sse, websocket).
# TYPE semaphore_streams_open gauge
semaphore_streams_open{transport="sse"} 7
semaphore_streams_open{transport="websocket"} 3
# HELP semaphore_streams_refused_total Change streams refused with 503 and a Retry-After, by transport and reason (cap: the replica has as many streams as server.streams.maxConnections, draining: the replica is shutting down).
# TYPE semaphore_streams_refused_total counter
semaphore_streams_refused_total{reason="cap",transport="sse"} 5
semaphore_streams_refused_total{reason="cap",transport="websocket"} 2
semaphore_streams_refused_total{reason="draining",transport="sse"} 1
semaphore_streams_refused_total{reason="draining",transport="websocket"} 0
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prom.NewRegistry()
			_, err := metric.NewStreams(reg, func() stream.Stats { return tt.stats })
			require.NoError(t, err)

			assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(tt.want)))
		})
	}
}
