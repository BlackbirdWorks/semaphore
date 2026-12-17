package relayapp_test

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const legacyWSPath = "/ws/v1/flag/change"

// scrape returns the metrics of the ops listener.
func scrape(t *testing.T, opsURL string) string {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, opsURL+"/metrics", http.NoBody)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return string(body)
}

// A change stream that is switched off has no route and nothing runs for it: no worker, no series, no log claim; the
// other one delivers a change end to end.
func TestRunStreamSwitches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		streams  string
		wantSSE  bool
		wantWS   bool
		wantNote bool
	}{
		{name: "defaults", streams: "", wantSSE: true, wantWS: true},
		{name: "explicit on", streams: "    sse: true\n    websocket: true\n", wantSSE: true, wantWS: true},
		{name: "sse off", streams: "    sse: false\n", wantWS: true},
		{name: "websocket off", streams: "    websocket: false\n", wantSSE: true},
		{name: "both off", streams: "    sse: false\n    websocket: false\n    maxConnections: 5\n", wantNote: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			extra := ""
			if tt.streams != "" {
				extra = "server:\n  streams:\n" + tt.streams
			}

			rig := startRelay(t, &rigOptions{extra: extra})
			rig.awaitGeneration(1)

			// the routes: a transport that is off answers 404 like an unknown path
			offPaths := map[bool][]string{
				tt.wantSSE: {ssePath},
				tt.wantWS:  {wsPath, legacyWSPath},
			}
			for on, paths := range offPaths {
				if on {
					continue
				}

				for _, path := range paths {
					status, _ := get(t, rig.url+path+"?apiKey="+tenantKey, nil)
					assert.Equal(t, http.StatusNotFound, status, path)
				}
			}

			// the workers: one per transport that is on
			wantLanes := 0
			for _, on := range []bool{tt.wantSSE, tt.wantWS} {
				if on {
					wantLanes++
				}
			}

			require.Eventually(t, func() bool { return goroutinesRunning(rig.label, "(*lane).run") == wantLanes },
				waitBound, time.Millisecond, "the stream workers")
			assert.Equal(t, wantLanes, goroutinesRunning(rig.label, "(*lane).run"))

			// the series: none for a transport that is off
			metrics := scrape(t, rig.opsURL)
			assert.Equal(t, tt.wantSSE, strings.Contains(metrics, `semaphore_streams_open{transport="sse"}`))
			assert.Equal(t, tt.wantWS, strings.Contains(metrics, `semaphore_streams_open{transport="websocket"}`))
			assert.Equal(t, tt.wantWS, strings.Contains(metrics, "semaphore_streams_websocket_writes_total"))
			assert.Equal(t, tt.wantSSE || tt.wantWS, strings.Contains(metrics, "semaphore_streams_max"))

			// the start log tells that the rest of the block has no effect when both are off
			assert.Equal(t, tt.wantNote, strings.Contains(rig.stderr.String(), "have no effect"))

			// the transport that is on delivers a change
			var sse, ws *streamClient

			want := corehttp.ClientCounts{}

			if tt.wantSSE {
				sse, want.SSE = dialSSE(t, rig.url, tenantKey), 1
			}

			if tt.wantWS {
				ws, want.Websocket = dialWebsocket(t, rig.url, tenantKey), 1
			}

			if tt.wantSSE || tt.wantWS {
				rig.awaitOpen(t, want, "the clients are registered")
			}

			rig.store.publishDocs(keyedSets(tenantKey), map[string]string{flagsObject: flagYAML(2), otherFlags: flagYAML(10)})
			rig.poll()

			if sse != nil {
				sse.awaitEvent(t, "refetchEvaluation")
			}

			if ws != nil {
				ws.awaitEvent(t, `"v":2`)
			}
		})
	}
}

// The OFREP answers advertise the stream: with the SSE stream off, a base URL is a start error that names both
// settings; with the websocket off, the base URL is fine.
func TestRunRefusesAnEventStreamWithoutSSE(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		extra    string
		wantExit int
	}{
		{
			name:     "sse off",
			extra:    "server:\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}\n  streams: {sse: false}\n",
			wantExit: 1,
		},
		{
			name:  "websocket off",
			extra: "server:\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}\n  streams: {websocket: false}\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{extra: tt.extra})

			if tt.wantExit == 0 {
				rig.awaitGeneration(1)

				return
			}

			assert.Equal(t, tt.wantExit, rig.awaitCode())
			assert.Contains(t, rig.stderr.String(), "server.ofrepEventStream.baseUrl")
			assert.Contains(t, rig.stderr.String(), "server.streams.sse is false")
		})
	}
}
