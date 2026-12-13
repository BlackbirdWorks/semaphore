package api_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const userAgentGo = "Go-http-client/1.1"

// serveAborting serves handler on a real server, which is what lets a test see what the client sees when the
// connection is aborted. The returned channel receives once for every request that the handler (panic included) has
// left: everything the chain logs or counts for the request is done then.
func serveAborting(t *testing.T, handler http.Handler) (*httptest.Server, <-chan struct{}) {
	t.Helper()

	left := make(chan struct{}, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { left <- struct{}{} }()

		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	return server, left
}

func get(t *testing.T, url string, header http.Header) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	require.NoError(t, err)

	req.Header = header

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	return resp
}

// requestsByCode returns the count of the requests that the HTTP metrics saw, by status code.
func requestsByCode(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	out := map[string]float64{}

	for _, family := range families {
		if family.GetName() != "semaphore_requests_total" {
			continue
		}

		for _, series := range family.GetMetric() {
			for _, label := range series.GetLabel() {
				if label.GetName() == "code" {
					out[label.GetValue()] += series.GetCounter().GetValue()
				}
			}
		}
	}

	return out
}

// accessFields returns the fields of the access record of a request without the ones that change from run to run.
func accessFields(t *testing.T, entry slogutil.Entry) map[string]any {
	t.Helper()

	fields := entry.ContextMap()
	assert.NotNil(t, fields["latency"])
	assert.NotNil(t, fields["remote_ip"])
	assert.NotNil(t, fields["host"])
	delete(fields, "latency")
	delete(fields, "remote_ip")
	delete(fields, "host")

	return fields
}

// TestServer_PanicAfterResponseStarted: a handler that panics after it sent a part of its answer aborts the
// connection, so the client reads an error and never a complete answer that is cut short; before anything was sent the
// answer is the 500 of the relay. In both cases the panic is counted once, logged once (the value is cut to 1024
// characters), and the request has one access record with the status that was sent (the error of the request in it).
func TestServer_PanicAfterResponseStarted(t *testing.T) {
	t.Parallel()

	huge := strings.Repeat("X", 2048)
	longID := strings.Repeat("r", 400)
	// the library cuts the value of the panic to 1024 characters, the last one the ellipsis
	wantError := "panic: " + huge[:1023] + "…"

	tests := []struct {
		wantReadErr    error
		wantAccess     map[string]any
		wantCounted    map[string]float64
		name           string
		wantBody       string
		wantAccessText string
		wantAccessLvl  slog.Level
		wantStatus     int
		started        bool
	}{
		{
			name: "after the response started", started: true, wantStatus: http.StatusOK, wantBody: "partial",
			wantReadErr: io.ErrUnexpectedEOF, wantCounted: map[string]float64{"200": 1},
			wantAccessLvl: slog.LevelDebug, wantAccessText: "Success",
			wantAccess: map[string]any{
				"error": wantError, "flagset": "default", "request": "GET " + streamV1Sse, "request_id": longID[:256],
				"size": int64(7), "status": int64(http.StatusOK), "user_agent": userAgentGo,
			},
		},
		{
			name: "before anything was sent", wantStatus: http.StatusInternalServerError,
			wantAccessLvl: slog.LevelError, wantCounted: map[string]float64{"500": 1}, wantAccessText: "Server error",
			wantAccess: map[string]any{
				"error": wantError, "flagset": "default", "request": "GET " + streamV1Sse, "request_id": longID[:256],
				"size": int64(36), "status": int64(http.StatusInternalServerError), "user_agent": userAgentGo,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			srv := newTestServer(t, conf, &service.Services{
				Metrics:    metrics,
				SSEService: panicAfterWriteStream{panicVal: huge, writeBeforePanic: tt.started},
			}, logger)

			server, left := serveAborting(t, srv.Handler())

			resp := get(t, server.URL+streamV1Sse, http.Header{"X-Request-Id": {longID}})

			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tt.wantStatus, resp.StatusCode)

			body, readErr := io.ReadAll(resp.Body)
			if tt.wantReadErr != nil {
				require.ErrorIs(t, readErr, tt.wantReadErr, "the client sees the cut")
			} else {
				require.NoError(t, readErr)
				assert.Contains(t, string(body), internalServerError)
			}

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, string(body))
			}

			<-left

			assert.Equal(t, map[string]float64{nameAPI: 1, nameOps: 0}, panicSeries(t, metrics.Registry))

			assert.Equal(t, tt.wantCounted, requestsByCode(t, metrics.Registry),
				"the request is counted with the status that was sent")

			panics := logs.FilterMessage(panicRecoveredMessage).All()
			require.Len(t, panics, 1, "the panic is logged once")
			assert.Equal(t, slog.LevelError, panics[0].Level)

			text, _ := panics[0].ContextMap()["panic"].(string)
			assert.Equal(t, 1024, utf8.RuneCountInString(text))

			access := logs.FilterMessage(tt.wantAccessText).All()
			require.Len(t, access, 1, "one access record")
			assert.Equal(t, tt.wantAccessLvl, access[0].Level)
			assert.Equal(t, tt.wantAccess, accessFields(t, access[0]))

			withStatus := 0

			for _, entry := range logs.All() {
				if _, ok := entry.ContextMap()["status"]; ok {
					withStatus++
				}
			}

			assert.Equal(t, 1, withStatus, "the request has one access record and no other record carries a status")
		})
	}
}

// breakingWriter panics on the write after the first one, which is what a stream or a socket does when its
// connection fails in the middle of the work.
type breakingWriter struct {
	http.ResponseWriter

	writes *atomic.Int32
}

func (w breakingWriter) Write(p []byte) (int, error) {
	if w.writes.Add(1) > 1 {
		panic("stream write failed")
	}

	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		return n, fmt.Errorf("writing to the client: %w", err)
	}

	return n, nil
}

func (w breakingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// breakingSSE is the SSE broker whose writer fails on its second write.
type breakingSSE struct{ *stream.SSEBroker }

func (s breakingSSE) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.SSEBroker.ServeHTTP(breakingWriter{ResponseWriter: w, writes: &atomic.Int32{}}, r)
}

// TestServer_SSEPanicMidStream: an event stream whose handler panics after it had sent its first bytes ends for the
// client as a broken stream (an unexpected end, not the clean end of a closed stream), the panic is logged and counted
// once, and the client does not stay on the stream.
func TestServer_SSEPanicMidStream(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)

	broker := stream.NewSSEBroker()

	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: breakingSSE{broker}}, logger)
	server, left := serveAborting(t, srv.Handler())

	resp := get(t, server.URL+streamV1Sse, nil)

	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	reader := bufio.NewReader(resp.Body)
	first, err := reader.ReadString('\n')
	require.NoError(t, err)
	assert.Equal(t, ": connected\n", first)
	assert.Equal(t, 1, broker.Connections())

	// the client is subscribed (the preamble is written after that): the event makes the stream write again
	require.NoError(t, broker.BroadcastFlagChanges(stringsx.DefaultFlagSetName, notifier.DiffCache{}))

	_, err = io.ReadAll(reader)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	<-left

	assert.Equal(t, 0, broker.Connections(), "the broker dropped the client")
	assert.Equal(t, map[string]float64{nameAPI: 1, nameOps: 0}, panicSeries(t, metrics.Registry))

	panics := logs.FilterMessage(panicRecoveredMessage).All()
	require.Len(t, panics, 1)
	assert.Equal(t, "stream write failed", panics[0].ContextMap()["panic"])
}

// breakingWebsocket is the websocket broker that panics when the connection is given its baseline: after the upgrade,
// with the connection hijacked and registered.
type breakingWebsocket struct{ stream.WebsocketService }

func (breakingWebsocket) Baseline(stream.WebsocketConnector, uint64) {
	panic("websocket handler failed")
}

// TestServer_WebsocketPanicAfterUpgrade: a websocket handler that panics after the upgrade writes nothing to the
// hijacked connection (no 500 into the frames), logs the panic once, counts it, closes the connection (the client
// reads an abnormal closure) and the broker removes the client.
func TestServer_WebsocketPanicAfterUpgrade(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)

	broker := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	srv := newTestServer(t, conf,
		&service.Services{Metrics: metrics, WebsocketService: breakingWebsocket{broker}}, logger)
	server, left := serveAborting(t, srv.Handler())

	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/stream/v1/ws/flag/change"

	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()
	defer func() { _ = conn.Close() }()

	messageType, message, err := conn.ReadMessage()
	require.Error(t, err, "no frame: nothing was written to the hijacked connection (got %d, %q)", messageType, message)
	assert.True(t, websocket.IsCloseError(err, websocket.CloseAbnormalClosure), "dropped: %v", err)

	<-left

	assert.Equal(t, 0, broker.Connections(), "the broker removed the client")
	assert.Equal(t, map[string]float64{nameAPI: 1, nameOps: 0}, panicSeries(t, metrics.Registry))

	panics := logs.FilterMessage(panicRecoveredMessage).All()
	require.Len(t, panics, 1)
	assert.Equal(t, "websocket handler failed", panics[0].ContextMap()["panic"])
}

// breakAfterFirstWrite sends the first write of the answer to the client and then panics: a handler that fails while
// it is answering.
type breakAfterFirstWrite struct {
	http.ResponseWriter
}

func (w breakAfterFirstWrite) Write(p []byte) (int, error) {
	_, _ = w.ResponseWriter.Write(p)
	_ = http.NewResponseController(w.ResponseWriter).Flush()

	panic("bulk answer failed")
}

func (w breakAfterFirstWrite) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// TestServer_BulkPanicAfterFirstBytes: a bulk evaluation that fails after its first bytes reached the client is an
// error for the client (the body ends unexpectedly), never a truncated JSON document that reads as complete.
func TestServer_BulkPanicAfterFirstBytes(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger)
	handler := srv.Handler()

	server, left := serveAborting(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(breakAfterFirstWrite{ResponseWriter: w}, r)
	}))

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+bulkPath,
		strings.NewReader(contextTargetingKeyUserOne))
	require.NoError(t, err)

	req.Header.Set("Content-Type", "application/json")

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	body, err := io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF, "the client sees the cut")
	assert.NotEmpty(t, body, "the first bytes arrived")

	<-left

	assert.Equal(t, map[string]float64{nameAPI: 1, nameOps: 0}, panicSeries(t, metrics.Registry))

	panics := logs.FilterMessage(panicRecoveredMessage).All()
	require.Len(t, panics, 1)
	assert.Equal(t, "bulk answer failed", panics[0].ContextMap()["panic"])
}
