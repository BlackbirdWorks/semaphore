package api_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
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

const (
	userAgentGo    = "Go-http-client/1.1"
	successMessage = "Success"
)

// clientCut is what clientSees says of a body that ended unexpectedly.
const clientCut = "200 cut"

// observed is what a histogram of the HTTP metrics holds, summed over its series.
type observed struct {
	count uint64
	sum   float64
}

// breakingWriter panics on the write after the first one, which is what a stream or a socket does when its
// connection fails in the middle of the work.
type breakingWriter struct {
	http.ResponseWriter

	writes *atomic.Int32
}

// breakingSSE is the SSE broker whose writer fails on its second write.
type breakingSSE struct{ *stream.SSEBroker }

// breakingWebsocket is the websocket broker that panics when the connection is given its baseline: after the upgrade,
// with the connection hijacked and registered.
type breakingWebsocket struct{ stream.WebsocketService }

// breakAfterFirstWrite sends the first write of the answer to the client and then panics: a handler that fails while
// it is answering.
type breakAfterFirstWrite struct {
	http.ResponseWriter
}

// streamFunc is the event stream service that serves what fn does.
type streamFunc struct {
	emptySSE

	fn http.HandlerFunc
}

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

// histogramOf returns the observations of the named histogram of the HTTP metrics.
func histogramOf(t *testing.T, registry *prometheus.Registry, name string) observed {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	var out observed

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		for _, series := range family.GetMetric() {
			out.count += series.GetHistogram().GetSampleCount()
			out.sum += series.GetHistogram().GetSampleSum()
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
		wantSize       float64
		wantStatus     int
		started        bool
	}{
		{
			name:           "after the response started",
			started:        true,
			wantSize:       7,
			wantStatus:     http.StatusOK,
			wantBody:       "partial",
			wantReadErr:    io.ErrUnexpectedEOF,
			wantCounted:    map[string]float64{"200": 1},
			wantAccessLvl:  slog.LevelDebug,
			wantAccessText: successMessage,
			wantAccess: map[string]any{
				"error": wantError, "flagset": "default", "request": "GET " + streamV1Sse, "request_id": longID[:256],
				"size": int64(7), "status": int64(http.StatusOK), "user_agent": userAgentGo,
			},
		},
		{
			name:           "before anything was sent",
			wantSize:       36,
			wantStatus:     http.StatusInternalServerError,
			wantAccessLvl:  slog.LevelError,
			wantCounted:    map[string]float64{"500": 1},
			wantAccessText: serverError,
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

			//nolint:errcheck // best-effort cleanup in defer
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

			for _, name := range []string{"semaphore_request_duration_seconds", "semaphore_request_size_bytes"} {
				assert.EqualValues(t, 1, histogramOf(t, metrics.Registry, name).count, "%s: observed once", name)
			}

			assert.Equal(
				t,
				observed{count: 1, sum: tt.wantSize},
				histogramOf(t, metrics.Registry, "semaphore_response_size_bytes"),
				"the size is what was sent",
			)

			panics := logs.FilterMessage(panicRecoveredMessage).All()
			require.Len(t, panics, 1, "the panic is logged once")
			assert.Equal(t, slog.LevelError, panics[0].Level)

			//nolint:errcheck // optional type assertion in test fake or helper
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

func (s breakingSSE) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.SSEBroker.ServeHTTP(breakingWriter{ResponseWriter: w, writes: &atomic.Int32{}}, r)
}

func (s breakingSSE) ServeKeyed(w http.ResponseWriter, r *http.Request, apiKey string, stillValid func() bool) {
	s.SSEBroker.ServeKeyed(breakingWriter{ResponseWriter: w, writes: &atomic.Int32{}}, r, apiKey, stillValid)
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

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: breakingSSE{broker}}, logger)
	server, left := serveAborting(t, srv.Handler())

	resp := get(t, server.URL+streamV1Sse, nil)

	//nolint:errcheck // best-effort cleanup in defer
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

	broker := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	srv := newTestServer(t, conf,
		&service.Services{Metrics: metrics, WebsocketService: breakingWebsocket{broker}}, logger)
	server, left := serveAborting(t, srv.Handler())

	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/stream/v1/ws/flag/change"

	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }()

	messageType, message, err := conn.ReadMessage()
	require.Error(t, err, "no frame: nothing was written to the hijacked connection (got %d, %q)", messageType, message)
	assert.True(t, websocket.IsCloseError(err, websocket.CloseAbnormalClosure), "dropped: %v", err)

	<-left

	assert.Equal(t, 0, broker.Connections(), "the broker removed the client")
	assert.Equal(t, map[string]float64{nameAPI: 1, nameOps: 0}, panicSeries(t, metrics.Registry))
	// no status was sent on the hijacked connection (a 500 would be a lie: the connection does not carry HTTP any
	// more), so the request is not counted (huma-middleware v0.5.0, note on a panic after a hijack) and its access
	// record has the status 0
	assert.Equal(t, map[string]float64{}, requestsByCode(t, metrics.Registry))

	var statuses []any

	for _, entry := range logs.All() {
		if status, ok := entry.ContextMap()["status"]; ok {
			statuses = append(statuses, status)
		}
	}

	assert.Equal(t, []any{int64(0)}, statuses, "the one access record")

	panics := logs.FilterMessage(panicRecoveredMessage).All()
	require.Len(t, panics, 1)
	assert.Equal(t, "websocket handler failed", panics[0].ContextMap()["panic"])
}

// TestServer_WebsocketNormalClose: a websocket request that ends normally is recorded with 200, not 101. The websocket
// library (gorilla, ws_flag_change.go) writes the 101 handshake as raw bytes on the hijacked connection and never calls
// WriteHeader, so no recorder can see the status. The row pins what an operator reads today.
func TestServer_WebsocketNormalClose(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)

	broker := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics, WebsocketService: broker}, logger)
	server, left := serveAborting(t, srv.Handler())

	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/stream/v1/ws/flag/change"

	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode, "the client got 101")
	require.NoError(t, conn.Close())

	<-left

	assert.Equal(t, map[string]float64{"200": 1}, requestsByCode(t, metrics.Registry))

	var statuses []any

	for _, entry := range logs.All() {
		if status, ok := entry.ContextMap()["status"]; ok {
			statuses = append(statuses, status)
		}
	}

	assert.Equal(t, []any{int64(http.StatusOK)}, statuses, "the one access record")
}

func (w breakAfterFirstWrite) Write(p []byte) (int, error) {
	//nolint:errcheck // best-effort write in test handler or fake
	_, _ = w.ResponseWriter.Write(p)
	//nolint:errcheck // best-effort cleanup in test teardown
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

	//nolint:errcheck // best-effort cleanup in defer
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

func (s streamFunc) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.fn(w, r) }

func (s streamFunc) ServeKeyed(w http.ResponseWriter, r *http.Request, _ string, _ func() bool) {
	s.fn(w, r)
}

// flushText sends text and puts it on the wire.
func flushText(w http.ResponseWriter, text string) {
	//nolint:errcheck // best-effort write in test handler or fake
	_, _ = w.Write([]byte(text))
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = http.NewResponseController(w).Flush()
}

// TestServer_RequestEndings: every way a request can end, over a real server: what the client sees, how the request is
// counted in semaphore_requests_total (by code) and which access record it has. A request that the client left is
// counted and logged as the response it was given; a request that was aborted before anything was sent has no code to
// count, and its access record has status 0 at the error level.
func TestServer_RequestEndings(t *testing.T) {
	t.Parallel()

	const none = "no response"

	type access struct {
		message string
		status  int64
		level   slog.Level
	}

	tests := []struct {
		serve           func(entered chan struct{}) *service.Services
		name            string
		wantClient      string
		wantCount       map[string]float64
		wantAccess      access
		wantPanics      float64
		leaveEarly      bool
		leaveAfterFirst bool
	}{
		{
			name: "handler answers",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, _ *http.Request) {
					flushText(w, "ok")
				}}}
			},
			wantClient: "200 ok", wantCount: map[string]float64{"200": 1},
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "handler panics before it sent anything",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(http.ResponseWriter, *http.Request) {
					panic("boom")
				}}}
			},
			wantClient: "500", wantCount: map[string]float64{"500": 1}, wantPanics: 1,
			wantAccess: access{message: serverError, status: 500, level: slog.LevelError},
		},
		{
			name: "handler panics after it sent a part",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, _ *http.Request) {
					flushText(w, "partial")
					panic("boom")
				}}}
			},
			wantClient: clientCut, wantCount: map[string]float64{"200": 1}, wantPanics: 1,
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "handler flushes before any write, then returns",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, _ *http.Request) {
					//nolint:errcheck // best-effort cleanup in test teardown
					_ = http.NewResponseController(w).Flush()
				}}}
			},
			wantClient: "200 ", wantCount: map[string]float64{"200": 1},
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "handler flushes before any write, writes, then returns",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, _ *http.Request) {
					//nolint:errcheck // best-effort cleanup in test teardown
					_ = http.NewResponseController(w).Flush()
					flushText(w, "late")
				}}}
			},
			wantClient: "200 late", wantCount: map[string]float64{"200": 1},
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "handler flushes before any write, then panics",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, _ *http.Request) {
					//nolint:errcheck // best-effort cleanup in test teardown
					_ = http.NewResponseController(w).Flush()

					panic("boom")
				}}}
			},
			wantClient: clientCut, wantCount: map[string]float64{"200": 1}, wantPanics: 1,
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "handler aborts the connection itself before it sent anything",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(http.ResponseWriter, *http.Request) {
					panic(http.ErrAbortHandler)
				}}}
			},
			wantClient: none, wantCount: map[string]float64{},
			wantAccess: access{message: serverError, status: 0, level: slog.LevelError},
		},
		{
			name: "stream ended by the client",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, r *http.Request) {
					flushText(w, "first")
					<-r.Context().Done()
				}}}
			},
			wantClient: "200 left", leaveAfterFirst: true, wantCount: map[string]float64{"200": 1},
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "stream ended by the server",
			serve: func(chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(w http.ResponseWriter, _ *http.Request) {
					flushText(w, "first")
				}}}
			},
			wantClient: "200 first", wantCount: map[string]float64{"200": 1},
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
		},
		{
			name: "client gone before anything was sent",
			serve: func(entered chan struct{}) *service.Services {
				return &service.Services{SSEService: streamFunc{fn: func(_ http.ResponseWriter, r *http.Request) {
					close(entered)
					<-r.Context().Done()
				}}}
			},
			wantClient: "gone", wantCount: map[string]float64{"200": 1}, leaveEarly: true,
			wantAccess: access{message: successMessage, status: 200, level: slog.LevelDebug},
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
			entered := make(chan struct{})
			services := tt.serve(entered)
			services.Metrics = metrics
			srv := newTestServer(t, conf, services, logger)
			server, left := serveAborting(t, srv.Handler())

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+streamV1Sse, http.NoBody)
			require.NoError(t, err)

			if tt.leaveEarly {
				go func() {
					<-entered
					cancel()
				}()
			}

			assert.Equal(t, tt.wantClient, clientSees(t, testclient.New(t), req, tt.leaveAfterFirst, cancel))

			cancel()
			<-left

			assert.Equal(t, tt.wantCount, requestsByCode(t, metrics.Registry))
			assert.Equal(t, map[string]float64{nameAPI: tt.wantPanics, nameOps: 0}, panicSeries(t, metrics.Registry))

			var records []slogutil.Entry

			for _, entry := range logs.All() {
				if _, ok := entry.ContextMap()["status"]; ok {
					records = append(records, entry)
				}
			}

			require.Len(t, records, 1, "one access record")
			assert.Equal(t, tt.wantAccess.message, records[0].Message)
			assert.Equal(t, tt.wantAccess.level, records[0].Level)
			assert.Equal(t, tt.wantAccess.status, records[0].ContextMap()["status"])
		})
	}
}

// clientSees reads the answer of req as a client does and says what it saw: the status and the body, "cut" for a body
// that ended unexpectedly, "left" for a client that stops reading after the first chunk, "gone" for a request that was
// cancelled before an answer came, "no response" for a connection that was closed with no answer.
func clientSees(t *testing.T, client *http.Client, req *http.Request, leaveAfterFirst bool, cancel func()) string {
	t.Helper()

	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return "gone"
		}

		return "no response"
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return strconv.Itoa(resp.StatusCode)
	}

	if leaveAfterFirst {
		buf := make([]byte, 5)
		_, err = io.ReadFull(resp.Body, buf)
		require.NoError(t, err)
		cancel()

		return "200 left"
	}

	body, err := io.ReadAll(resp.Body)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return clientCut
	}

	require.NoError(t, err)

	return "200 " + string(body)
}

// TestServer_PanicAfterResponseStartedHTTP2: on HTTP/2 the abort resets the stream: the client reads an error from the
// body (never a complete answer), and the request is counted with the status that was sent.
func TestServer_PanicAfterResponseStartedHTTP2(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	srv := newTestServer(t, conf, &service.Services{
		Metrics:    metrics,
		SSEService: panicAfterWriteStream{panicVal: "boom", writeBeforePanic: true},
	}, logger)

	left := make(chan struct{}, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { left <- struct{}{} }()

		srv.Handler().ServeHTTP(w, r)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+streamV1Sse, http.NoBody)
	require.NoError(t, err)

	resp, err := server.Client().Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, 2, resp.ProtoMajor)
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	_, err = io.ReadAll(resp.Body)
	require.Error(t, err, "the client sees the reset")
	assert.Contains(t, err.Error(), "stream error")

	<-left

	assert.Equal(t, map[string]float64{"200": 1}, requestsByCode(t, metrics.Registry))
	assert.Equal(t, map[string]float64{nameAPI: 1, nameOps: 0}, panicSeries(t, metrics.Registry))
	assert.Len(t, logs.FilterMessage(panicRecoveredMessage).All(), 1)
}
