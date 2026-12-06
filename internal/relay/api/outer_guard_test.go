package api_test

import (
	"bytes"
	"context"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	partialBody     = "partial"
	layerAttr       = "layer"
	layerMiddleware = "middleware"
	hijackedLogPart = "hijacked"
)

// failOnPanicLog is a log handler that panics when it is asked about a level below the error level while it is armed:
// the middleware that log through it (the request logger, the access log, the body dump) panic with it, outside the
// recovery of the handlers. The record of the recovered panic is at the error level and is not affected.
type failOnPanicLog struct {
	slog.Handler

	armed *atomic.Bool
	value any
}

func (h failOnPanicLog) Enabled(ctx context.Context, level slog.Level) bool {
	if level < slog.LevelError && h.armed.Load() {
		panic(h.value)
	}

	return h.Handler.Enabled(ctx, level)
}

func (h failOnPanicLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return failOnPanicLog{Handler: h.Handler.WithAttrs(attrs), armed: h.armed, value: h.value}
}

func (h failOnPanicLog) WithGroup(name string) slog.Handler {
	return failOnPanicLog{Handler: h.Handler.WithGroup(name), armed: h.armed, value: h.value}
}

// streamBehaviour is what the fake stream service does with the response of a stream request.
type streamBehaviour int

const (
	behaveNothing streamBehaviour = iota
	behaveWrite
	behaveFlush
	behaveHijack
	behavePanic
)

// fakeSSE is a stream service whose requests act as the behaviour says, then arm the log handler that panics (the
// access log asks it once the handler is done: the panic comes from a middleware, after the response started).
type fakeSSE struct {
	stream.SSEService

	armed     *atomic.Bool
	behaviour streamBehaviour
}

func (f fakeSSE) ServeHTTP(w http.ResponseWriter, _ *http.Request) { f.serve(w) }

func (f fakeSSE) ServeKeyed(w http.ResponseWriter, _ *http.Request, _ string, _ func() bool) { f.serve(w) }

func (f fakeSSE) serve(w http.ResponseWriter) {
	switch f.behaviour {
	case behaveWrite:
		_, _ = w.Write([]byte(partialBody))
	case behaveFlush:
		w.WriteHeader(http.StatusTeapot)
		_ = http.NewResponseController(w).Flush()
	case behaveHijack:
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	case behavePanic:
		panic("boom")
	case behaveNothing:
	}

	f.armed.Store(true)
}

// lockedBuffer is the error log of the test server.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// panicSeries returns the count of every series of the panics counter, keyed "listener/layer".
func panicSeries(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	out := map[string]float64{}

	for _, family := range families {
		if family.GetName() != panicsMetric {
			continue
		}

		for _, series := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range series.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}

			out[labels["listener"]+"/"+labels["layer"]] = series.GetCounter().GetValue()
		}
	}

	return out
}

// TestServer_OuterGuard: a panic of a middleware above the recovery of the handlers (a log handler that panics when
// the request logger, the body dump or the access log ask it) is recovered by the outer guard, on a real server and the
// real chain. The 500 of the relay is written only when nothing of the response was sent; otherwise the client gets
// exactly what the handler sent, nothing is appended, and a hijacked connection is not written to (net/http logs a
// write to it in its error log). The panic of a handler is recovered inside, logged once and counted under the
// handler layer; the abort panic passes through.
func TestServer_OuterGuard(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		value         any
		behaviour     streamBehaviour
		armEarly      bool
		wantStatus    int
		wantBody      string
		wantBodyPart  string
		wantClientErr bool
		wantMiddle    float64
		wantHandler   float64
		wantRecord    bool
		wantLayerAttr bool
	}{
		{
			name: "before any write", value: "boom", armEarly: true,
			wantStatus: http.StatusInternalServerError, wantBodyPart: "Internal Server Error",
			wantMiddle: 1, wantRecord: true, wantLayerAttr: true,
		},
		{
			name: "after a body write", value: "boom", behaviour: behaveWrite,
			wantStatus: http.StatusOK, wantBody: partialBody, wantRecord: true, wantLayerAttr: true,
		},
		{
			name: "after the status and a flush", value: "boom", behaviour: behaveFlush,
			wantStatus: http.StatusTeapot, wantBody: "", wantRecord: true, wantLayerAttr: true,
		},
		{
			name: "after a hijack", value: "boom", behaviour: behaveHijack,
			wantClientErr: true, wantRecord: true, wantLayerAttr: true,
		},
		{
			name: "abort passes", value: http.ErrAbortHandler, behaviour: behaveWrite, wantClientErr: true,
		},
		{
			name: "panic of the handler", value: "boom", behaviour: behavePanic,
			wantStatus: http.StatusInternalServerError, wantBodyPart: "Internal Server Error",
			wantHandler: 1, wantRecord: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			base, logs := slogutil.NewObserver(slog.LevelDebug)
			armed := &atomic.Bool{}
			logger := slog.New(failOnPanicLog{Handler: base.Handler(), armed: armed, value: tt.value})
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)

			services := &service.Services{
				Metrics:    metrics,
				SSEService: fakeSSE{armed: armed, behaviour: tt.behaviour},
			}
			srv := newTestServer(t, conf, services, logger)

			errLog := &lockedBuffer{}
			// the chain is done with the request (the outer guard recovered, the record is written) when done is closed:
			// a client that was cut off or a hijacked connection does not tell it
			done := make(chan struct{})
			chain := srv.Handler()
			ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)

				chain.ServeHTTP(w, r)
			}))
			ts.Config.ErrorLog = log.New(errLog, "", 0)
			ts.Start()
			t.Cleanup(ts.Close)

			if tt.armEarly {
				armed.Store(true)
			}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+streamV1Sse, http.NoBody)
			require.NoError(t, err)

			resp, err := testclient.New(t).Do(req)

			if err == nil {
				defer func() { _ = resp.Body.Close() }()
			}

			body := ""

			if err == nil {
				raw, readErr := io.ReadAll(resp.Body)
				if tt.wantClientErr {
					require.Error(t, readErr)
				} else {
					require.NoError(t, readErr)
				}

				body = string(raw)

				assert.Equal(t, tt.wantStatus, resp.StatusCode)
			} else {
				assert.True(t, tt.wantClientErr, "the request failed: %v", err)
			}

			if tt.wantBodyPart != "" {
				assert.Contains(t, body, tt.wantBodyPart)
			} else {
				assert.Equal(t, tt.wantBody, body)
			}

			select {
			case <-done:
			case <-time.After(10 * time.Second):
				require.Fail(t, "the chain did not finish the request")
			}

			armed.Store(false)

			records, withLayer := 0, 0

			for _, entry := range logs.FilterMessage(panicRecoveredMessage).All() {
				records++

				assert.Equal(t, slog.LevelError, entry.Level)

				if entry.ContextMap()[layerAttr] == layerMiddleware {
					withLayer++
				}
			}

			assert.Equal(t, boolCount(tt.wantRecord), records, "records of the panic")
			assert.Equal(t, boolCount(tt.wantLayerAttr), withLayer, "records of the outer guard")
			assert.NotContains(t, errLog.String(), hijackedLogPart)

			series := panicSeries(t, metrics.Registry)
			assert.InDelta(t, tt.wantMiddle, series["api/middleware"], 0)
			assert.InDelta(t, tt.wantHandler, series["api/handler"], 0)
		})
	}
}

func boolCount(b bool) int {
	if b {
		return 1
	}

	return 0
}
