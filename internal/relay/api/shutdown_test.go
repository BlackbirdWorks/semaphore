package api_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// A shutdown that arrives before the server started returns at once without an error, and the start that follows
// returns at once too and closes the listener it was given.
func TestShutdownBeforeStart(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	t.Cleanup(func() { _ = listener.Close() })

	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	srv := newTestServer(t, conf, &service.Services{}, slog.New(slog.DiscardHandler), api.WithListener(listener))

	require.NoError(t, srv.Shutdown(t.Context()))

	started := make(chan struct{})

	go func() {
		defer close(started)

		srv.StartWithContext(t.Context())
	}()

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the start after a shutdown did not return")
	}

	_, acceptErr := listener.Accept()
	assert.ErrorIs(t, acceptErr, net.ErrClosed, "the listener of the server was closed")
}

const (
	nameAPI = "api"
	nameOps = "ops"
)

// gate holds the requests of the test: once it is closed on, every call announces itself and waits.
type gate struct {
	entered chan struct{}
	release chan struct{}
	held    atomic.Bool
}

func (g *gate) pass() {
	if g.held.Load() {
		g.entered <- struct{}{}

		<-g.release
	}
}

// heldMonitoring answers /health, which the monitoring listener serves, when the gate lets it.
type heldMonitoring struct {
	service.NoProbes

	*relaymock.MockMonitoringService

	gate *gate
}

func (h *heldMonitoring) Health() model.HealthResponse {
	h.gate.pass()

	return model.HealthResponse{Initialized: true}
}

// heldKeys is the source of the API keys: it accepts every key, when the gate lets it. The API listener checks the key
// of an evaluation before it answers.
type heldKeys struct {
	gate *gate
}

func (heldKeys) AuthenticationEnabled() bool { return true }

func (h heldKeys) KeyExists(string) bool {
	h.gate.pass()

	return true
}

func (heldKeys) AdminKeyExists(string) bool { return false }

// heldRig is a server with an API listener and a monitoring listener, each with a request that the test can hold.
type heldRig struct {
	logs     *slogutil.ObservedLogs
	gate     *gate
	urls     map[string]string
	paths    map[string]string
	outcomes chan error
	srv      api.Server
	requests sync.WaitGroup
}

func newHeldRig(t *testing.T) *heldRig {
	t.Helper()

	apiListener, apiPort := testhelpers.ListenLocal(t)
	monitoringListener, monitoringPort := testhelpers.ListenLocal(t)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	flags := newDefaultFlags(t, nil)

	t.Cleanup(flags.Close)

	rig := &heldRig{
		logs: logs,
		gate: &gate{entered: make(chan struct{}, 2), release: make(chan struct{})},
		urls: map[string]string{
			nameAPI: fmt.Sprintf(httpLocalhostD, apiPort), nameOps: fmt.Sprintf(httpLocalhostD, monitoringPort),
		},
		paths:    map[string]string{nameAPI: "/v1/allflags", nameOps: healthPath},
		outcomes: make(chan error, 2),
	}

	conf := &testConf{settings: api.Settings{
		Mode:                     api.ServerModeHTTP,
		Port:                     apiPort,
		MonitoringPort:           monitoringPort,
		Version:                  "",
		Host:                     "",
		MonitoringHost:           nil,
		UnixSocketMode:           nil,
		UnixSocketPath:           "",
		WebsocketAllowedOrigins:  nil,
		TLS:                      nil,
		MonitoringTLS:            nil,
		OfrepEventStream:         ofrep.EventStream{},
		Telemetry:                opentelemetry.Settings{},
		ValidateFlags:            semaphore.ValidateFlagsLimits{},
		EvaluationMaxBodyBytes:   0,
		CollectorMaxBodyBytes:    0,
		ConfigSyncMinInterval:    0,
		CollectorMaxEvents:       0,
		InProcessEvaluation:      false,
		AllowContextDateTime:     false,
		DisableSSE:               false,
		DisableWebsocket:         false,
		WebsocketPingInterval:    0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}}
	monitor := &heldMonitoring{
		MockMonitoringService: &relaymock.MockMonitoringService{
			HealthResponse: model.HealthResponse{Initialized: true},
		},
		gate: rig.gate,
	}

	var err error

	rig.srv, err = api.New(&conf.settings, service.NewAPIKeysFrom(heldKeys{gate: rig.gate}),
		&service.Services{MonitoringService: monitor, Metrics: &metric.Metrics{}}, logger,
		api.WithListener(apiListener), api.WithMonitoringListener(monitoringListener),
		api.WithFlagSetResolver(flags))
	require.NoError(t, err)

	go rig.srv.StartWithContext(context.Background())

	waitForServer(t, rig.urls[nameOps])

	// registered last, so it runs first: the held handlers end, then every client is joined
	t.Cleanup(rig.requests.Wait)
	t.Cleanup(func() { close(rig.gate.release) })

	return rig
}

// hold sends a request to each named listener and returns once every handler has it.
func (r *heldRig) hold(t *testing.T, names ...string) {
	t.Helper()

	r.gate.held.Store(true)

	for _, name := range names {
		method, body := http.MethodGet, ""
		if name == nameAPI {
			method, body = http.MethodPost, `{"evaluationContext":{"key":"u"}}`
		}

		req, err := http.NewRequestWithContext(t.Context(), method, r.urls[name]+r.paths[name], strings.NewReader(body))
		require.NoError(t, err)

		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Api-Key", "any-key")

		r.requests.Go(func() {
			resp, doErr := testclient.New(t).Do(req)
			if doErr == nil {
				_ = resp.Body.Close()
			}

			r.outcomes <- doErr
		})
	}

	for range names {
		select {
		case <-r.gate.entered:
		case err := <-r.outcomes:
			require.FailNow(t, "a request ended before it reached its handler", "%v", err)
		}
	}
}

// cutLogs is the number of requests in flight that each server logged, at error level, when it closed hard. A server
// that cut nothing has no entry.
func (r *heldRig) cutLogs() map[string]int64 {
	perServer := map[string]int64{}

	for _, entry := range r.logs.All() {
		if entry.Message != "Error shutting down the server, cut" || entry.Level != slog.LevelError {
			continue
		}

		fields := entry.ContextMap()
		name, _ := fields["server"].(string)
		count, _ := fields["inFlightRequests"].(int64)

		perServer[name] = count
	}

	return perServer
}

// idleConnection opens a connection to the named listener that holds no request, and returns once the server has
// accepted it: a request on a second connection of the same listener is answered, and the listener accepts in order.
// The server cannot close such a connection as idle for a few seconds, so a stop with an ended context finds it open.
func (r *heldRig) idleConnection(t *testing.T, name string) {
	t.Helper()

	var dialer net.Dialer

	conn, err := dialer.DialContext(t.Context(), "tcp", strings.TrimPrefix(r.urls[name], "http://"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, r.urls[name]+r.paths[name], http.NoBody)
	require.NoError(t, err)

	req.Header.Set("X-Api-Key", "any-key")

	req.Close = true

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}

// A graceful shutdown with nothing in flight ends without an error. A shutdown whose context is over cuts the
// requests that are still in flight: the error wraps ErrCut and counts them
// in all, the log line of each listener shows its own, and the clients are disconnected. Without a request in flight
// nothing is cut.
func TestServer_Shutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantLogs     map[string]int64
		name         string
		wantCutError string
		held         []string
		// idle opens a connection with no request before the stop
		idle bool
		// cutErrorOptional says that the stop may also return nil: with nothing in flight the server can finish
		// on its own before the context is seen
		cutErrorOptional bool
	}{
		{name: "nothing in flight", wantLogs: map[string]int64{}},
		{
			name: "one request", held: []string{nameAPI},
			wantCutError: "1 request(s) in flight", wantLogs: map[string]int64{nameAPI: 1},
		},
		{
			name: "only a connection with no request: nothing is cut, and no error line", idle: true,
			wantCutError: "0 request(s) in flight", cutErrorOptional: true, wantLogs: map[string]int64{},
		},
		{
			name: "one request on each listener", held: []string{nameAPI, nameOps},
			wantCutError: "2 request(s) in flight", wantLogs: map[string]int64{nameAPI: 1, "monitoring": 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHeldRig(t)

			// before the gate holds the requests: the request that proves the accept is answered
			if tt.idle {
				rig.idleConnection(t, nameAPI)
			}

			rig.hold(t, tt.held...)

			ctx := t.Context()

			if len(tt.held) > 0 || tt.idle {
				// the context is over: the servers close hard
				over, end := context.WithCancel(t.Context())
				end()

				ctx = over
			}

			err := rig.srv.Shutdown(ctx)

			switch {
			case tt.wantCutError == "":
				require.NoError(t, err)
			case tt.cutErrorOptional && err == nil:
			default:
				require.ErrorIs(t, err, api.ErrCut)
				require.ErrorContains(t, err, tt.wantCutError)
			}

			assert.Equal(t, tt.wantLogs, rig.cutLogs())

			// the held requests were disconnected by the hard stop
			for range tt.held {
				require.Error(t, <-rig.outcomes, "the request was cut, not answered")
			}
		})
	}
}

// Stop keeps a bound when its context has none: a request that never ends does not hold it for ever.
func TestServer_Stop(t *testing.T) {
	t.Parallel()

	rig := newHeldRig(t)
	rig.hold(t, nameAPI)

	// the context has no deadline: the server bounds the wait by its default and then cuts the request
	rig.srv.Stop(context.Background())

	require.Error(t, <-rig.outcomes, "the request was cut, not answered")
	assert.Equal(t, map[string]int64{nameAPI: 1}, rig.cutLogs())
}
