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

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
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
	mock.MockMonitoringService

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

	conf := &testConf{settings: api.Settings{Mode: api.ServerModeHTTP, Port: apiPort, MonitoringPort: monitoringPort}}
	monitor := &heldMonitoring{
		HealthResponse: model.HealthResponse{Initialized: true}, gate: rig.gate}

	rig.srv = api.New(&conf.settings, service.NewAPIKeysFrom(heldKeys{gate: rig.gate}),
		&service.Services{MonitoringService: monitor, Metrics: &metric.Metrics{}}, logger,
		api.WithListener(apiListener), api.WithMonitoringListener(monitoringListener),
		api.WithFlagSetResolver(flags))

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
			resp, doErr := http.DefaultClient.Do(req)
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

// cutLogs is the number of requests in flight that each server logged when it closed hard.
// A server with none is left out.
func (r *heldRig) cutLogs() map[string]int64 {
	perServer := map[string]int64{}

	for _, entry := range r.logs.All() {
		if entry.Message != "Error shutting down the server, cut" {
			continue
		}

		fields := entry.ContextMap()
		name, _ := fields["server"].(string)
		count, _ := fields["inFlightRequests"].(int64)

		// A server whose connection was still closing (a probe the test sent before) is cut with no request in
		// flight: that line says nothing about requests, so it is not counted.
		if count == 0 {
			continue
		}

		perServer[name] = count
	}

	return perServer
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
	}{
		{name: "nothing in flight", wantLogs: map[string]int64{}},
		{
			name: "one request", held: []string{nameAPI},
			wantCutError: "1 request(s) in flight", wantLogs: map[string]int64{nameAPI: 1},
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
			rig.hold(t, tt.held...)

			ctx := t.Context()

			if len(tt.held) > 0 {
				// the context is over: the servers close hard
				over, end := context.WithCancel(t.Context())
				end()

				ctx = over
			}

			err := rig.srv.Shutdown(ctx)

			if tt.wantCutError == "" {
				require.NoError(t, err)
			} else {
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
