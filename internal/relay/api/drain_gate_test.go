package api_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// servedSet is a flag set that serves the configuration "served".
type servedSet struct {
	service.UnorderedConfig
	service.FlagSet
}

func (s servedSet) Capabilities() service.FlagSetCapabilities {
	capabilities := s.FlagSet.Capabilities()
	capabilities.Versioned = s

	return capabilities
}

func (servedSet) ConfigETag() string { return "served" }

func (servedSet) ConfigModified() time.Time { return time.Unix(1000, 0) }

// heldCheckResolver is a resolver whose flag source check is held until the test releases it, and that remembers
// whether the context of the check was still alive when it was released.
type heldCheckResolver struct {
	*mock.Resolver

	entered  chan struct{}
	release  chan struct{}
	ctxAfter atomic.Pointer[error]
}

func (r *heldCheckResolver) Capabilities() service.ResolverCapabilities {
	return service.ResolverCapabilities{Refresher: r}
}

func (r *heldCheckResolver) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	r.entered <- struct{}{}

	<-r.release

	err := ctx.Err()
	r.ctxAfter.Store(&err)

	return service.RefreshOutcome{Changed: true, Applied: true}, nil
}

// A bulk evaluation that waits for a flag source check while the servers drain gets its check: the check runs until
// the servers have stopped, not until the stop is asked for.
func TestServer_DrainKeepsTheCheckOfARequestInFlight(t *testing.T) {
	t.Parallel()

	set, err := newDefaultFlags(t, nil).FlagSet("")
	require.NoError(t, err)

	resolver := &heldCheckResolver{
		Resolver: &mock.Resolver{Set: servedSet{FlagSet: set}, Default: true},
		entered:  make(chan struct{}, 1), release: make(chan struct{}),
	}
	conf := testConfig(t)

	listener, port := testhelpers.ListenLocal(t)
	conf.settings.Port = port

	metrics, metricsErr := metric.NewMetrics()
	require.NoError(t, metricsErr)

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, newTestLogger(t).Slog,
		api.WithListener(listener), api.WithFlagSetResolver(resolver))

	go srv.StartWithContext(t.Context())

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	waitForServer(t, baseURL)

	status := make(chan int, 1)

	go func() {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost,
			baseURL+bulkPath+"?flagConfigEtag=newer", strings.NewReader(`{"context":{"targetingKey":"u"}}`))
		if !assert.NoError(t, reqErr) {
			status <- 0

			return
		}

		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		resp, doErr := testclient.New(t).Do(req)
		if !assert.NoError(t, doErr) {
			status <- 0

			return
		}

		_ = resp.Body.Close()

		status <- resp.StatusCode
	}()

	<-resolver.entered // the check is in flight

	stopped := make(chan struct{})

	go func() {
		defer close(stopped)

		srv.Stop(context.WithoutCancel(t.Context()))
	}()

	// the drain has begun when the listener no longer accepts
	require.Eventually(t, func() bool {
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
		if dialErr != nil {
			return true
		}

		_ = conn.Close()

		return false
	}, 10*time.Second, 5*time.Millisecond, "the server never began to drain")

	close(resolver.release)

	assert.Equal(t, http.StatusOK, <-status, "the request in flight is answered")
	<-stopped

	cause := resolver.ctxAfter.Load()
	require.NotNil(t, cause)
	assert.NoError(t, *cause, "the check was not cut by the drain")
}

// Cancelling StartWithContext's ctx still lets an in-flight configGate check complete during drain,
// and /health does not panic when MonitoringService is nil.
func TestServer_CancelledStartCtxKeepsGateCheckAndNilHealthDoesNotPanic(t *testing.T) {
	t.Parallel()

	set, err := newDefaultFlags(t, nil).FlagSet("")
	require.NoError(t, err)

	resolver := &heldCheckResolver{
		Resolver: &mock.Resolver{Set: servedSet{FlagSet: set}, Default: true},
		entered:  make(chan struct{}, 1), release: make(chan struct{}),
	}
	conf := testConfig(t)

	listener, port := testhelpers.ListenLocal(t)
	conf.settings.Port = port

	metrics, metricsErr := metric.NewMetrics()
	require.NoError(t, metricsErr)

	srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, newTestLogger(t).Slog,
		api.WithListener(listener), api.WithFlagSetResolver(resolver))

	startCtx, cancelStart := context.WithCancel(t.Context())
	startDone := make(chan struct{})

	go func() {
		defer close(startDone)

		srv.StartWithContext(startCtx)
	}()

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	waitForServer(t, baseURL)

	// /health returns 200 even without a MonitoringService (no recovered panic).
	healthReq, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/health", http.NoBody)
	require.NoError(t, reqErr)

	healthResp, doErr := testclient.New(t).Do(healthReq)
	require.NoError(t, doErr)

	_ = healthResp.Body.Close()
	assert.Equal(t, http.StatusOK, healthResp.StatusCode)
	assert.Empty(t, panicSeries(t, metrics.Registry)["api"])

	status := make(chan int, 1)

	go func() {
		req, postErr := http.NewRequestWithContext(t.Context(), http.MethodPost,
			baseURL+bulkPath+"?flagConfigEtag=newer", strings.NewReader(`{"context":{"targetingKey":"u"}}`))
		if !assert.NoError(t, postErr) {
			status <- 0

			return
		}

		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		resp, errDo := testclient.New(t).Do(req)
		if !assert.NoError(t, errDo) {
			status <- 0

			return
		}

		_ = resp.Body.Close()

		status <- resp.StatusCode
	}()

	<-resolver.entered
	cancelStart()

	require.Eventually(t, func() bool {
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
		if dialErr != nil {
			return true
		}

		_ = conn.Close()

		return false
	}, 10*time.Second, 5*time.Millisecond, "the server never began to drain")

	close(resolver.release)

	assert.Equal(t, http.StatusOK, <-status)
	<-startDone

	cause := resolver.ctxAfter.Load()
	require.NotNil(t, cause)
	assert.NoError(t, *cause)
}
