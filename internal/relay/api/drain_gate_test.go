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
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// servedSet is a flag set that serves the configuration "served".
type servedSet struct {
	service.UnorderedConfig
	service.FlagSet
}

// heldCheckResolver is a resolver whose flag source check is held until the test releases it, and that remembers
// whether the context of the check was still alive when it was released.
type heldCheckResolver struct {
	*relaymock.Resolver

	entered  chan struct{}
	release  chan struct{}
	ctxAfter atomic.Pointer[error]
}

type gateCheckResult struct {
	err    error
	status int
}

func (s servedSet) Capabilities() service.FlagSetCapabilities {
	capabilities := s.FlagSet.Capabilities()
	capabilities.Versioned = s

	return capabilities
}

func (servedSet) ConfigETag() string { return "served" }

func (servedSet) ConfigModified() time.Time { return time.Unix(1000, 0) }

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
		Resolver: &relaymock.Resolver{Set: servedSet{FlagSet: set}, Default: true},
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

		//nolint:errcheck // best-effort cleanup in test teardown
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

		//nolint:errcheck // best-effort cleanup in test teardown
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

func postGateCheck(ctx context.Context, client *http.Client, baseURL string, results chan<- gateCheckResult) {
	req, postErr := http.NewRequestWithContext(ctx, http.MethodPost,
		baseURL+bulkPath+"?flagConfigEtag=newer", strings.NewReader(`{"context":{"targetingKey":"u"}}`))
	if postErr != nil {
		results <- gateCheckResult{err: postErr}

		return
	}

	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	resp, errDo := client.Do(req)
	if errDo != nil {
		results <- gateCheckResult{err: errDo}

		return
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	results <- gateCheckResult{status: resp.StatusCode}
}

func awaitListenerClosed(t *testing.T, addr string) {
	t.Helper()

	require.Eventually(t, func() bool {
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
		if dialErr != nil {
			return true
		}

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()

		return false
	}, 10*time.Second, 5*time.Millisecond, "the server never began to drain")
}

// StartWithContext decouples the configGate check lifecycle from StartWithContext cancellation,
// and /health handles nil MonitoringService without panicking.
func TestServer_StartWithContext_DrainGate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		cancelStartCtx   bool
		nilMonitoring    bool
		wantHealthStatus int
		wantCheckStatus  int
		wantPanics       float64
	}{
		{
			name:             "cancelled start context with nil monitoring service",
			cancelStartCtx:   true,
			nilMonitoring:    true,
			wantHealthStatus: http.StatusOK,
			wantCheckStatus:  http.StatusOK,
			wantPanics:       0,
		},
		{
			name:             "active start context with monitoring service",
			cancelStartCtx:   false,
			nilMonitoring:    false,
			wantHealthStatus: http.StatusOK,
			wantCheckStatus:  http.StatusOK,
			wantPanics:       0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, err := newDefaultFlags(t, nil).FlagSet("")
			require.NoError(t, err)

			resolver := &heldCheckResolver{
				Resolver: &relaymock.Resolver{Set: servedSet{FlagSet: set}, Default: true},
				entered:  make(chan struct{}, 1),
				release:  make(chan struct{}),
			}
			conf := testConfig(t)

			listener, port := testhelpers.ListenLocal(t)
			conf.settings.Port = port

			metrics, metricsErr := metric.NewMetrics()
			require.NoError(t, metricsErr)

			services := &service.Services{Metrics: metrics}
			if !tt.nilMonitoring {
				services.MonitoringService = okMonitoring{}
			}

			srv := newTestServer(t, conf, services, newTestLogger(t).Slog,
				api.WithListener(listener), api.WithFlagSetResolver(resolver))

			startCtx, cancelStart := context.WithCancel(t.Context())
			defer cancelStart()

			startDone := make(chan struct{})

			go func() {
				defer close(startDone)

				srv.StartWithContext(startCtx)
			}()

			baseURL := fmt.Sprintf(httpLocalhostD, port)
			waitForServer(t, baseURL)

			healthReq, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/health", http.NoBody)
			require.NoError(t, reqErr)

			healthResp, doErr := testclient.New(t).Do(healthReq)
			require.NoError(t, doErr)

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = healthResp.Body.Close()
			assert.Equal(t, tt.wantHealthStatus, healthResp.StatusCode)
			assert.InDelta(t, tt.wantPanics, panicSeries(t, metrics.Registry)["api"], 0)

			results := make(chan gateCheckResult, 1)
			go postGateCheck(t.Context(), testclient.New(t), baseURL, results)

			<-resolver.entered

			if tt.cancelStartCtx {
				cancelStart()
				awaitListenerClosed(t, listener.Addr().String())
			}

			close(resolver.release)

			got := <-results
			require.NoError(t, got.err)
			assert.Equal(t, tt.wantCheckStatus, got.status)
			cancelStart()
			<-startDone

			cause := resolver.ctxAfter.Load()
			require.NotNil(t, cause)
			assert.NoError(t, *cause)
		})
	}
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (r *heldCheckResolver) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return r.Refresh(ctx)
}
