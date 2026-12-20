package api_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	promdto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	adminKey                          = "admin-key"
	evalKey                           = "eval-key"
	bearerAdminKey                    = "Bearer " + adminKey
	opsValidateURL                    = "http://ops/admin/v1/flags/validate"
	contextTargetingKeyUserOne        = `{"context":{"targetingKey":"user-1"}}`
	contextTargetingKeySomeKey        = `{ "context":{"targetingKey":"some-key"}}`
	contextTargetingKeySomeKeyCompact = `{"context":{"targetingKey":"some-key"}}`
	httpLocalhostD                    = "http://localhost:%d"
	httpUnixHealth                    = "http://unix/health"
	httpUnixOfrepV                    = "http://unix/ofrep/v1/evaluate/flags/test-flag"
	impossibleToInitializePrometheus  = "impossible to initialize prometheus metrics"
	info                              = "/info"
	metricsPath                       = "/metrics"
	unix                              = "unix"
	unixSocketFileShould              = "Unix socket file should exist"
	unixSocketFileWas                 = "unix socket file was not created in time"
	xGofeatureflagVersion             = "X-Gofeatureflag-Version"
)

// newTestLogger returns a logger that writes to stderr. server.go reports a failed bind with a fatal log,
// and its default reaction is [os.Exit](1): fired from the background goroutine that runs StartWithContext, it
// takes the test binary down and every remaining test in the package is silently skipped. The servers of these
// tests are built with newTestServer, whose exit function fails the test and ends the server goroutine; the
// fatal error is still logged.
func newTestLogger(t *testing.T) *slogkit.Logger {
	t.Helper()

	return slogkit.NewDefault()
}

// testConf is what a server test configures: the settings of the HTTP layer, the API keys and the flag sets.
type testConf struct {
	flags *relaymock.FlagSets
	// live, when set, is the source of the API keys instead of keys: the test replaces them while the server runs.
	live *relaymock.LiveKeys
	keys relaymock.Keys
	// opsURL is the base URL of the ops listener, set by the servers that start one.
	opsURL   string
	settings api.Settings
	// withoutInProcess leaves server.inProcessEvaluation off, as it is by default: every other test server has it on.
	withoutInProcess bool
}

// withOps gives conf an ops listener, bound and kept open, and returns the option that serves it and its base URL.
func withOps(t *testing.T, conf *testConf) (api.Option, string) {
	t.Helper()

	ln, port := testhelpers.ListenLocal(t)
	conf.settings.MonitoringPort = port
	conf.opsURL = fmt.Sprintf(httpLocalhostD, port)

	return api.WithMonitoringListener(ln), conf.opsURL
}

// opsPrefixes are the paths that only the ops listener serves.
func opsPrefixes() []string {
	return []string{
		"/admin/", healthPath, info, metricsPath, livezPath, readyzPath, startupzPath, "/debug/pprof", "/swagger",
		"/openfeature/",
	}
}

// opsPath says whether the ops listener is the one that serves the path.
func opsPath(path string) bool {
	return slices.ContainsFunc(opsPrefixes(), func(prefix string) bool { return strings.HasPrefix(path, prefix) })
}

// serverURL is the base URL that serves path: the ops listener for an ops path, else the main one.
func (c *testConf) serverURL(baseURL, path string) string {
	if opsPath(path) && c.opsURL != "" {
		return c.opsURL
	}

	return baseURL
}

// newDefaultFlags serves fixtures.FlagConfigYAMLParentPath as the only flag set; the notifiers hear its changes.
func newDefaultFlags(tb testing.TB, notifiers []notifier.Notifier) *relaymock.FlagSets {
	tb.Helper()

	cfg := relaymock.FileConfig(fixtures.FlagConfigYAMLParentPath)
	cfg.Notifiers = notifiers

	return relaymock.NewDefault(tb, &cfg)
}

// newTestServer builds a server whose fatal errors (a failed bind, ...) fail the test and end the goroutine of
// the server, instead of calling [os.Exit], which would take the whole test binary down and silently skip the
// remaining tests. Every test server is built with it.
func newTestServer(
	t *testing.T, conf *testConf, services *service.Services, logger *slog.Logger, opts ...api.Option,
) api.Server {
	t.Helper()

	exit := func() {
		select {
		case <-t.Context().Done():
			// the test is over, nobody is left to fail.
		default:
			assert.Fail(t, "the server exited with a fatal error", "see the log of the server")
		}

		runtime.Goexit()
	}

	all := append([]api.Option{api.WithExit(exit)}, opts...)

	conf.settings.InProcessEvaluation = !conf.withoutInProcess

	svc := *services

	if conf.flags != nil {
		all = append(all, api.WithFlagSetResolver(conf.flags))

		if svc.MonitoringService == nil {
			svc.MonitoringService = relaymock.NewMonitoring(conf.flags)
		}
	}

	var keys service.KeySource = conf.keys
	if conf.live != nil {
		keys = conf.live
	}

	srv, err := api.New(&conf.settings, service.NewAPIKeysFrom(keys), &svc, logger, all...)
	require.NoError(t, err)

	return srv
}

// waitForServer blocks until the server accepts connections on baseURL. Binding a listener is
// asynchronous, so a fixed sleep is a coin flip: 10ms is below the Windows timer granularity and
// a loaded runner needs far more than that.
func waitForServer(t *testing.T, baseURL string) {
	t.Helper()
	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+healthPath, http.NoBody)
		require.NoError(t, err)

		resp, err := testclient.New(t).Do(req)
		if err != nil {
			return false
		}

		_ = resp.Body.Close()

		return true
	}, 10*time.Second, 20*time.Millisecond, "server never became reachable on %s", baseURL)
}

func Test_Starting_RelayProxy_with_ops_port(t *testing.T) {
	t.Parallel()

	listener, port := testhelpers.ListenLocal(t)
	monitoringLn, monitoringPort := testhelpers.ListenLocal(t)
	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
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
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	if err != nil {
		log.Slog.LogAttrs(
			context.Background(),
			slog.LevelError,
			impossibleToInitializePrometheus,
			slogkit.Err(err),
		)
	}

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }() // close all the open connections

	prometheusNotifier := metric.NewPrometheusNotifier(metricsV2)
	flagsetManager := newDefaultFlags(t, []notifier.Notifier{
		prometheusNotifier,
	})
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	srv := newTestServer(t,
		proxyConf,
		&services,
		log.Slog,
		api.WithListener(listener),
		api.WithMonitoringListener(monitoringLn),
	)
	go func() { srv.StartWithContext(context.Background()) }()

	defer srv.Stop(context.Background())

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	monitoringURL := fmt.Sprintf(httpLocalhostD, monitoringPort)

	waitForServer(t, baseURL)
	waitForServer(t, monitoringURL)

	req5, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+healthPath, http.NoBody)
	require.NoError(t, err)
	response, err := testclient.New(t).Do(req5)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	// the health is served by the main listener too
	assert.Equal(t, http.StatusOK, response.StatusCode)

	req6, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+metricsPath, http.NoBody)
	require.NoError(t, err)
	responseM, err := testclient.New(t).Do(req6)
	require.NoError(t, err)

	defer func() { _ = responseM.Body.Close() }()

	assert.Equal(t, http.StatusNotFound, responseM.StatusCode)

	req7, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+info, http.NoBody)
	require.NoError(t, err)
	responseI, err := testclient.New(t).Do(req7)
	require.NoError(t, err)

	defer func() { _ = responseI.Body.Close() }()

	assert.Equal(t, http.StatusNotFound, responseI.StatusCode)

	req8, err := http.NewRequestWithContext(t.Context(), http.MethodGet, monitoringURL+healthPath, http.NoBody)
	require.NoError(t, err)
	responseH1, err := testclient.New(t).Do(req8)
	require.NoError(t, err)

	defer func() { _ = responseH1.Body.Close() }()

	assert.Equal(t, http.StatusOK, responseH1.StatusCode)

	req9, err := http.NewRequestWithContext(t.Context(), http.MethodGet, monitoringURL+metricsPath, http.NoBody)
	require.NoError(t, err)
	responseM1, err := testclient.New(t).Do(req9)
	require.NoError(t, err)

	defer func() { _ = responseM1.Body.Close() }()

	assert.Equal(t, http.StatusOK, responseM1.StatusCode)

	req10, err := http.NewRequestWithContext(t.Context(), http.MethodGet, monitoringURL+info, http.NoBody)
	require.NoError(t, err)
	responseI1, err := testclient.New(t).Do(req10)
	require.NoError(t, err)

	defer func() { _ = responseI1.Body.Close() }()

	assert.Equal(t, http.StatusOK, responseI1.StatusCode)
}

func Test_CheckOFREPAPIExists(t *testing.T) {
	t.Parallel()

	listener, port := testhelpers.ListenLocal(t)
	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		keys: relaymock.Keys{
			Admin:      nil,
			Evaluation: []string{fixtures.PlaceholderTest},
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	if err != nil {
		log.Slog.LogAttrs(
			context.Background(),
			slog.LevelError,
			impossibleToInitializePrometheus,
			slogkit.Err(err),
		)
	}

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }() // close all the open connections

	prometheusNotifier := metric.NewPrometheusNotifier(metricsV2)
	flagsetManager := newDefaultFlags(t, []notifier.Notifier{
		prometheusNotifier,
	})
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog, api.WithListener(listener))
	go func() { s.StartWithContext(context.Background()) }()

	defer s.Stop(context.Background())

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	waitForServer(t, baseURL)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		baseURL+fixtures.OFREPEvaluateFlagsPath,
		strings.NewReader(contextTargetingKeySomeKey))
	require.NoError(t, err)
	req.Header.Add(protocol.HeaderAuthorization, bearerTest())
	req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusOK, response.StatusCode)

	req, err = http.NewRequestWithContext(t.Context(), http.MethodPost,
		baseURL+"/ofrep/v1/evaluate/flags/some-key",
		strings.NewReader(contextTargetingKeySomeKey))
	require.NoError(t, err)
	req.Header.Add(protocol.HeaderAuthorization, bearerTest())
	req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err = testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusNotFound, response.StatusCode)

	req, err = http.NewRequestWithContext(t.Context(), http.MethodPost,
		baseURL+ofrepEvaluateTestFlag,
		strings.NewReader(contextTargetingKeySomeKey))
	require.NoError(t, err)
	req.Header.Add(protocol.HeaderAuthorization, bearerTest())
	req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err = testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusOK, response.StatusCode)
}

func Test_Middleware_VersionHeader_Enabled_Default(t *testing.T) {
	t.Parallel()

	listener, port := testhelpers.ListenLocal(t)
	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	require.NoError(t, err)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }()

	flagsetManager := newDefaultFlags(t, nil)
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog, api.WithListener(listener))
	go func() { s.StartWithContext(context.Background()) }()

	defer s.Stop(context.Background())

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	waitForServer(t, baseURL)

	req11, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+v1FlagChange, http.NoBody)
	require.NoError(t, err)
	response, err := testclient.New(t).Do(req11)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusOK, response.StatusCode)
	assert.Equal(t, proxyConf.settings.Version, response.Header.Get(xGofeatureflagVersion))
}

func Test_VersionHeader_Disabled(t *testing.T) {
	t.Parallel()

	listener, port := testhelpers.ListenLocal(t)
	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
			DisableVersionHeader:     true,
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableSemaphoreMetadata: false,
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	require.NoError(t, err)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }()

	flagsetManager := newDefaultFlags(t, nil)
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog, api.WithListener(listener))
	go func() { s.StartWithContext(context.Background()) }()

	defer s.Stop(context.Background())

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	waitForServer(t, baseURL)

	req12, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+v1FlagChange, http.NoBody)
	require.NoError(t, err)
	response, err := testclient.New(t).Do(req12)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusOK, response.StatusCode)
	assert.Empty(t, response.Header.Get(xGofeatureflagVersion))
}

func Test_AuthenticationMiddleware(t *testing.T) {
	t.Parallel()

	t.Run("Non Admin Endpoint", func(t *testing.T) {
		t.Parallel()

		tests := []authMiddlewareTestCase{
			{
				name:          "Authentication disabled",
				configAPIKeys: nil,
				want:          http.StatusOK,
			},
			{
				name:          "Evaluation key provided",
				configAPIKeys: &relaymock.Keys{Evaluation: []string{fixtures.PlaceholderTest}},
				want:          http.StatusUnauthorized,
			},
			{
				name:          "Admin key provided, no evaluation key provided",
				configAPIKeys: &relaymock.Keys{Admin: []string{fixtures.PlaceholderTest}},
				want:          http.StatusOK,
			},
			{
				name: "Evaluation and Admin key provided",
				configAPIKeys: &relaymock.Keys{
					Evaluation: []string{fixtures.PlaceholderTest},
					Admin:      []string{fixtures.PlaceholderTest},
				},
				want: http.StatusUnauthorized,
			},
		}

		runAuthMiddlewareTests(
			t,
			tests,
			func(_ *testing.T, _ authMiddlewareTestCase, baseURL, _ string) (*http.Response, error) {
				req, err := http.NewRequestWithContext(
					context.Background(),
					http.MethodPost,
					baseURL+ofrepEvaluateTestFlag,
					strings.NewReader(contextTargetingKeySomeKeyCompact),
				)
				if err != nil {
					return nil, fmt.Errorf("new request with context: %w", err)
				}

				req.Header.Set("Content-Type", protocol.MIMEApplicationJSON)

				return testclient.New(t).Do(req)
			})
	})

	t.Run("Admin Endpoint", func(t *testing.T) {
		t.Parallel()

		tests := []authMiddlewareTestCase{
			{
				name:          "Authentication disabled",
				configAPIKeys: nil,
				want:          http.StatusUnauthorized,
			},
			{
				name:          "Evaluation key provided",
				configAPIKeys: &relaymock.Keys{Evaluation: []string{fixtures.PlaceholderTest}},
				want:          http.StatusUnauthorized,
			},
			{
				name:          "Admin key provided, no evaluation key provided",
				configAPIKeys: &relaymock.Keys{Admin: []string{fixtures.PlaceholderTest}},
				want:          http.StatusOK,
			},
			{
				name: "Evaluation and Admin key provided",
				configAPIKeys: &relaymock.Keys{
					Evaluation: []string{fixtures.PlaceholderTest},
					Admin:      []string{fixtures.PlaceholderTest},
				},
				want: http.StatusOK,
			},
		}

		runAuthMiddlewareTests(
			t,
			tests,
			func(t *testing.T, tt authMiddlewareTestCase, _, opsURL string) (*http.Response, error) {
				t.Helper()

				request, err := http.NewRequestWithContext(
					t.Context(),
					http.MethodPost,
					opsURL+adminV1Retriever,
					http.NoBody,
				)
				require.NoError(t, err)
				request.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

				if tt.configAPIKeys != nil && len(tt.configAPIKeys.Admin) > 0 {
					request.Header.Add(protocol.HeaderAuthorization, protocol.BearerPrefix+tt.configAPIKeys.Admin[0])
				}

				return testclient.New(t).Do(request)
			})
	})
}

type authMiddlewareTestCase struct {
	configAPIKeys *relaymock.Keys
	name          string
	want          int // http status code
}

// runAuthMiddlewareTests starts a relay proxy for each test case, issues the
// request returned by doRequest, and asserts the resulting HTTP status code.
// It holds the shared table-test setup so Test_AuthenticationMiddleware stays flat.
func runAuthMiddlewareTests(
	t *testing.T,
	tests []authMiddlewareTestCase,
	doRequest func(t *testing.T, tt authMiddlewareTestCase, baseURL, opsURL string) (*http.Response, error),
) {
	t.Helper()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listener, port := testhelpers.ListenLocal(t)

			proxyConf := &testConf{
				settings: api.Settings{
					Mode:                     api.ServerModeHTTP,
					Port:                     port,
					DisableVersionHeader:     true,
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
					MonitoringPort:           0,
					EnableH2C:                false,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableSemaphoreMetadata: false,
				},
			}
			if tt.configAPIKeys != nil {
				proxyConf.keys = *tt.configAPIKeys
			}

			opsOption, opsURL := withOps(t, proxyConf)
			log := newTestLogger(t)

			metricsV2, err := metric.NewMetrics()
			require.NoError(t, err)

			wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			defer func() { _ = wsService.Close(context.Background()) }()

			flagsetManager := newDefaultFlags(t, nil)
			proxyConf.flags = flagsetManager

			services := service.Services{
				WebsocketService: wsService,
				Metrics:          metricsV2,
			}

			s := newTestServer(t, proxyConf, &services, log.Slog, api.WithListener(listener), opsOption)
			go func() { s.StartWithContext(context.Background()) }()

			defer s.Stop(context.Background())

			baseURL := fmt.Sprintf(httpLocalhostD, port)
			waitForServer(t, baseURL)

			response, err := doRequest(t, tt, baseURL, opsURL)
			require.NoError(t, err)

			defer func() { _ = response.Body.Close() }()

			assert.Equal(t, tt.want, response.StatusCode)
		})
	}
}

// skipUnixSocketOnWindows skips the unix socket tests on Windows. Binding an AF_UNIX listener
// there intermittently fails on the CI runners with WSAENETDOWN ("a socket operation encountered
// a dead network"), and unix socket mode is a Unix-only deployment target anyway.
func skipUnixSocketOnWindows(t *testing.T) {
	t.Helper()

	if runtime.GOOS == "windows" {
		t.Skip("AF_UNIX listeners are unreliable on Windows CI (WSAENETDOWN); " +
			"unix socket mode is a Unix-only deployment target")
	}
}

// Helper function to create an HTTP client that can connect via Unix socket.
func newUnixSocketHTTPClient(socketPath string) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, unix, socketPath)
			},
		},
	}
}

func Test_Starting_RelayProxy_UnixSocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)
	// Create a temporary directory for the socket
	tempDir := shortSocketDir(t)

	socketPath := filepath.Join(tempDir, "goff-test.sock")

	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeUnixSocket,
			UnixSocketPath:           socketPath,
			Version:                  "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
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
			Port:                     0,
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	if err != nil {
		log.Slog.LogAttrs(
			context.Background(),
			slog.LevelError,
			impossibleToInitializePrometheus,
			slogkit.Err(err),
		)
	}

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }()

	prometheusNotifier := metric.NewPrometheusNotifier(metricsV2)
	flagsetManager := newDefaultFlags(t, []notifier.Notifier{
		prometheusNotifier,
	})
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog)
	go func() { s.StartWithContext(context.Background()) }()

	defer s.Stop(context.Background())

	// Wait for the socket to be created
	require.Eventually(t, func() bool {
		// The socket file exists as soon as the server binds, before it listens: dial it.
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), unix, socketPath)
		if dialErr != nil {
			return false
		}

		_ = conn.Close()

		return true
	}, 1*time.Second, 10*time.Millisecond, unixSocketFileWas)

	// Verify socket file exists
	_, err = os.Stat(socketPath)
	require.NoError(t, err, unixSocketFileShould)

	// Create a Unix socket HTTP client
	client := newUnixSocketHTTPClient(socketPath)

	// the socket serves the client APIs and the health: the other ops endpoints are not served without an ops port
	for _, target := range []string{"http://unix/metrics", "http://unix/info"} {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
		require.NoError(t, reqErr)
		response, reqErr := client.Do(req)
		require.NoError(t, reqErr)

		_ = response.Body.Close()

		assert.Equal(t, http.StatusNotFound, response.StatusCode, target)
	}
}

func Test_Starting_RelayProxy_UnixSocket_MonitoringPort(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)
	monitoringLn, monitoringPort := testhelpers.ListenLocal(t)
	// Create a temporary directory for the socket
	tempDir := shortSocketDir(t)

	socketPath := filepath.Join(tempDir, "goff-test.sock")

	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeUnixSocket,
			UnixSocketPath:           socketPath,
			MonitoringPort:           monitoringPort,
			Version:                  "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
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
			Port:                     0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	if err != nil {
		log.Slog.LogAttrs(
			context.Background(),
			slog.LevelError,
			impossibleToInitializePrometheus,
			slogkit.Err(err),
		)
	}

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }()

	prometheusNotifier := metric.NewPrometheusNotifier(metricsV2)
	flagsetManager := newDefaultFlags(t, []notifier.Notifier{
		prometheusNotifier,
	})
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog, api.WithMonitoringListener(monitoringLn))
	go func() { s.StartWithContext(context.Background()) }()

	defer s.Stop(context.Background())

	// Wait for the socket to be created
	require.Eventually(t, func() bool {
		// The socket file exists as soon as the server binds, before it listens: dial it.
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), unix, socketPath)
		if dialErr != nil {
			return false
		}

		_ = conn.Close()

		return true
	}, 1*time.Second, 10*time.Millisecond, unixSocketFileWas)

	// Verify socket file exists
	_, err = os.Stat(socketPath)
	require.NoError(t, err, unixSocketFileShould)

	monitoringURL := fmt.Sprintf(httpLocalhostD, monitoringPort)
	waitForServer(t, monitoringURL)

	// Test health endpoint
	req16, err := http.NewRequestWithContext(t.Context(), http.MethodGet, monitoringURL+healthPath, http.NoBody)
	require.NoError(t, err)
	responseH1, err := testclient.New(t).Do(req16)
	require.NoError(t, err)

	defer func() { assert.NoError(t, responseH1.Body.Close()) }()

	assert.Equal(t, http.StatusOK, responseH1.StatusCode)

	// Test metrics endpoint
	req17, err := http.NewRequestWithContext(t.Context(), http.MethodGet, monitoringURL+metricsPath, http.NoBody)
	require.NoError(t, err)
	responseM1, err := testclient.New(t).Do(req17)
	require.NoError(t, err)

	defer func() { assert.NoError(t, responseM1.Body.Close()) }()

	assert.Equal(t, http.StatusOK, responseM1.StatusCode)

	// Test info endpoint
	req18, err := http.NewRequestWithContext(t.Context(), http.MethodGet, monitoringURL+info, http.NoBody)
	require.NoError(t, err)
	responseI, err := testclient.New(t).Do(req18)
	require.NoError(t, err)

	defer func() { assert.NoError(t, responseI.Body.Close()) }()

	assert.Equal(t, http.StatusOK, responseI.StatusCode)
}

func Test_Starting_RelayProxy_UnixSocket_OFREP_API(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)
	// Create a temporary directory for the socket
	tempDir := shortSocketDir(t)

	socketPath := filepath.Join(tempDir, "goff-test-ofrep.sock")

	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeUnixSocket,
			UnixSocketPath:           socketPath,
			Version:                  "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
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
			Port:                     0,
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		keys: relaymock.Keys{
			Admin:      nil,
			Evaluation: []string{fixtures.PlaceholderTest},
		},
	}
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	if err != nil {
		log.Slog.LogAttrs(
			context.Background(),
			slog.LevelError,
			impossibleToInitializePrometheus,
			slogkit.Err(err),
		)
	}

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }()

	prometheusNotifier := metric.NewPrometheusNotifier(metricsV2)
	flagsetManager := newDefaultFlags(t, []notifier.Notifier{
		prometheusNotifier,
	})
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog)
	go func() { s.StartWithContext(context.Background()) }()

	defer s.Stop(context.Background())

	// Wait for the socket to be created
	require.Eventually(t, func() bool {
		// The socket file exists as soon as the server binds, before it listens: dial it.
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), unix, socketPath)
		if dialErr != nil {
			return false
		}

		_ = conn.Close()

		return true
	}, 1*time.Second, 10*time.Millisecond, unixSocketFileWas)

	// Verify socket file exists
	_, err = os.Stat(socketPath)
	require.NoError(t, err, unixSocketFileShould)

	// Create a Unix socket HTTP client
	client := newUnixSocketHTTPClient(socketPath)

	// Test OFREP evaluate all flags endpoint
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		"http://unix/ofrep/v1/evaluate/flags",
		strings.NewReader(contextTargetingKeySomeKey))
	require.NoError(t, err)
	req.Header.Add(protocol.HeaderAuthorization, bearerTest())
	req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err := client.Do(req)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusOK, response.StatusCode)

	// Test OFREP evaluate specific flag endpoint (non-existent flag)
	req, err = http.NewRequestWithContext(t.Context(), http.MethodPost,
		"http://unix/ofrep/v1/evaluate/flags/some-key",
		strings.NewReader(contextTargetingKeySomeKey))
	require.NoError(t, err)
	req.Header.Add(protocol.HeaderAuthorization, bearerTest())
	req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err = client.Do(req)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusNotFound, response.StatusCode)

	// Test OFREP evaluate specific flag endpoint (existing flag)
	req, err = http.NewRequestWithContext(t.Context(), http.MethodPost,
		httpUnixOfrepV,
		strings.NewReader(contextTargetingKeySomeKey))
	require.NoError(t, err)
	req.Header.Add(protocol.HeaderAuthorization, bearerTest())
	req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err = client.Do(req)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	assert.Equal(t, http.StatusOK, response.StatusCode)
}

// awaitUnixSocket waits until the socket of the server accepts a connection.
func awaitUnixSocket(t *testing.T, socketPath string) {
	t.Helper()

	require.Eventually(t, func() bool {
		// The socket file exists as soon as the server binds, before it listens: dial it.
		conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), unix, socketPath)
		if dialErr != nil {
			return false
		}

		_ = conn.Close()

		return true
	}, 1*time.Second, 10*time.Millisecond, unixSocketFileWas)
}

// newSocketRequest builds the request of a case: a JSON body when there is one, and the authorization when set.
func newSocketRequest(t *testing.T, method, endpoint, body, authHeader string) *http.Request {
	t.Helper()

	var (
		req *http.Request
		err error
	)

	if body != "" {
		req, err = http.NewRequestWithContext(t.Context(), method, endpoint, strings.NewReader(body))
	} else {
		req, err = http.NewRequestWithContext(t.Context(), method, endpoint, http.NoBody)
	}

	require.NoError(t, err)

	if authHeader != "" {
		req.Header.Add(protocol.HeaderAuthorization, authHeader)
	}

	if body != "" {
		req.Header.Add(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	}

	return req
}

func TestStartingRelayProxyUnixSocketAuthentication(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	tests := []struct {
		name          string
		configAPIKeys *relaymock.Keys
		endpoint      string
		method        string
		body          string
		authHeader    string
		want          int // http status code
	}{
		{
			name:          "Health endpoint - served on the socket",
			configAPIKeys: nil,
			endpoint:      httpUnixHealth,
			method:        http.MethodGet,
			want:          http.StatusOK,
		},
		{
			name:          "Evaluation endpoint - with valid key",
			configAPIKeys: &relaymock.Keys{Evaluation: []string{"test-key"}},
			endpoint:      httpUnixOfrepV,
			method:        http.MethodPost,
			body:          contextTargetingKeySomeKeyCompact,
			authHeader:    "Bearer " + testsecret.Decode("dGVzdC1rZXk="),
			want:          http.StatusOK,
		},
		{
			name:          "Evaluation endpoint - without key (should fail)",
			configAPIKeys: &relaymock.Keys{Evaluation: []string{"test-key"}},
			endpoint:      httpUnixOfrepV,
			method:        http.MethodPost,
			body:          contextTargetingKeySomeKeyCompact,
			authHeader:    "",
			want:          http.StatusUnauthorized,
		},
		{
			name:          "Admin endpoint - with valid admin key",
			configAPIKeys: &relaymock.Keys{Admin: []string{adminKey}},
			endpoint:      "http://ops/admin/v1/retriever/refresh",
			method:        http.MethodPost,
			authHeader:    bearerAdminKey,
			want:          http.StatusOK,
		},
		{
			name:          "Admin endpoint - without admin key (should fail)",
			configAPIKeys: &relaymock.Keys{Admin: []string{adminKey}},
			endpoint:      "http://ops/admin/v1/retriever/refresh",
			method:        http.MethodPost,
			authHeader:    "",
			want:          http.StatusUnauthorized,
		},
		{
			name:          "Admin validate endpoint - with valid admin key",
			configAPIKeys: &relaymock.Keys{Admin: []string{adminKey}},
			endpoint:      opsValidateURL,
			method:        http.MethodPost,
			body:          `{"my-flag":{"variations":{"a":true,"b":false},"defaultRule":{"variation":"a"}}}`,
			authHeader:    bearerAdminKey,
			want:          http.StatusOK,
		},
		{
			name:          "Admin validate endpoint - a flag name written twice is invalid",
			configAPIKeys: &relaymock.Keys{Admin: []string{adminKey}},
			endpoint:      opsValidateURL,
			method:        http.MethodPost,
			body: `{"my-flag":{"variations":{"a":true,"b":false},"defaultRule":{"variation":"a"}},` +
				`"my-flag":{"variations":{"a":true,"b":false},"defaultRule":{"variation":"b"}}}`,
			authHeader: bearerAdminKey,
			want:       http.StatusUnprocessableEntity,
		},
		{
			name:          "Admin validate endpoint - without admin key (should fail)",
			configAPIKeys: &relaymock.Keys{Admin: []string{adminKey}},
			endpoint:      opsValidateURL,
			method:        http.MethodPost,
			body:          `{"my-flag":{"variations":{"a":true,"b":false},"defaultRule":{"variation":"a"}}}`,
			authHeader:    "",
			want:          http.StatusUnauthorized,
		},
	}

	// Short path: t.TempDir() embeds the test name and would push a unix socket path over the OS limit.
	tempDir := shortSocketDir(t)

	for index, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create a temporary directory for the socket

			socketPath := filepath.Join(tempDir, fmt.Sprintf("goff-test-%d.sock", index))

			proxyConf := &testConf{
				settings: api.Settings{
					Mode:                     api.ServerModeUnixSocket,
					UnixSocketPath:           socketPath,
					Version:                  "",
					Host:                     "",
					MonitoringHost:           nil,
					UnixSocketMode:           nil,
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
					Port:                     0,
					MonitoringPort:           0,
					EnableH2C:                false,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableVersionHeader:     false,
					DisableSemaphoreMetadata: false,
				},
			}
			opsOption, opsURL := withOps(t, proxyConf)

			if tt.configAPIKeys != nil {
				proxyConf.keys = *tt.configAPIKeys
			}

			log := newTestLogger(t)

			metricsV2, err := metric.NewMetrics()
			require.NoError(t, err)

			wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			defer func() { _ = wsService.Close(context.Background()) }()

			flagsetManager := newDefaultFlags(t, nil)
			proxyConf.flags = flagsetManager

			services := service.Services{
				WebsocketService: wsService,
				Metrics:          metricsV2,
			}

			s := newTestServer(t, proxyConf, &services, log.Slog, opsOption)
			go func() { s.StartWithContext(context.Background()) }()

			defer s.Stop(context.Background())

			// Wait for the socket to be created
			awaitUnixSocket(t, socketPath)

			// the admin API is served by the ops listener (TCP), the rest by the socket
			client := newUnixSocketHTTPClient(socketPath)
			endpoint := tt.endpoint

			if strings.HasPrefix(endpoint, "http://ops") {
				waitForServer(t, opsURL)

				client = testclient.New(t)
				endpoint = opsURL + strings.TrimPrefix(endpoint, "http://ops")
			}

			// Create and execute request
			req := newSocketRequest(t, tt.method, endpoint, tt.body, tt.authHeader)

			response, err := client.Do(req)
			require.NoError(t, err)

			defer func() { _ = response.Body.Close() }()

			assert.Equal(t, tt.want, response.StatusCode)
		})
	}
}

func TestStartingRelayProxyUnixSocketVersionHeader(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	tests := []struct {
		name                 string
		disableVersionHeader bool
		wantVersionHeader    bool
	}{
		{
			name:                 "Version header enabled by default",
			disableVersionHeader: false,
			wantVersionHeader:    true,
		},
		{
			name:                 "Version header disabled",
			disableVersionHeader: true,
			wantVersionHeader:    false,
		},
	}

	// Short path: t.TempDir() embeds the test name and would push a unix socket path over the OS limit.
	tempDir := shortSocketDir(t)

	for index, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Create a temporary directory for the socket

			socketPath := filepath.Join(tempDir, fmt.Sprintf("goff-test-version-%d.sock", index))

			proxyConf := &testConf{
				settings: api.Settings{
					Mode:                     api.ServerModeUnixSocket,
					UnixSocketPath:           socketPath,
					DisableVersionHeader:     tt.disableVersionHeader,
					Version:                  "test-version-1.0.0",
					Host:                     "",
					MonitoringHost:           nil,
					UnixSocketMode:           nil,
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
					Port:                     0,
					MonitoringPort:           0,
					EnableH2C:                false,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableSemaphoreMetadata: false,
				},
			}

			log := newTestLogger(t)

			metricsV2, err := metric.NewMetrics()
			require.NoError(t, err)

			wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			defer func() { _ = wsService.Close(context.Background()) }()

			flagsetManager := newDefaultFlags(t, nil)
			proxyConf.flags = flagsetManager

			services := service.Services{
				WebsocketService: wsService,
				Metrics:          metricsV2,
			}

			s := newTestServer(t, proxyConf, &services, log.Slog)
			go func() { s.StartWithContext(context.Background()) }()

			defer s.Stop(context.Background())

			// Wait for the socket to be created
			require.Eventually(t, func() bool {
				// The socket file exists as soon as the server binds, before it listens: dial it.
				conn, dialErr := (&net.Dialer{}).DialContext(t.Context(), unix, socketPath)
				if dialErr != nil {
					return false
				}

				_ = conn.Close()

				return true
			}, 1*time.Second, 10*time.Millisecond, unixSocketFileWas)

			// Create a Unix socket HTTP client
			client := newUnixSocketHTTPClient(socketPath)

			req19, err := http.NewRequestWithContext(
				t.Context(),
				http.MethodGet,
				"http://unix"+v1FlagChange,
				http.NoBody,
			)
			require.NoError(t, err)
			response, err := client.Do(req19)
			require.NoError(t, err)

			defer func() { _ = response.Body.Close() }()

			assert.Equal(t, http.StatusOK, response.StatusCode)

			if tt.wantVersionHeader {
				assert.Equal(t, "test-version-1.0.0", response.Header.Get(xGofeatureflagVersion))
			} else {
				assert.Empty(t, response.Header.Get(xGofeatureflagVersion))
			}
		})
	}
}

func Test_NativeHistograms_Enabled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	listener, port := testhelpers.ListenLocal(t)
	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}

	opsOption, opsURL := withOps(t, proxyConf)
	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	require.NoError(t, err)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	defer func() { _ = wsService.Close(context.Background()) }()

	prometheusNotifier := metric.NewPrometheusNotifier(metricsV2)

	flagsetManager := newDefaultFlags(t, []notifier.Notifier{
		prometheusNotifier,
	})
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}

	s := newTestServer(t, proxyConf, &services, log.Slog, api.WithListener(listener), opsOption)
	go func() { s.StartWithContext(ctx) }()

	defer s.Stop(ctx)

	baseURL := opsURL
	waitForServer(t, baseURL)

	// Make some requests to generate histogram data
	req20, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+healthPath, http.NoBody)
	require.NoError(t, err)
	healthResp, err := testclient.New(t).Do(req20)
	require.NoError(t, err)

	_ = healthResp.Body.Close()

	req21, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+info, http.NoBody)
	require.NoError(t, err)
	infoResp, err := testclient.New(t).Do(req21)
	require.NoError(t, err)

	_ = infoResp.Body.Close()

	// Scrape /metrics with protobuf Accept header
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+metricsPath, http.NoBody)
	require.NoError(t, err)
	req.Header.Set(
		"Accept",
		"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited",
	)

	client := testclient.New(t)
	resp, err := client.Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	// Decode delimited protobuf stream
	var histogramFamilies []*promdto.MetricFamily

	reader := bufio.NewReader(resp.Body)

	for {
		var family promdto.MetricFamily

		unmarshalFromErr := protodelim.UnmarshalFrom(reader, &family)
		if errors.Is(unmarshalFromErr, io.EOF) {
			break
		}

		require.NoError(t, unmarshalFromErr)

		// Only check histogram metric families from our subsystem
		if family.GetType() == promdto.MetricType_HISTOGRAM {
			if strings.HasPrefix(family.GetName(), "semaphore_") {
				histogramFamilies = append(histogramFamilies, &family)
			}
		}
	}

	// Assert we found at least one histogram metric family
	require.NotEmpty(t, histogramFamilies)

	// Check each histogram has both classic buckets and native histogram fields
	for _, family := range histogramFamilies {
		for _, metricEntry := range family.GetMetric() {
			hist := metricEntry.GetHistogram()
			if hist == nil {
				continue
			}

			// Assert classic histogram buckets are still present
			assert.NotEmpty(t, hist.GetBucket())

			// Assert native histogram data is present
			// Check for native histogram fields: PositiveSpan, NegativeSpan, or Schema
			hasNativeData := len(hist.GetPositiveSpan()) > 0 ||
				len(hist.GetNegativeSpan()) > 0 ||
				hist.Schema != nil
			assert.True(t, hasNativeData)
		}
	}
}

func Test_PortFreedAfterShutdown(t *testing.T) {
	t.Parallel()

	// The server serves on a listener that stays bound from the start: the server closing it is what frees the port.
	listener, port := testhelpers.ListenLocal(t)

	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}

	testLogger := newTestLogger(t)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	flagsetManager := newDefaultFlags(t, nil)
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: wsService,
	}

	opsOption, opsURL := withOps(t, proxyConf)
	srv := newTestServer(t, proxyConf, &services, testLogger.Slog, api.WithListener(listener), opsOption)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		srv.StartWithContext(ctx)
		close(done)
	}()

	// Wait for the server to be ready.
	require.Eventually(t, func() bool {
		req22, getErr := http.NewRequestWithContext(
			t.Context(),
			http.MethodGet,
			opsURL+healthPath,
			http.NoBody,
		)
		require.NoError(t, getErr)

		resp, getErr := testclient.New(t).Do(req22)
		if getErr != nil {
			return false
		}

		_ = resp.Body.Close()

		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 50*time.Millisecond)

	// Cancel the context to simulate Ctrl+C.
	cancel()

	_ = wsService.Close(context.Background())

	// Wait for StartWithContext to return.
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.Fail(t, "server did not stop within 10 seconds")
	}

	// Verify the port is free by binding to it again.
	ln2, err := (&net.ListenConfig{}).Listen(t.Context(), protocol.NetworkTCP, fmt.Sprintf("127.0.0.1:%d", port))
	require.NoError(t, err, "port %d should be free after shutdown", port)

	_ = ln2.Close()
}

func Test_StopBeforeStart(t *testing.T) {
	t.Parallel()

	// The server is given a listener that stays bound: closing it and binding the port again later would let
	// another test take the port in between, and the server closes it when it is stopped before it started.
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), protocol.NetworkTCP, "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	tcpAddr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	port := tcpAddr.Port

	proxyConf := &testConf{
		settings: api.Settings{
			Mode:                     api.ServerModeHTTP,
			Port:                     port,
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
			MonitoringPort:           0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
	}

	testLogger := newTestLogger(t)
	flagsetManager := newDefaultFlags(t, nil)
	proxyConf.flags = flagsetManager

	services := service.Services{
		WebsocketService: stream.NewWebsocketBroker(stream.WithFlagDetails(true)),
	}
	srv := newTestServer(t, proxyConf, &services, testLogger.Slog, api.WithListener(listener))

	// StartWithContext has not run, so Stop cannot see the servers drain and must give up
	// when its context is done instead of blocking forever.
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelStop()

	stopReturned := make(chan struct{})

	go func() {
		srv.Stop(stopCtx)
		close(stopReturned)
	}()

	select {
	case <-stopReturned:
	case <-time.After(5 * time.Second):
		require.Fail(t, "Stop did not return after its context was done")
	}

	// A server stopped before it started must return immediately without serving.
	done := make(chan struct{})

	go func() {
		srv.StartWithContext(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "StartWithContext did not return for a server already stopped")
	}

	// The server never served and it closed the listener it owns: closing it again fails.
	require.ErrorIs(t, listener.Close(), net.ErrClosed, "the listener of port %d must be closed by the server", port)
}

// shortSocketDir returns a directory whose path is short enough for a unix socket (about 104 bytes at most).
func shortSocketDir(tb testing.TB) string {
	tb.Helper()

	// t.TempDir() embeds the test name: too long for a socket path.
	//nolint:usetesting // t.TempDir() embeds the test name, exceeding the ~104-byte unix socket path limit
	dir, err := os.MkdirTemp("", "sock")
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = os.RemoveAll(dir) })

	return dir
}

func bearerTest() string {
	return "Bearer " + testsecret.Decode("dGVzdA==")
}
