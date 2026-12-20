package api_test

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	accessControlAllowOrigin = "Access-Control-Allow-Origin"
	contentTypeAuthorization = "content-type,authorization"
	vary                     = "Vary"
)

// testConfig returns a minimal HTTP relay proxy configuration. startTestServer gives it its port.
func testConfig(t *testing.T) *testConf {
	t.Helper()

	return &testConf{settings: api.Settings{
		Mode:                     api.ServerModeHTTP,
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
		Port:                     0,
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}}
}

// startTestServer boots a relay proxy from conf and returns its base URL and, when withMonitoring is set, the
// URL of its dedicated monitoring server (empty otherwise). Both servers serve on loopback listeners that were
// bound before the server started and are kept open, so no other test can take the ports. conf gets its ports
// from them. The function waits for the monitoring server too, because it is started in its own goroutine and
// serves the endpoints the API server no longer has.
func startTestServer(t *testing.T, conf *testConf, withMonitoring bool) (string, string) {
	t.Helper()
	ln, port := testhelpers.ListenLocal(t)
	conf.settings.Port = port
	opts := []api.Option{api.WithListener(ln)}

	var monitoringURL string

	if withMonitoring {
		monitoringLn, monitoringPort := testhelpers.ListenLocal(t)
		conf.settings.MonitoringPort = monitoringPort

		opts = append(opts, api.WithMonitoringListener(monitoringLn))
		monitoringURL = fmt.Sprintf(httpLocalhostD, monitoringPort)
	}

	log := newTestLogger(t)

	metricsV2, err := metric.NewMetrics()
	require.NoError(t, err)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	t.Cleanup(func() { _ = wsService.Close(context.Background()) })

	flagsetManager := newDefaultFlags(t, nil)
	conf.flags = flagsetManager

	srv := newTestServer(t, conf, &service.Services{
		WebsocketService: wsService,
		Metrics:          metricsV2,
	}, log.Slog, opts...)
	go func() { srv.StartWithContext(context.Background()) }()

	t.Cleanup(func() { srv.Stop(context.Background()) })

	baseURL := fmt.Sprintf(httpLocalhostD, port)

	if withMonitoring {
		waitForServer(t, monitoringURL)
	}

	waitForServer(t, baseURL)

	return baseURL, monitoringURL
}

// doRequest performs a request with the given headers and returns the response. Callers close
// the body with t.Cleanup since every assertion here is on headers and status code.
func doRequest(t *testing.T, method, url string, headers map[string]string) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, url, http.NoBody)
	require.NoError(t, err)

	for name, value := range headers {
		req.Header.Set(name, value)
	}

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	return resp
}

// Test_CORS_SimpleRequest pins the behaviour of the default echo CORS middleware on the API
// server: any origin is allowed and no CORS header leaks on a request without an Origin.
func Test_CORS_SimpleRequest(t *testing.T) {
	t.Parallel()

	baseURL, _ := startTestServer(t, testConfig(t), false)

	tests := []struct {
		name            string
		endpoint        string
		wantAllowOrigin string
		wantStatus      int
	}{
		{name: "evaluation endpoint", endpoint: v1FlagChange, wantStatus: http.StatusOK, wantAllowOrigin: "*"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			t.Run("with Origin header", func(t *testing.T) {
				t.Parallel()

				resp := doRequest(t, http.MethodGet, baseURL+tt.endpoint, map[string]string{
					protocol.HeaderOrigin: httpsExampleCom,
				})
				t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
				assert.Equal(t, tt.wantStatus, resp.StatusCode)
				assert.Equal(t, tt.wantAllowOrigin, resp.Header.Get(accessControlAllowOrigin))
				assert.Contains(t, strings.Join(resp.Header.Values(vary), ", "), protocol.HeaderOrigin)
				assert.Empty(t, resp.Header.Get("Access-Control-Allow-Credentials"))
				assert.Equal(t, "ETag, Retry-After", resp.Header.Get("Access-Control-Expose-Headers"))
			})

			t.Run("without Origin header", func(t *testing.T) {
				t.Parallel()

				resp := doRequest(t, http.MethodGet, baseURL+tt.endpoint, nil)
				t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
				assert.Equal(t, tt.wantStatus, resp.StatusCode)
				assert.Empty(t, resp.Header.Get(accessControlAllowOrigin))
			})
		})
	}
}

// Test_CORS_Preflight checks that a browser preflight is answered by the CORS middleware
// before the authentication middleware runs, otherwise no browser could ever call an
// authenticated endpoint of the relay proxy.
func Test_CORS_Preflight(t *testing.T) {
	t.Parallel()

	conf := testConfig(t)
	conf.keys = relaymock.Keys{Evaluation: []string{"my-key"}}
	baseURL, _ := startTestServer(t, conf, false)

	endpoints := []string{
		v1FlagChange,
		v1Allflags,
		"/v1/feature/my-flag/eval",
		fixtures.OFREPEvaluateFlagsPath,
	}

	for _, endpoint := range endpoints {
		t.Run(endpoint, func(t *testing.T) {
			t.Parallel()

			resp := doRequest(t, http.MethodOptions, baseURL+endpoint, map[string]string{
				protocol.HeaderOrigin:       httpsExampleCom,
				accessControlRequestMethod:  http.MethodPost,
				accessControlRequestHeaders: contentTypeAuthorization,
			})
			t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
			assert.Equal(t, http.StatusNoContent, resp.StatusCode)
			assert.Equal(t, "*", resp.Header.Get(accessControlAllowOrigin))
			assert.Contains(t, resp.Header.Get("Access-Control-Allow-Methods"), http.MethodPost)
			assert.Equal(t,
				contentTypeAuthorization,
				resp.Header.Get("Access-Control-Allow-Headers"))
			// MaxAge is not configured, so browsers are never told to cache the preflight.
			assert.Empty(t, resp.Header.Get("Access-Control-Max-Age"))
		})
	}
}

// Test_CORS_MonitoringPort checks that the monitoring server has no CORS layer: a page of another origin gets no
// grant, and no Vary: Origin is added.
func Test_CORS_MonitoringPort(t *testing.T) {
	t.Parallel()

	conf := testConfig(t)
	_, monitoringURL := startTestServer(t, conf, true)

	resp := doRequest(t, http.MethodGet, monitoringURL+healthPath, map[string]string{
		protocol.HeaderOrigin: httpsExampleCom,
	})
	t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, resp.Header.Get(accessControlAllowOrigin))
	assert.NotContains(t, resp.Header.Values(vary), protocol.HeaderOrigin)
}

func TestPprofEndpointsStarts(t *testing.T) {
	t.Parallel()

	type test struct {
		name                string
		dedicatedMonitoring bool
		// checkAPIPort asks the API listener instead of the monitoring one.
		checkAPIPort       bool
		EnablePprof        bool
		expectedStatusCode int
	}

	tests := []test{
		{
			name:               "pprof is not served by a relay with one listener",
			EnablePprof:        true,
			expectedStatusCode: http.StatusNotFound,
		},
		{
			name:                "pprof is served by the ops listener",
			EnablePprof:         true,
			dedicatedMonitoring: true,
			expectedStatusCode:  http.StatusOK,
		},
		{
			name:                "pprof is not served by the api listener when the ops listener serves it",
			EnablePprof:         true,
			dedicatedMonitoring: true,
			checkAPIPort:        true,
			expectedStatusCode:  http.StatusNotFound,
		},
		{
			name:                "pprof is off by default on the ops listener",
			dedicatedMonitoring: true,
			expectedStatusCode:  http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger := slog.New(slog.DiscardHandler)
			ln, port := testhelpers.ListenLocal(t)
			opts := []api.Option{api.WithListener(ln)}
			monitoringPort := 0

			if tt.dedicatedMonitoring {
				var monitoringLn net.Listener

				monitoringLn, monitoringPort = testhelpers.ListenLocal(t)
				opts = append(opts, api.WithMonitoringListener(monitoringLn))
			}

			cfg := &testConf{
				settings: api.Settings{
					Mode: api.ServerModeHTTP, Port: port, MonitoringPort: monitoringPort, Pprof: tt.EnablePprof,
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
					ExposeLegacyMetrics:      false,
					DisableVersionHeader:     false,
					DisableSemaphoreMetadata: false,
				},
			}

			flagsetManager := newDefaultFlags(t, []notifier.Notifier{})
			cfg.flags = flagsetManager
			apiServer := newTestServer(t, cfg, &service.Services{
				WebsocketService: stream.NewWebsocketBroker(stream.WithFlagDetails(true)),
				Metrics:          &metric.Metrics{},
			}, logger, opts...)

			portToCheck := port
			if tt.dedicatedMonitoring && !tt.checkAPIPort {
				portToCheck = monitoringPort
			}

			go apiServer.StartWithContext(context.Background())
			defer apiServer.Stop(context.Background())

			waitForServer(t, fmt.Sprintf(httpLocalhostD, portToCheck))
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("http://localhost:%d/debug/pprof/heap", portToCheck), http.NoBody)
			require.NoError(t, err)
			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			defer func() { _ = resp.Body.Close() }()

			require.Equal(t, tt.expectedStatusCode, resp.StatusCode)
		})
	}
}

// Test_VersionHeader_On_MonitoringServer checks that the version header middleware is attached
// to the monitoring server when it runs on a dedicated port, and that it honours
// disableVersionHeader on both servers.
func Test_VersionHeader_On_MonitoringServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                 string
		expectedVersion      string
		disableVersionHeader bool
	}{
		{
			name:                 "version header enabled",
			disableVersionHeader: false,
			expectedVersion:      "1.2.3",
		},
		{
			name:                 "version header disabled",
			disableVersionHeader: true,
			expectedVersion:      "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Version = "1.2.3"
			conf.settings.DisableVersionHeader = tt.disableVersionHeader
			baseURL, monitoringURL := startTestServer(t, conf, true)

			monitoringResp := doRequest(t, http.MethodGet, monitoringURL+healthPath, nil)
			t.Cleanup(func() { require.NoError(t, monitoringResp.Body.Close()) })
			assert.Equal(t, http.StatusOK, monitoringResp.StatusCode)
			assert.Equal(t,
				tt.expectedVersion,
				monitoringResp.Header.Get(xGofeatureflagVersion),
				"monitoring server")

			apiResp := doRequest(t, http.MethodGet, baseURL+v1FlagChange, nil)
			t.Cleanup(func() { require.NoError(t, apiResp.Body.Close()) })
			assert.Equal(t, http.StatusOK, apiResp.StatusCode)
			assert.Equal(t,
				tt.expectedVersion,
				apiResp.Header.Get(xGofeatureflagVersion),
				"api server")
		})
	}
}

// The API listener and the ops listener bind the addresses of their own settings: another host for the ops listener
// is its own address, and it is not the one of the API.
const apiAddress = "127.0.0.1:1031"

func TestListenersBindTheirOwnAddresses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		monitoringHost *string
		wantAPI        string
		wantOps        string
	}{
		{
			name:    "no host for the ops listener: the host of the api",
			wantAPI: apiAddress,
			wantOps: "127.0.0.1:1032",
		},
		{
			name: "another host for the ops listener", monitoringHost: new("127.0.0.2"),
			wantAPI: apiAddress, wantOps: "127.0.0.2:1032",
		},
		{
			name:           "every interface for the ops listener",
			monitoringHost: new(""),
			wantAPI:        apiAddress,
			wantOps:        ":1032",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu        sync.Mutex
				addresses []string
			)

			bound := make(chan struct{}, 2)

			listen := func(ctx context.Context, network, address string) (net.Listener, error) {
				mu.Lock()

				addresses = append(addresses, address)
				mu.Unlock()

				bound <- struct{}{}

				return (&net.ListenConfig{}).Listen(ctx, network, "127.0.0.1:0")
			}

			conf := testConfig(t)
			conf.settings.Host, conf.settings.Port = "127.0.0.1", 1031
			conf.settings.MonitoringPort, conf.settings.MonitoringHost = 1032, tt.monitoringHost

			srv := newTestServer(t, conf, &service.Services{
				WebsocketService: stream.NewWebsocketBroker(stream.WithFlagDetails(true)), Metrics: &metric.Metrics{},
			}, slog.New(slog.DiscardHandler), api.WithListenFunc(listen))

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})

			go func() {
				srv.StartWithContext(ctx)
				close(done)
			}()

			for range 2 {
				select {
				case <-bound:
				case <-time.After(10 * time.Second):
					require.FailNow(t, "a listener was not bound")
				}
			}

			cancel()
			<-done

			mu.Lock()
			defer mu.Unlock()

			assert.ElementsMatch(t, []string{tt.wantAPI, tt.wantOps}, addresses)
		})
	}
}

const (
	flagTenantA = "flag-tenant-a"
)

func TestDeprecatedAliasHeaders(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)

	listener, port := testhelpers.ListenLocal(t)
	cfg := &testConf{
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

	flagsetManager := newDefaultFlags(t, []notifier.Notifier{})
	cfg.flags = flagsetManager

	sseService := stream.NewSSEBroker()
	defer func() { _ = sseService.Close(context.Background()) }()

	apiServer := newTestServer(t, cfg, &service.Services{
		WebsocketService: stream.NewWebsocketBroker(stream.WithFlagDetails(true)),
		SSEService:       sseService,
		Metrics:          &metric.Metrics{},
	}, logger, api.WithListener(listener))

	go apiServer.StartWithContext(context.Background())
	defer apiServer.Stop(context.Background())

	waitForServer(t, fmt.Sprintf(httpLocalhostD, cfg.settings.Port))

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("http://localhost:%d/ws/v1/flag/change", cfg.settings.Port), http.NoBody)
	require.NoError(t, err)
	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { assert.NoError(t, resp.Body.Close()) }()

	assert.Equal(t, "true", resp.Header.Get("Deprecation"))
	assert.Equal(t, `</stream/v1/ws/flag/change>; rel="successor-version"`, resp.Header.Get("Link"))
}

// writeFlagFile writes a flag file containing a single flag, value is used to make
// every write a flag change.
func writeFlagFile(t *testing.T, path, flagName, value string) {
	t.Helper()

	content := fmt.Sprintf(`%s:
  variations:
    enabled: %q
    disabled: "disabled"
  defaultRule:
    variation: enabled
`, flagName, value)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

// readWSFrames reads the text frames of the connection in the background.
// The channel is closed when the connection is closed.
func readWSFrames(conn *websocket.Conn) <-chan string {
	frames := make(chan string, 16)
	go func() {
		defer close(frames)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}

			frames <- string(msg)
		}
	}()

	return frames
}

// changeFlagUntilFrame changes the flag file until a frame is received, and returns it.
// Retrying (instead of sleeping one polling interval) covers a change that is picked up
// before the websocket connection is registered.
func changeFlagUntilFrame(t *testing.T, path, flagName string, frames <-chan string) string {
	t.Helper()

	deadline := time.After(20 * time.Second)

	for {
		writeFlagFile(t, path, flagName, fmt.Sprintf("value-%d", time.Now().UnixNano()))

		select {
		case frame, ok := <-frames:
			require.True(t, ok, "websocket connection closed before receiving a frame")

			return frame
		case <-deadline:
			require.Failf(t, "no websocket frame received", "after changing %s", flagName)
		case <-time.After(3 * time.Second):
		}
	}
}

// wsNotifier forwards the changes of a flag set to the websocket service, as the relay does for each flag set.
type wsNotifier struct {
	service stream.WebsocketService
	flagset string
}

func (n wsNotifier) Notify(_ context.Context, diff notifier.DiffCache) error {
	n.service.BroadcastFlagChanges(n.flagset, diff)

	return nil
}

func TestWebsocketFlagChangeWithFlagsets(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	tenantAFile := filepath.Join(dir, "tenant-a.yaml")
	tenantBFile := filepath.Join(dir, "tenant-b.yaml")

	writeFlagFile(t, tenantAFile, flagTenantA, "initial")
	writeFlagFile(t, tenantBFile, flagTenantB(), "initial")

	logger := slog.New(slog.DiscardHandler)
	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	t.Cleanup(func() { _ = wsService.Close(context.Background()) })

	flagset := func(name, apiKey, path string) relaymock.Named {
		cfg := relaymock.FileConfig(path)
		cfg.PollingInterval = 200 * time.Millisecond
		cfg.Notifiers = []notifier.Notifier{wsNotifier{service: wsService, flagset: name}}

		return relaymock.Named{Name: name, APIKeys: []string{apiKey}, Config: cfg}
	}
	listener, port := testhelpers.ListenLocal(t)
	cfg := &testConf{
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
			Evaluation: []string{"tenant-A-api-key", "tenant-B-api-key"},
			Admin:      []string{testsecret.Decode("YWRtaW4tYXBpLWtleQ==")},
		},
		flags: relaymock.NewNamed(t,
			flagset("tenant-a", "tenant-A-api-key", tenantAFile),
			flagset("tenant-b", "tenant-B-api-key", tenantBFile),
		),
	}

	apiServer := newTestServer(t, cfg, &service.Services{
		WebsocketService: wsService,
		Metrics:          &metric.Metrics{},
	}, logger, api.WithListener(listener))
	go apiServer.StartWithContext(context.Background())

	t.Cleanup(func() { apiServer.Stop(context.Background()) })
	waitForServer(t, fmt.Sprintf(httpLocalhostD, cfg.settings.Port))
	wsURL := fmt.Sprintf("ws://localhost:%d", cfg.settings.Port)

	endpoints := []struct {
		name string
		path string
	}{
		{name: "stream endpoint", path: streamV1Ws},
		{name: "legacy alias", path: fixtures.WebsocketFlagChangePath},
	}

	for _, tt := range endpoints {
		t.Run(tt.name+": changes are only sent to the clients of the flagset", func(t *testing.T) {
			t.Parallel()

			dial := func(apiKey string) <-chan string {
				conn, resp, dialErr := websocket.DefaultDialer.Dial(wsURL+tt.path+apiKeyQuery()+apiKey, nil)
				require.NoError(t, dialErr)

				_ = resp.Body.Close()

				t.Cleanup(func() { _ = conn.Close() })

				return readWSFrames(conn)
			}
			tenantAFrames := dial("tenant-A-api-key")
			tenantBFrames := dial("tenant-B-api-key")

			// The tenant-b client receives the change of its flagset.
			frame := changeFlagUntilFrame(t, tenantBFile, flagTenantB(), tenantBFrames)
			assert.Contains(t, frame, flagTenantB())
			assert.NotContains(t, frame, flagTenantA)

			// The tenant-b change has been broadcast: if it had been sent to the tenant-a
			// client, it would be the first frame read here, before the tenant-a change.
			frame = changeFlagUntilFrame(t, tenantAFile, flagTenantA, tenantAFrames)
			assert.Contains(t, frame, flagTenantA)
			assert.NotContains(t, frame, flagTenantB())
		})
	}

	rejected := []struct {
		name   string
		apiKey string
		want   int
	}{
		{
			name:   "admin key (no key of a client route)",
			apiKey: testsecret.Decode("YWRtaW4tYXBpLWtleQ=="),
			want:   http.StatusUnauthorized,
		},
		{name: "unknown key", apiKey: testsecret.Decode("dW5rbm93bi1hcGkta2V5"), want: http.StatusUnauthorized},
	}
	for _, endpoint := range endpoints {
		for _, tt := range rejected {
			t.Run(endpoint.name+": "+tt.name+" is rejected before the upgrade", func(t *testing.T) {
				t.Parallel()

				ws, resp, dialErr := websocket.DefaultDialer.Dial(wsURL+endpoint.path+apiKeyQuery()+tt.apiKey, nil)
				if ws != nil {
					_ = ws.Close()
				}

				require.ErrorIs(t, dialErr, websocket.ErrBadHandshake)

				defer func() { _ = resp.Body.Close() }()

				assert.Equal(t, tt.want, resp.StatusCode)
			})
		}
	}
}

// TestSource_RoutesAreRecorded checks that every route of a listener is registered through the one method that
// records it: nothing else of the package reads the mux of a route set or creates a mux. A route added any other way
// would escape the guard of the listener split (TestServer_ListenerRoutes).
func TestSource_RoutesAreRecorded(t *testing.T) {
	t.Parallel()

	// the functions that may touch the mux: the constructor and the methods of the route set that wrap it.
	allowed := map[string]bool{"newRouteSet": true, "Handle": true, "ServeHTTP": true}

	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	var found []string

	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}

		src, readErr := os.ReadFile(name)
		require.NoError(t, readErr)

		fset := token.NewFileSet()
		file, parseErr := parser.ParseFile(fset, name, src, 0)
		require.NoError(t, parseErr)

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || allowed[fn.Name.Name] {
				continue
			}

			ast.Inspect(fn.Body, func(n ast.Node) bool {
				sel, isSel := n.(*ast.SelectorExpr)
				if !isSel {
					return true
				}

				if sel.Sel.Name == "mux" || sel.Sel.Name == "NewServeMux" {
					found = append(found, fset.Position(sel.Pos()).String()+" "+sel.Sel.Name)
				}

				return true
			})
		}
	}

	assert.Empty(t, found, "register the route with routeSet.Handle: it records the route of the listener")
}

// initialized is the answer of the health endpoint.
func initialized() model.HealthResponse { return model.HealthResponse{Initialized: true} }

// probeService is a monitoring service that serves the probes.
type probeService struct {
	relaymock.MockMonitoringService

	// notLive makes the service answer 503 on the liveness probe, as a relay that waits for a connection does.
	notLive bool
}

// Probes says that the service serves the probes itself.
func (p *probeService) Probes() service.Probes {
	return service.Probes{Ready: p.Ready, Started: p.Started, Live: p.live}
}

func (*probeService) Ready() (int, model.ReadyResponse) {
	return http.StatusServiceUnavailable, model.ReadyResponse{
		Reason: "starting",
		State:  "",
		Ready:  false,
	}
}

func (*probeService) Started() (int, model.ReadyResponse) {
	return http.StatusOK, model.ReadyResponse{
		Ready:  true,
		State:  "",
		Reason: "",
	}
}

// live answers /livez: 503 with the reason when notLive.
func (p *probeService) live() (int, model.LiveResponse) {
	if p.notLive {
		return http.StatusServiceUnavailable, model.LiveResponse{Live: false, Reason: "waiting-for-connections"}
	}

	return http.StatusOK, model.LiveResponse{Live: true, Reason: ""}
}

// TestProbeRoutes pins that the probes are served by the ops listener, and only on a monitoring service that
// implements them, with no key.
func TestProbeRoutes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		monitor  service.Monitoring
		name     string
		path     string
		wantBody string
		wantCode int
	}{
		{
			&probeService{HealthResponse: initialized()},
			"livez with probes",
			livezPath,
			`{"live":true}`,
			http.StatusOK,
		},
		{
			&probeService{HealthResponse: initialized(), notLive: true},
			"livez while a connection is awaited",
			livezPath,
			`{"live":false,"reason":"waiting-for-connections"}`,
			http.StatusServiceUnavailable,
		},
		{
			&probeService{
				HealthResponse: initialized(),
			},
			"readyz with probes",
			readyzPath,
			`{"ready":false,"reason":"starting"}`,
			http.StatusServiceUnavailable,
		},
		{
			&probeService{HealthResponse: initialized()},
			"startupz with probes",
			startupzPath,
			`{"ready":true}`,
			http.StatusOK,
		},
		{
			&probeService{HealthResponse: initialized()},
			"health with probes",
			healthPath,
			`{"initialized":true}`,
			http.StatusOK,
		},
		{
			&relaymock.MockMonitoringService{HealthResponse: initialized()},
			"no probes, no readyz",
			readyzPath,
			"",
			http.StatusNotFound,
		},
		{
			&relaymock.MockMonitoringService{HealthResponse: initialized()},
			"no probes, no livez",
			livezPath,
			"",
			http.StatusNotFound,
		},
		{
			&relaymock.MockMonitoringService{HealthResponse: initialized()},
			"no probes, health",
			healthPath,
			`{"initialized":true}`,
			http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, err := api.New(&api.Settings{
				MonitoringPort:           1,
				Version:                  "",
				Mode:                     "",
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
				Port:                     0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}, service.APIKeys{},
				&service.Services{MonitoringService: tt.monitor}, slog.New(slog.DiscardHandler))
			require.NoError(t, err)

			rec := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil))

			body, err := io.ReadAll(rec.Body)
			require.NoError(t, err)
			assert.Equal(t, tt.wantCode, rec.Code)

			if tt.wantBody != "" {
				assert.JSONEq(t, tt.wantBody, string(body))
			}
		})
	}
}

const (
	getHealthRoute = "GET /health"
)

// panicMonitoring is a monitoring service whose health endpoint panics.
type panicMonitoring struct{ service.NoProbes }

func (panicMonitoring) Health() model.HealthResponse { panic("boom") }

func (panicMonitoring) Info() (model.InfoResponse, error) { return model.InfoResponse{}, nil }

// okMonitoring is a monitoring service that answers.
type okMonitoring struct{ service.NoProbes }

func (okMonitoring) Health() model.HealthResponse { return model.HealthResponse{Initialized: true} }

func (okMonitoring) Info() (model.InfoResponse, error) { return model.InfoResponse{}, nil }

// Test_AccessLog checks what a request leaves in the logs: the access record shows the request as the client sent it
// (an unclean path included: cleanpath serves the cleaned one, inside the access log) with the status that was
// answered, and a panicking handler leaves the recovery record at the error level next to the access record of its
// 500 (the recovery is inside the access log). The lines the middleware write while the request is served (the
// recovery, the dump of the body) carry the request ID like the access record.
func Test_AccessLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		monitoring  service.Monitoring
		wantRecords map[string]slog.Level
		name        string
		target      string
		wantRequest string
		wantStatus  int
	}{
		{
			name: "clean path", monitoring: okMonitoring{}, target: healthPath, wantRequest: getHealthRoute,
			wantStatus: http.StatusOK, wantRecords: map[string]slog.Level{fixtures.LogMessageSuccess: slog.LevelDebug},
		},
		{
			name: "double slash", monitoring: okMonitoring{}, target: doubledSlashHealth,
			wantRequest: "GET " + doubledSlashHealth,
			wantStatus:  http.StatusOK, wantRecords: map[string]slog.Level{fixtures.LogMessageSuccess: slog.LevelDebug},
		},
		{
			name: "dot segments", monitoring: okMonitoring{}, target: "/a/../health?x=1",
			wantRequest: "GET /a/../health?x=1", wantStatus: http.StatusOK,
			wantRecords: map[string]slog.Level{fixtures.LogMessageSuccess: slog.LevelDebug},
		},
		{
			name: "panic", monitoring: panicMonitoring{}, target: healthPath, wantRequest: getHealthRoute,
			wantStatus: http.StatusInternalServerError,
			wantRecords: map[string]slog.Level{
				panicRecoveredMessage: slog.LevelError,
				serverError:           slog.LevelError,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			// /health is not logged at the default level: the debug level logs everything.
			conf.settings.Debug = true
			// the health endpoint is served by the ops listener: the handler is built, nothing listens.
			conf.settings.MonitoringPort = 1
			srv := newTestServer(t, conf, &service.Services{MonitoringService: tt.monitoring}, logger)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath, nil)
			req.URL.Path = strings.SplitN(tt.target, "?", 2)[0]
			req.RequestURI = tt.target
			req.Header.Set("X-Request-ID", "req-1")

			rec := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(rec, req)
			require.Equal(t, tt.wantStatus, rec.Code)

			got := map[string]slog.Level{}

			for _, entry := range logs.All() {
				fields := entry.ContextMap()
				// every line of the request, the ones of the handlers and middleware as well as the access
				// record, carries the request ID: the request logger is in the context of the request.
				assert.Equal(t, "req-1", fields["request_id"], entry.Message)

				got[entry.Message] = entry.Level
				if entry.Message == panicRecoveredMessage {
					continue
				}

				assert.Equal(t, tt.wantRequest, fields["request"])
				assert.Equal(t, int64(tt.wantStatus), fields["status"])
			}

			assert.Equal(t, tt.wantRecords, got)
		})
	}
}

const (
	// bulkPath is the OFREP bulk evaluation route, which reads the body of its request.
	bulkPath = "/ofrep/v1/evaluate/flags"
	// plantedMarker is a recognisable value of an evaluation context: it must never reach a log line.
	plantedMarker = "planted-marker-8f3a"
)

// No evaluation context, whatever the log level: a request that carries a planted marker in its evaluation context and
// its targeting key leaves no log line that holds it. Every route answers the request with success, so the marker went
// through the real handler of the route.
func TestServer_LogsNoEvaluationContext(t *testing.T) {
	t.Parallel()

	ofrepBody := `{"context":{"targetingKey":"` + plantedMarker + `","email":"` + plantedMarker + `"}}`
	v1Body := `{"evaluationContext":{"key":"` + plantedMarker + `","custom":{"email":"` + plantedMarker + `"}},` +
		`"defaultValue":false}`
	collectorBody := `{"meta":{"app":"` + plantedMarker + `"},"events":[{"kind":"feature","contextKind":"user",` +
		`"userKey":"` + plantedMarker + `","creationDate":1,"key":"test-flag","variation":"True","value":true,` +
		`"default":false}]}`

	tests := []struct {
		name string
		path string
		body string
	}{
		{name: "bulk evaluation", path: bulkPath, body: ofrepBody},
		{name: "single flag of OFREP", path: ofrepEvaluateTestFlag, body: ofrepBody},
		{name: "all flags", path: v1Allflags, body: v1Body},
		{name: "single evaluation", path: v1FeatureTest, body: v1Body},
		{name: "data collector", path: v1DataCollector, body: collectorBody},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			conf.keys = relaymock.Keys{Admin: []string{adminKey}}
			srv := newTestServer(t, conf, &service.Services{Metrics: &metric.Metrics{}}, logger)

			t.Cleanup(conf.flags.Close)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Api-Key", adminKey)

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.NotEmpty(t, logs.All(), "the request is logged")

			for _, entry := range logs.All() {
				assert.NotContains(t, entry.Message, plantedMarker)
				assert.NotContains(t, fmt.Sprint(entry.ContextMap()), plantedMarker)
			}
		})
	}
}

func apiKeyQuery() string {
	return testsecret.Decode("P2FwaUtleT0=")
}

func flagTenantB() string {
	return "flag-tenant-b"
}
