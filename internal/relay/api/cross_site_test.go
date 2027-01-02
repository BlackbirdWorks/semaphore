package api_test

import (
	"log/slog"
	"maps"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	secFetchSite   = "Sec-Fetch-Site"
	crossSiteValue = "cross-site"
	pprofCmdline   = "/debug/pprof/cmdline"
	pprofSampling  = "/debug/pprof/profile?seconds=1"

	siteSameOrigin = "same-origin"
	siteNone       = "none"
	fetchMode      = "Sec-Fetch-Mode"
	fetchDest      = "Sec-Fetch-Dest"
	fetchUser      = "Sec-Fetch-User"
	fetchNavigate  = "navigate"
	fetchDocument  = "document"
)

const refusedSite = `{"message":"Cross-site requests are refused: open this address directly in the browser ` +
	`(not from a link of another site) or call it with curl"}` + "\n"

// outcome is what a page or a client gets from the ops listener: the status, nosniff and, for a refusal, its body.
type outcome struct {
	noSniff string
	refusal string
	status  int
}

func outcomeOf(resp reply) outcome {
	got := outcome{status: resp.status, noSniff: resp.header.Get(headerNoSniff)}
	if resp.status == http.StatusForbidden {
		got.refusal = resp.body
	}

	return got
}

// TestOpsListener_RefusesCrossSiteRequests: a browser marks the requests of a page of another site with
// Sec-Fetch-Site: cross-site. The ops listener refuses those for every route family and every method (a GET to the
// profiler costs CPU although the page reads nothing), and answers as before the requests that carry no such header
// (curl, Prometheus, the probes), the same-origin ones (the Swagger UI), the same-site ones and the typed addresses.
func TestOpsListener_RefusesCrossSiteRequests(t *testing.T) {
	t.Parallel()

	type route struct {
		headers map[string]string
		method  string
		path    string
		status  int
	}

	routes := map[string]route{
		"admin": {
			method: http.MethodPost, path: adminV1Retriever, headers: map[string]string{apiKeyHeader: adminKey},
			status: http.StatusOK,
		},
		metricsName:       {method: http.MethodGet, path: metricsPath, status: http.StatusOK},
		"instance info":   {method: http.MethodGet, path: info, status: http.StatusOK},
		"profiler index":  {method: http.MethodGet, path: debugPprof, status: http.StatusOK},
		"profiler sample": {method: http.MethodGet, path: pprofCmdline, status: http.StatusOK},
		"swagger page":    {method: http.MethodGet, path: swaggerIndexHTML, status: http.StatusOK},
		"probe":           {method: http.MethodGet, path: healthPath, status: http.StatusOK},
		"readiness":       {method: http.MethodGet, path: readyzPath, status: http.StatusServiceUnavailable},
	}

	refused := outcome{status: http.StatusForbidden, noSniff: nosniff, refusal: refusedSite}

	for name, target := range routes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			handler := corsServer(t, 1, nil).OpsHandler()
			unchanged := outcome{status: target.status, noSniff: nosniff}

			sites := map[string]outcome{
				"no header":    unchanged,
				siteSameOrigin: unchanged,
				"same-site":    unchanged,
				siteNone:       unchanged,
				crossSiteValue: refused,
			}

			for site, want := range sites {
				t.Run(site, func(t *testing.T) {
					t.Parallel()

					headers := map[string]string{}
					maps.Copy(headers, target.headers)

					if site != "no header" {
						headers[secFetchSite] = site
					}

					got := outcomeOf(serve(t, handler, target.method, target.path, "", headers))
					assert.Equal(t, want, got)
				})
			}

			t.Run("cross-site, whatever the method", func(t *testing.T) {
				t.Parallel()

				for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodOptions, http.MethodHead} {
					got := outcomeOf(serve(t, handler, method, target.path, "", map[string]string{
						secFetchSite: crossSiteValue, apiKeyHeader: adminKey,
					}))

					want := refused
					if method == http.MethodHead {
						want.refusal = ""
					}

					assert.Equal(t, want, got, method)
				}
			})
		})
	}

	t.Run("the profiler sample is refused before it starts", func(t *testing.T) {
		t.Parallel()

		got := outcomeOf(serve(t, corsServer(t, 1, nil).OpsHandler(), http.MethodGet, pprofSampling, "",
			map[string]string{secFetchSite: crossSiteValue}))
		assert.Equal(t, refused, got)
	})
}

// A refusal is an answer like any other: it is counted by its code and the access log has its record, and the main
// listener, which browsers are the clients of, ignores the header.
func TestOpsListener_CrossSiteRefusalIsCountedAndLoggedAndTheMainPortIgnoresIt(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.settings.MonitoringPort = 1
	conf.settings.Pprof = true
	conf.keys = relaymock.Keys{Evaluation: []string{evalKey}, Admin: []string{adminKey}}
	conf.flags = newDefaultFlags(t, nil)
	srv := newTestServer(t, conf, &service.Services{
		Metrics: metrics,
		MonitoringService: &probeService{
			HealthResponse: model.HealthResponse{Initialized: true},
		},
	}, logger)

	crossSite := map[string]string{secFetchSite: crossSiteValue}

	main := outcomeOf(serve(t, srv.Handler(), http.MethodGet, healthPath, "", crossSite))
	assert.Equal(t, outcome{status: http.StatusOK, noSniff: nosniff}, main)
	assert.Equal(t, map[string]float64{"200": 1}, requestsByCode(t, metrics.Registry))

	ops := outcomeOf(serve(t, srv.OpsHandler(), http.MethodGet, pprofCmdline, "", crossSite))
	assert.Equal(t, outcome{status: http.StatusForbidden, noSniff: nosniff, refusal: refusedSite}, ops)
	assert.Equal(t, map[string]float64{"200": 1, "403": 1}, requestsByCode(t, metrics.Registry))

	access := logs.FilterMessage("Client error").All()
	require.Len(t, access, 1, "one access record")
	assert.Equal(t, slog.LevelWarn, access[0].Level)
	assert.EqualValues(t, http.StatusForbidden, access[0].ContextMap()["status"])
	assert.Equal(t, "GET "+pprofCmdline, access[0].ContextMap()["request"])
}

// The same refused preflight is a debug line on the main listener, whose CORS policy refuses it before any key is
// checked, and stays a warning on the ops listener, where it is a cross-site attempt.
func TestServer_RefusedPreflightLogLevel(t *testing.T) {
	t.Parallel()

	type logged struct {
		level  slog.Level
		status int
	}

	tests := []struct {
		handler func(*api.Server) http.Handler
		name    string
		path    string
		want    logged
	}{
		{
			name: "the main listener", handler: (*api.Server).Handler, path: adminV1Retriever,
			want: logged{status: http.StatusForbidden, level: slog.LevelDebug},
		},
		{
			name: "the ops listener", handler: (*api.Server).OpsHandler, path: pprofCmdline,
			want: logged{status: http.StatusForbidden, level: slog.LevelWarn},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			conf.flags = newDefaultFlags(t, nil)
			srv := newTestServer(t, conf, &service.Services{MonitoringService: &probeService{}}, logger)

			resp := serve(t, tt.handler(&srv), http.MethodOptions, tt.path, "", map[string]string{
				"Origin":                   "https://app.example.com",
				accessControlRequestMethod: http.MethodTrace,
				secFetchSite:               crossSiteValue,
			})

			access := logs.FilterMessage("Client error").All()
			require.Len(t, access, 1, "one access record")
			assert.Equal(t, tt.want, logged{status: resp.status, level: access[0].Level})
		})
	}
}
