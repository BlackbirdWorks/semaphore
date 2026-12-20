package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// requestHosts returns the values of the host label of the HTTP request metrics.
func requestHosts(t *testing.T, registry *prometheus.Registry) map[string]float64 {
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
				if label.GetName() == "host" {
					out[label.GetValue()] += series.GetCounter().GetValue()
				}
			}
		}
	}

	return out
}

// TestServer_MetricsHostLabelIsBounded: a client that sends a new Host with every request (any Host is answered by
// the health route) cannot make new series without limit: the first 64 hosts of served requests get their own value
// and every later one is "other", so the real host names that arrive after the flood are counted as "other" (the host
// label is a hint, see the observability page).
func TestServer_MetricsHostLabelIsBounded(t *testing.T) {
	t.Parallel()

	const (
		slots   = 64
		flood   = 200
		wantAll = slots + 1
	)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, _ := slogutil.NewObserver(slog.LevelDebug)
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	conf.settings.MonitoringPort = 1

	srv := newTestServer(
		t, conf, &service.Services{Metrics: metrics, MonitoringService: relaymock.NewMonitoring(conf.flags)}, logger,
	)
	server := httptest.NewServer(srv.Handler())
	t.Cleanup(server.Close)

	get := func(host string) {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+healthPath, http.NoBody)
		require.NoError(t, reqErr)

		req.Host = host

		resp, doErr := server.Client().Do(req)
		require.NoError(t, doErr)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	for i := range flood {
		get("junk" + strconv.Itoa(i) + ".example")
	}

	get("real.example")
	get("JUNK0.example.")

	hosts := requestHosts(t, metrics.Registry)

	assert.Len(t, hosts, wantAll, "64 hosts and \"other\"")
	assert.InDelta(t, float64(flood-slots+1), hosts["other"], 0, "the junk hosts after the slots, and the real host")
	assert.InDelta(t, 2, hosts["junk0.example"], 0, "a folded spelling shares the value of its host")
	assert.NotContains(t, hosts, "real.example")
}
