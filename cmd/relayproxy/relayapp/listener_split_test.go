//go:build docker

package relayapp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	healthPath   = "/health"
	livezPath    = "/livez"
	startupzPath = "/startupz"
)

// TestE2E_ListenerSplit starts a relay with both listeners: the main one serves what a client calls (an OFREP
// evaluation) and the probes, the ops one serves the probes too, the info and the admin API, and neither serves
// the other's paths.
func TestE2E_ListenerSplit(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	tests := []struct {
		name       string
		method     string
		base       string
		path       string
		headers    http.Header
		body       string
		wantStatus int
	}{
		{
			name:   "an OFREP evaluation on the main port",
			method: http.MethodPost,
			base:   rig.url,
			path:   evalPath,
			headers: http.Header{
				headerAPIKey():    {tenantKey},
				headerContentType: {mimeJSON},
			},
			body:       bulkBody,
			wantStatus: http.StatusOK,
		},
		{
			name: "readyz on the ops port", method: http.MethodGet, base: rig.opsURL, path: readyPath,
			wantStatus: http.StatusOK,
		},
		{
			name: "info on the ops port", method: http.MethodGet, base: rig.opsURL, path: infoPath,
			wantStatus: http.StatusOK,
		},
		{
			name: "admin refresh on the ops port", method: http.MethodPost, base: rig.opsURL, path: refreshPath,
			headers: http.Header{headerAPIKey(): {adminKey}}, wantStatus: http.StatusOK,
		},
		{
			name: "readyz is on the main port too", method: http.MethodGet, base: rig.url, path: readyPath,
			wantStatus: http.StatusOK,
		},
		{
			name: "info is not on the main port", method: http.MethodGet, base: rig.url, path: infoPath,
			wantStatus: http.StatusNotFound,
		},
		{
			name: "admin refresh is not on the main port", method: http.MethodPost, base: rig.url, path: refreshPath,
			headers: http.Header{headerAPIKey(): {adminKey}}, wantStatus: http.StatusNotFound,
		},
		{
			name:   "an evaluation is not on the ops port",
			method: http.MethodPost,
			base:   rig.opsURL,
			path:   evalPath,
			headers: http.Header{
				headerAPIKey():    {tenantKey},
				headerContentType: {mimeJSON},
			},
			body:       bulkBody,
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, _ := doRequest(t, tt.method, tt.base+tt.path, tt.body, tt.headers)
			assert.Equal(t, tt.wantStatus, status)
		})
	}
}

// TestE2E_HealthOnTheMainPort starts a relay without an ops listener and a relay with both: the health and the probes
// are on the main port of both, on the ops port when there is one, and the info and the metrics are never on the main
// port.
func TestE2E_HealthOnTheMainPort(t *testing.T) {
	t.Parallel()

	noOps := startRelay(t, &rigOptions{noOps: true})
	noOps.awaitGeneration(1)

	both := startRelay(t, &rigOptions{})
	both.awaitGeneration(1)

	tests := []struct {
		name       string
		base       string
		path       string
		wantStatus int
	}{
		{name: "no ops: readyz on the main port", base: noOps.url, path: readyPath, wantStatus: http.StatusOK},
		{name: "no ops: health on the main port", base: noOps.url, path: healthPath, wantStatus: http.StatusOK},
		{name: "no ops: livez on the main port", base: noOps.url, path: livezPath, wantStatus: http.StatusOK},
		{name: "no ops: startupz on the main port", base: noOps.url, path: startupzPath, wantStatus: http.StatusOK},
		{name: "no ops: metrics are not served", base: noOps.url, path: "/metrics", wantStatus: http.StatusNotFound},
		{name: "no ops: info is not served", base: noOps.url, path: infoPath, wantStatus: http.StatusNotFound},
		{name: "both: readyz on the main port", base: both.url, path: readyPath, wantStatus: http.StatusOK},
		{name: "both: health on the main port", base: both.url, path: healthPath, wantStatus: http.StatusOK},
		{name: "both: livez on the main port", base: both.url, path: livezPath, wantStatus: http.StatusOK},
		{name: "both: startupz on the main port", base: both.url, path: startupzPath, wantStatus: http.StatusOK},
		{name: "both: readyz on the ops port", base: both.opsURL, path: readyPath, wantStatus: http.StatusOK},
		{name: "both: health on the ops port", base: both.opsURL, path: healthPath, wantStatus: http.StatusOK},
		{name: "both: livez on the ops port", base: both.opsURL, path: livezPath, wantStatus: http.StatusOK},
		{name: "both: startupz on the ops port", base: both.opsURL, path: startupzPath, wantStatus: http.StatusOK},
		{name: "both: info is not on the main port", base: both.url, path: infoPath, wantStatus: http.StatusNotFound},
		{name: "both: info on the ops port", base: both.opsURL, path: infoPath, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, _ := get(t, tt.base+tt.path, http.Header{headerAccept: {mimeJSON}})
			assert.Equal(t, tt.wantStatus, status)
		})
	}
}
