//go:build docker

package relayapp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestE2E_ListenerSplit starts a relay with both listeners: the main one serves what a client calls (an OFREP
// evaluation), the ops one serves the probes, the info and the admin API, and neither serves the other's paths.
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
				headerAPIKey:      {tenantKey},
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
			headers: http.Header{headerAPIKey: {adminKey}}, wantStatus: http.StatusOK,
		},
		{
			name: "readyz is not on the main port", method: http.MethodGet, base: rig.url, path: readyPath,
			wantStatus: http.StatusNotFound,
		},
		{
			name: "info is not on the main port", method: http.MethodGet, base: rig.url, path: infoPath,
			wantStatus: http.StatusNotFound,
		},
		{
			name: "admin refresh is not on the main port", method: http.MethodPost, base: rig.url, path: refreshPath,
			headers: http.Header{headerAPIKey: {adminKey}}, wantStatus: http.StatusNotFound,
		},
		{
			name:   "an evaluation is not on the ops port",
			method: http.MethodPost,
			base:   rig.opsURL,
			path:   evalPath,
			headers: http.Header{
				headerAPIKey:      {tenantKey},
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
