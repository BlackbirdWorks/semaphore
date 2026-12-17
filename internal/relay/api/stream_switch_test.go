package api_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	pathSSE       = "/stream/v1/sse/flag/change"
	pathWebsocket = "/stream/v1/ws/flag/change"
	pathLegacyWS  = "/ws/v1/flag/change"
)

// A change stream that is switched off has no route (404 like any unknown path) and no entry in the OpenAPI document;
// the other one is served as before.
func TestServer_StreamSwitches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		disableSSE       bool
		disableWebsocket bool
	}{
		{name: "both on"},
		{name: "sse off", disableSSE: true},
		{name: "websocket off", disableWebsocket: true},
		{name: "both off", disableSSE: true, disableWebsocket: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Version = versionNineNineNine
			conf.settings.Swagger = true
			conf.settings.MonitoringPort = 18080
			conf.settings.DisableSSE = tt.disableSSE
			conf.settings.DisableWebsocket = tt.disableWebsocket
			flags := newDefaultFlags(t, nil)
			conf.flags = flags
			t.Cleanup(flags.Close)

			srv := newTestServer(t, conf, &service.Services{}, newTestLogger(t).Slog)

			// the paths of a transport that is on are routes (the key is refused or the service is missing, never a 404)
			wantOff := map[string]bool{
				pathSSE: tt.disableSSE, pathWebsocket: tt.disableWebsocket, pathLegacyWS: tt.disableWebsocket,
			}

			docRec := httptest.NewRecorder()
			docReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerOpenapiJSON, nil)
			srv.OpsHandler().ServeHTTP(docRec, docReq)
			require.Equal(t, http.StatusOK, docRec.Code)

			var doc swaggerDocument

			require.NoError(t, jsonv2.Unmarshal(docRec.Body.Bytes(), &doc, jsonkit.Lenient()))

			for path, off := range wantOff {
				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))

				if off {
					assert.Equal(t, http.StatusNotFound, rec.Code, path)
					assert.NotContains(t, doc.Paths, path, path)

					continue
				}

				assert.NotEqual(t, http.StatusNotFound, rec.Code, path)
				assert.Contains(t, doc.Paths, path, path)
			}
		})
	}
}
