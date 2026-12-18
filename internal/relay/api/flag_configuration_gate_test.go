package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// POST /v1/flag/configuration is the endpoint of the in-process providers of GO Feature Flag, not of OFREP: it is not
// served unless server.inProcessEvaluation is on, and then its body is bounded like the other bodies.
// The served answer is tested by the end to end tests of corehttp.
func TestFlagConfiguration_Gate(t *testing.T) {
	t.Parallel()

	const (
		undefinedPath = "/v1/not/a/route"
		small         = `{"flags":[]}`
	)

	tests := []struct {
		name             string
		path             string
		body             string
		withoutInProcess bool
		wantStatus       int
	}{
		{
			name: "off by default, the route is not there", path: v1FlagConfiguration, body: small,
			withoutInProcess: true, wantStatus: http.StatusNotFound,
		},
		{name: "off, the status is the one of any undefined route", path: undefinedPath, body: small,
			withoutInProcess: true, wantStatus: http.StatusNotFound},
		{
			name: "on, a body over the limit is refused", path: v1FlagConfiguration,
			body:       `{"flags":["` + strings.Repeat("a", helper.MaxBodyBytes) + `"]}`,
			wantStatus: http.StatusRequestEntityTooLarge,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.withoutInProcess = tt.withoutInProcess
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)

			srv := newTestServer(t, conf, &service.Services{}, newTestLogger(t).Slog)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, strings.NewReader(tt.body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())
		})
	}
}
