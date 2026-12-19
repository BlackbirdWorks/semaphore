package corehttp_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every authentication path takes its candidate from the one parser (helper.ParseAPIKey): an X-API-Key that is no key
// (it holds a control character) is skipped and a valid Bearer credential is taken; a syntactically valid X-API-Key
// wins over Authorization even when it is unknown.
func TestKeyParser_EveryRoute(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	tests := []struct {
		name       string
		xKey       string
		wantStatus int
	}{
		{name: "invalid X-API-Key and a valid bearer", xKey: "a\tb", wantStatus: http.StatusOK},
		{name: "control character X-API-Key and a valid bearer", xKey: "a\x01b", wantStatus: http.StatusOK},
		{name: "unknown valid X-API-Key and a valid bearer", xKey: badPlainKey, wantStatus: http.StatusUnauthorized},
		{name: "valid X-API-Key and a valid bearer", xKey: tenantKey, wantStatus: http.StatusOK},
	}

	for _, endpoint := range refusalEndpoints() {
		if endpoint.noValid || endpoint.admin {
			continue
		}

		for _, tt := range tests {
			t.Run(endpoint.name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				req, body := newRefusalRequest(t, &endpoint, &refusalCase{})

				if len(body) > 0 {
					req.Body = io.NopCloser(bytes.NewReader(body))
					req.ContentLength = int64(len(body))
				}

				req.Header[http.CanonicalHeaderKey(xAPIKey)] = []string{tt.xKey}
				req.Header[authzHeader] = []string{"Bearer " + tenantKey}

				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				require.Equal(t, tt.wantStatus, rec.Code)

				if tt.wantStatus == http.StatusUnauthorized {
					assert.NotContains(t, rec.Body.String(), tenantKey)
					assert.NotContains(t, rec.Body.String(), badPlainKey)
				}
			})
		}
	}
}
