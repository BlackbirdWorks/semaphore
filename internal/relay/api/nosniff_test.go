package api_test

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// TestResponses_DoNotEchoMarkupAndForbidSniffing sends markup to the evaluation route, with the details of errors on,
// and checks that the answer is JSON that a browser may not sniff, with the markup escaped; and that a stream of
// changes forbids sniffing too.
func TestResponses_DoNotEchoMarkupAndForbidSniffing(t *testing.T) {
	t.Parallel()

	conf := testConfig(t)
	conf.settings.Debug = true
	baseURL := startFixtureServer(t, conf)

	const markup = "<script>alert(1)</script>"

	tests := []struct {
		name            string
		method          string
		path            string
		body            string
		wantContentType string
		wantEscapedBody string
		wantStatus      int
	}{
		{
			name:            "invalid JSON body with markup",
			method:          http.MethodPost,
			path:            "/ofrep/v1/evaluate/flags/some-flag",
			body:            `{"context":"` + markup,
			wantStatus:      http.StatusBadRequest,
			wantContentType: protocol.MIMEApplicationJSON,
		},
		{
			name:            "markup in the name of the flag",
			method:          http.MethodPost,
			path:            "/ofrep/v1/evaluate/flags/" + url.PathEscape(markup),
			body:            `{"context":{"targetingKey":"k"}}`,
			wantStatus:      http.StatusNotFound,
			wantContentType: protocol.MIMEApplicationJSON,
			wantEscapedBody: "\\u003cscript\\u003e",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req, err := http.NewRequestWithContext(t.Context(), tt.method, baseURL+tt.path, strings.NewReader(tt.body))
			require.NoError(t, err)

			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			raw, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Equal(t, tt.wantContentType, resp.Header.Get(protocol.HeaderContentType))
			assert.Equal(t, protocol.NoSniff, resp.Header.Get(protocol.HeaderContentTypeOptions))
			assert.NotContains(t, string(raw), "<script>")

			if tt.wantEscapedBody != "" {
				assert.Contains(t, string(raw), tt.wantEscapedBody)
			}
		})
	}

	t.Run("stream of changes", func(t *testing.T) {
		t.Parallel()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+streamV1Sse, http.NoBody)
		require.NoError(t, err)

		resp, err := testclient.New(t).Do(req)
		require.NoError(t, err)

		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = resp.Body.Close() }()

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "text/event-stream", resp.Header.Get(protocol.HeaderContentType))
		assert.Equal(t, protocol.NoSniff, resp.Header.Get(protocol.HeaderContentTypeOptions))
	})
}

// TestResponses_AllForbidSniffing checks the header on the answers that no handler of the relay writes JSON for
// itself: the refusal of a key, the errors of huma, the 404 of the router (it has no 405), the success of a huma
// operation, a handler that writes its own body, and the ops listener.
func TestResponses_AllForbidSniffing(t *testing.T) {
	t.Parallel()

	conf := testConfig(t)
	conf.keys = relaymock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}}
	baseURL := startFixtureServer(t, conf)

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		apiKey     string
		wantStatus int
		ops        bool
	}{
		{name: "refusal of a missing key", method: http.MethodPost, path: bulkPath, body: `{}`,
			wantStatus: http.StatusUnauthorized},
		{name: "huma error of a bad body", method: http.MethodPost, path: bulkPath, body: `{`,
			apiKey: fixtureEvalKey, wantStatus: http.StatusBadRequest},
		{name: "router 404", method: http.MethodGet, path: "/no/such/route", wantStatus: http.StatusNotFound},
		{name: "wrong method (the router answers 404 for it)", method: http.MethodDelete,
			path: bulkPath, wantStatus: http.StatusNotFound},
		{name: "success of an operation", method: http.MethodPost, path: bulkPath,
			body: `{"context":{"targetingKey":"k"}}`, apiKey: fixtureEvalKey, wantStatus: http.StatusOK},
		{name: "ops listener 404", method: http.MethodGet, path: "/no/such/route", ops: true,
			wantStatus: http.StatusNotFound},
		{name: "ops listener health", method: http.MethodGet, path: healthPath, ops: true, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := baseURL
			if tt.ops {
				base = conf.opsURL
			}

			req, err := http.NewRequestWithContext(t.Context(), tt.method, base+tt.path, strings.NewReader(tt.body))
			require.NoError(t, err)

			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			if tt.apiKey != "" {
				req.Header.Set("X-Api-Key", tt.apiKey)
			}

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Equal(t, protocol.NoSniff, resp.Header.Get(protocol.HeaderContentTypeOptions))
		})
	}
}
