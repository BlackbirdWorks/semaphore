package api_test

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

		defer func() { _ = resp.Body.Close() }()

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "text/event-stream", resp.Header.Get(protocol.HeaderContentType))
		assert.Equal(t, protocol.NoSniff, resp.Header.Get(protocol.HeaderContentTypeOptions))
	})
}
