package helper_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// A body that is too large is answered the same way whether its length is known or not, and the connection of a
// body that was cut is closed: the server does not drain what is left of it to reuse the connection.
func TestBindBody_TooLargeIsTheSameForEveryLength(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(helper.Handle(func(w http.ResponseWriter, r *http.Request) error {
		var target struct{}

		return helper.BindBody(w, r, &target, helper.MaxBodyBytes)
	}, false))
	t.Cleanup(server.Close)

	oversized := strings.Repeat(" ", helper.MaxBodyBytes+1)

	post := func(t *testing.T, length int64) (int, string, bool) {
		t.Helper()

		req, err := http.NewRequestWithContext(
			t.Context(),
			http.MethodPost,
			server.URL,
			io.NopCloser(strings.NewReader(oversized)),
		)
		require.NoError(t, err)

		req.ContentLength = length
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		resp, err := server.Client().Do(req)
		require.NoError(t, err)

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = resp.Body.Close() })

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(body), resp.Close
	}

	wantStatus, wantBody, _ := post(t, int64(len(oversized)))
	require.Equal(t, http.StatusRequestEntityTooLarge, wantStatus)

	tests := []struct {
		name string
		// length is the content length of the request, -1 for a chunked body
		length int64
	}{
		{name: "unknown length", length: -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, body, closed := post(t, tt.length)

			assert.Equal(t, wantStatus, status)
			assert.Equal(t, wantBody, body)
			assert.True(t, closed, "the connection is closed after the answer")
		})
	}
}
