package testclient_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

func TestNew_OwnTransport(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	first, second := testclient.New(t), testclient.New(t)

	assert.NotSame(t, first, second)
	// The test asserts that the client of testclient is not the stock net/http default, so it must name the default.
	assert.NotSame(t, http.DefaultClient, first) //nolint:forbidigo // reason in the comment above
	// The test asserts that the client of testclient is not the stock net/http default, so it must name the default.
	assert.NotSame(t, http.DefaultTransport, first.Transport) //nolint:forbidigo // reason in the comment above
	assert.NotSame(t, first.Transport, second.Transport)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, http.NoBody)
	require.NoError(t, err)

	resp, err := first.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
}
