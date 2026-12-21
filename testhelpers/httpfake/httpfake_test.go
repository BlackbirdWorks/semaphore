package httpfake_test

import (
	"context"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

func get(t *testing.T, url string, header http.Header) (int, string, http.Header) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	require.NoError(t, err)

	maps.Copy(req.Header, header)

	// a transport of its own: httptest.Server.Close of a parallel test closes the idle connections of the default one
	client := testclient.New(t)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	resp, err := client.Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(body), resp.Header
}

func TestServer_ServeHTTP(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		header     string
		wantHeader string
		validator  httpfake.Validators
	}{
		{name: "etag", validator: httpfake.ETag, header: "ETag", wantHeader: "If-None-Match"},
		{
			name:       "last modified",
			validator:  httpfake.LastModified,
			header:     "Last-Modified",
			wantHeader: "If-Modified-Since",
		},
		{name: "none", validator: httpfake.None},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := httpfake.New(tt.validator)
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			fake.Put("a.yaml", []byte("one"))

			status, body, header := get(t, srv.URL+"/a.yaml", nil)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, "one", body)

			validator := ""
			if tt.header != "" {
				validator = header.Get(tt.header)
				assert.NotEmpty(t, validator)
			}

			// the same version asked with its validator is not sent again; a server without validators sends it
			cond := http.Header{}
			if tt.wantHeader != "" {
				cond.Set(tt.wantHeader, validator)
			}

			status, _, _ = get(t, srv.URL+"/a.yaml", cond)
			wantStatus := http.StatusOK

			if tt.wantHeader != "" {
				wantStatus = http.StatusNotModified
			}

			assert.Equal(t, wantStatus, status)

			// a new version is sent
			fake.Put("a.yaml", []byte("two"))

			status, body, _ = get(t, srv.URL+"/a.yaml", cond)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, "two", body)

			wantCounts := httpfake.Counts{Requests: 3, Bodies: 3, NotModified: 0}
			if tt.wantHeader != "" {
				wantCounts = httpfake.Counts{Requests: 3, Bodies: 2, NotModified: 1}
			}

			assert.Equal(t, wantCounts, fake.Counts())
		})
	}
}

func TestServer_Faults(t *testing.T) {
	t.Parallel()

	fake := httpfake.New(httpfake.ETag)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	fake.Put("a.yaml", []byte("one"))
	fake.Redirect("moved.yaml", "http://other.invalid/a.yaml")
	fake.RequireHeader("Authorization", "Bearer x")

	status, _, _ := get(t, srv.URL+"/a.yaml", nil)
	assert.Equal(t, http.StatusUnauthorized, status)

	auth := http.Header{"Authorization": {"Bearer x"}}

	status, _, _ = get(t, srv.URL+"/a.yaml", auth)
	assert.Equal(t, http.StatusOK, status)

	status, _, header := get(t, srv.URL+"/moved.yaml", auth)
	assert.Equal(t, http.StatusFound, status)
	assert.Equal(t, "http://other.invalid/a.yaml", header.Get("Location"))

	fake.Delete("a.yaml")

	status, _, _ = get(t, srv.URL+"/a.yaml", auth)
	assert.Equal(t, http.StatusNotFound, status)
}

func TestServer_Hang(t *testing.T) {
	t.Parallel()

	fake := httpfake.New(httpfake.ETag)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	fake.Put("a.yaml", []byte("one"))

	release := fake.Hang()

	// a client that gives up ends the request
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/a.yaml", http.NoBody)
	require.NoError(t, err)

	client := testclient.New(t)
	done := make(chan error, 1)

	go func() {
		resp, doErr := client.Do(req)
		if resp != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = resp.Body.Close()
		}

		done <- doErr
	}()

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	// released, the server answers again; releasing twice is harmless
	release()
	release()

	status, body, _ := get(t, srv.URL+"/a.yaml", nil)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "one", body)
}
