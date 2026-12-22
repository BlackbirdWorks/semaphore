package bitbucketfake_test

import (
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/bitbucketfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	bodyOne = "one"
	src     = "/bb/2.0/repositories/acme/flags/src/"
)

func TestServer_ServeHTTP(t *testing.T) {
	t.Parallel()

	reset := time.Unix(1_900_000_000, 0)

	tests := []struct {
		setup      func(s *bitbucketfake.Server)
		header     http.Header
		name       string
		path       string
		wantBody   string
		wantHeader string
		wantType   string
		wantStatus int
	}{
		{
			name: "a file", path: src + "main/dir/a.yaml", wantStatus: http.StatusOK, wantBody: bodyOne,
			wantType: "text/plain; charset=utf-8",
		},
		{
			name: "a json file", path: src + "main/dir/b.JSON", wantStatus: http.StatusOK, wantBody: bodyOne,
			wantType: "application/json", setup: func(s *bitbucketfake.Server) { s.Put("dir/b.JSON", []byte(bodyOne)) },
		},
		{
			name: "a branch with a slash sent as one segment", path: src + "release%2F2/dir/a.yaml",
			wantStatus: http.StatusOK, wantBody: bodyOne,
			setup: func(s *bitbucketfake.Server) { s.AddRef("release/2") },
		},
		{
			name: "a branch with a slash that is not escaped", path: src + "release/2/dir/a.yaml",
			wantStatus: http.StatusNotFound, setup: func(s *bitbucketfake.Server) { s.AddRef("release/2") },
		},
		{name: "another branch", path: src + "dev/dir/a.yaml", wantStatus: http.StatusNotFound},
		{name: "a file that is away", path: src + "main/b.yaml", wantStatus: http.StatusNotFound},
		{name: "no path", path: src + "main/", wantStatus: http.StatusNotFound},
		{
			name: "another repository", path: "/bb/2.0/repositories/acme/other/src/main/dir/a.yaml",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "another prefix",
			path:       "/2.0/repositories/acme/flags/src/main/dir/a.yaml",
			wantStatus: http.StatusNotFound,
		},
		{
			name: "a directory", path: src + "main/dir", wantStatus: http.StatusOK, wantType: "application/json",
			setup: func(s *bitbucketfake.Server) { s.Dir("dir") },
		},
		{
			name:       "a private repository without a token",
			path:       src + "main/dir/a.yaml",
			wantStatus: http.StatusUnauthorized,
			setup:      func(s *bitbucketfake.Server) { s.RequireToken("tok") },
		},
		{
			name: "a wrong token", path: src + "main/dir/a.yaml", wantStatus: http.StatusUnauthorized,
			setup:  func(s *bitbucketfake.Server) { s.RequireToken("tok") },
			header: http.Header{"Authorization": {"Bearer " + testsecret.Decode("b3RoZXI=")}},
		},
		{
			name: "the right token", path: src + "main/dir/a.yaml", wantStatus: http.StatusOK, wantBody: bodyOne,
			setup:  func(s *bitbucketfake.Server) { s.RequireToken("tok") },
			header: http.Header{"Authorization": {"Bearer tok"}},
		},
		{
			name: "no request left", path: src + "main/dir/a.yaml", wantStatus: http.StatusTooManyRequests,
			setup: func(s *bitbucketfake.Server) { s.Throttle(reset, 9) }, wantHeader: "9",
		},
		{
			name: "the throttling ended", path: src + "main/dir/a.yaml", wantStatus: http.StatusOK, wantBody: bodyOne,
			setup: func(s *bitbucketfake.Server) {
				s.Throttle(reset, 9)
				s.Throttle(time.Time{}, 9)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := bitbucketfake.New("/bb", "acme/flags", "main", httpfake.ETag)
			fake.Put("dir/a.yaml", []byte(bodyOne))

			if tt.setup != nil {
				tt.setup(fake)
			}

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+tt.path, http.NoBody)
			require.NoError(t, err)

			maps.Copy(req.Header, tt.header)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			assert.Equal(t, tt.wantStatus, resp.StatusCode)

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, string(body))
			}

			assert.Equal(t, tt.wantHeader, resp.Header.Get("Retry-After"))

			if tt.wantType != "" {
				assert.Equal(t, tt.wantType, resp.Header.Get("Content-Type"))
			}

			if tt.wantStatus == http.StatusTooManyRequests {
				assert.Equal(t, "0", resp.Header.Get("X-Ratelimit-Remaining"))
				assert.Equal(t, "1900000000", resp.Header.Get("X-Ratelimit-Reset"))
			}
		})
	}
}

func TestServer_Requests(t *testing.T) {
	t.Parallel()

	fake := bitbucketfake.New("", "acme/flags", "main", httpfake.ETag)
	fake.Put("a b.yaml", []byte("x"))

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	uri := "/2.0/repositories/acme/flags/src/main/a%20b.yaml"

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+uri, http.NoBody)
	require.NoError(t, err)

	req.Header.Set("Authorization", "Bearer tok")

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, []bitbucketfake.Request{
		{
			Workspace: "acme", Repo: "flags", Ref: "main", Path: "a b.yaml", Authorization: "Bearer tok",
			URI: uri,
		},
	}, fake.Requests())
	assert.EqualValues(t, 1, fake.Counts().Bodies)

	fake.Delete("a b.yaml")
	fake.Redirect("c.yaml", "/x")
}
