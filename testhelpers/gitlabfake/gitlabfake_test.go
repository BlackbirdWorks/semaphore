package gitlabfake_test

import (
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/gitlabfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	bodyOne = "one"
	files   = "/gitlab/api/v4/projects/acme%2Fteam%2Fflags/repository/files/"
)

func TestServer_ServeHTTP(t *testing.T) {
	t.Parallel()

	reset := time.Unix(1_900_000_000, 0)

	tests := []struct {
		setup      func(s *gitlabfake.Server)
		header     http.Header
		name       string
		path       string
		wantBody   string
		wantHeader string
		wantStatus int
	}{
		{name: "a file", path: files + "dir%2Fa%2Eyaml/raw?ref=main", wantStatus: http.StatusOK, wantBody: bodyOne},
		{name: "another branch", path: files + "dir%2Fa%2Eyaml/raw?ref=dev", wantStatus: http.StatusNotFound},
		{name: "a file that is away", path: files + "b.yaml/raw?ref=main", wantStatus: http.StatusNotFound},
		{
			name:       "another project",
			path:       "/gitlab/api/v4/projects/acme%2Fother/repository/files/a.yaml/raw?ref=main",
			wantStatus: http.StatusNotFound,
		},
		{name: "a slash that is not encoded", path: files + "dir/a.yaml/raw?ref=main", wantStatus: http.StatusNotFound},
		{
			name:       "another path",
			path:       "/api/v4/projects/acme%2Fteam%2Fflags/repository/files/a.yaml/raw?ref=main",
			wantStatus: http.StatusNotFound,
		},
		{
			name: "a private project without a token()", path: files + "dir%2Fa%2Eyaml/raw?ref=main",
			wantStatus: http.StatusNotFound, setup: func(s *gitlabfake.Server) { s.RequireToken("tok") },
		},
		{
			name: "a wrong token()", path: files + "dir%2Fa%2Eyaml/raw?ref=main", wantStatus: http.StatusUnauthorized,
			setup: func(s *gitlabfake.Server) { s.RequireToken("tok") }, header: http.Header{token(): {"other"}},
		},
		{
			name:       "the right token()",
			path:       files + "dir%2Fa%2Eyaml/raw?ref=main",
			wantStatus: http.StatusOK,
			wantBody:   bodyOne,
			setup:      func(s *gitlabfake.Server) { s.RequireToken("tok") },
			header:     http.Header{token(): {"tok"}},
		},
		{
			name:       "no request left",
			path:       files + "dir%2Fa%2Eyaml/raw?ref=main",
			wantStatus: http.StatusTooManyRequests,
			setup:      func(s *gitlabfake.Server) { s.Throttle(reset, 9) },
			wantHeader: "9",
		},
		{
			name: "no request left and no wait", path: files + "dir%2Fa%2Eyaml/raw?ref=main",
			wantStatus: http.StatusTooManyRequests,
			setup:      func(s *gitlabfake.Server) { s.Throttle(reset, 0) },
		},
		{
			name:       "the throttling ended",
			path:       files + "dir%2Fa%2Eyaml/raw?ref=main",
			wantStatus: http.StatusOK,
			wantBody:   bodyOne,
			setup: func(s *gitlabfake.Server) {
				s.Throttle(reset, 9)
				s.Throttle(time.Time{}, 0)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := gitlabfake.New("/gitlab", "acme/team/flags", "main", httpfake.ETag)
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

			defer func() { _ = resp.Body.Close() }()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			assert.Equal(t, tt.wantStatus, resp.StatusCode)

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, string(body))
			}

			assert.Equal(t, tt.wantHeader, resp.Header.Get("Retry-After"))

			if tt.wantStatus == http.StatusTooManyRequests {
				assert.Equal(t, "0", resp.Header.Get("Ratelimit-Remaining"))
				assert.Equal(t, "1900000000", resp.Header.Get("Ratelimit-Reset"))
			}
		})
	}
}

func TestServer_Requests(t *testing.T) {
	t.Parallel()

	fake := gitlabfake.New("", "acme/flags", "main", httpfake.ETag)
	fake.Put("a b.yaml", []byte("x"))

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	uri := "/api/v4/projects/acme%2Fflags/repository/files/a%20b%2Eyaml/raw?ref=main"

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+uri, http.NoBody)
	require.NoError(t, err)

	req.Header.Set(token(), "tok")

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, []gitlabfake.Request{
		{Project: "acme/flags", File: "a b.yaml", Ref: "main", Token: testsecret.Decode("dG9r"), URI: uri},
	}, fake.Requests())
	assert.EqualValues(t, 1, fake.Counts().Bodies)

	fake.Delete("a b.yaml")
	fake.Redirect("c.yaml", "/x")
}

func token() string {
	return testsecret.Decode("UHJpdmF0ZS1Ub2tlbg==")
}
