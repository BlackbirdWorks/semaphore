package githubfake_test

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
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const bodyOne = "one"

type answer struct {
	header http.Header
	body   string
	status int
}

func get(t *testing.T, url string, header http.Header) answer {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	require.NoError(t, err)

	maps.Copy(req.Header, header)

	client := testclient.New(t)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	resp, err := client.Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return answer{status: resp.StatusCode, body: string(body), header: resp.Header}
}

func TestServer_ServeHTTP(t *testing.T) {
	t.Parallel()

	const contents = "/api/v3/repos/acme/flags/contents/"

	reset := time.Unix(1_900_000_000, 0)

	tests := []struct {
		setup      func(s *githubfake.Server)
		header     http.Header
		name       string
		path       string
		wantBody   string
		wantHeader string
		wantStatus int
	}{
		{name: "a file", path: contents + "a.yaml?ref=main", wantStatus: http.StatusOK, wantBody: bodyOne},
		{name: "another branch", path: contents + "a.yaml?ref=dev", wantStatus: http.StatusNotFound},
		{name: "a file that is away", path: contents + "b.yaml?ref=main", wantStatus: http.StatusNotFound},
		{name: "another path", path: "/repos/acme/flags/contents/a.yaml?ref=main", wantStatus: http.StatusNotFound},
		{
			name: "a token that is required", path: contents + "a.yaml?ref=main", wantStatus: http.StatusUnauthorized,
			setup: func(s *githubfake.Server) { s.RequireToken("tok") },
		},
		{
			name: "the right token", path: contents + "a.yaml?ref=main", wantStatus: http.StatusOK, wantBody: bodyOne,
			setup:  func(s *githubfake.Server) { s.RequireToken("tok") },
			header: http.Header{"Authorization": {"Bearer tok"}},
		},
		{
			name: "no request left", path: contents + "a.yaml?ref=main", wantStatus: http.StatusForbidden,
			setup: func(s *githubfake.Server) {
				s.Throttle(reset)
			},
			wantHeader: "1900000000",
		},
		{
			name: "throttling that ended", path: contents + "a.yaml?ref=main", wantStatus: http.StatusOK,
			wantBody: bodyOne,
			setup: func(s *githubfake.Server) {
				s.Throttle(reset)
				s.Throttle(time.Time{})
			},
		},
		{
			name: "a secondary limit", path: contents + "a.yaml?ref=main", wantStatus: http.StatusForbidden,
			setup: func(s *githubfake.Server) { s.Secondary(7) },
		},
		{
			name: "a secondary limit that ended", path: contents + "a.yaml?ref=main", wantStatus: http.StatusOK,
			wantBody: bodyOne,
			setup: func(s *githubfake.Server) {
				s.Secondary(7)
				s.Secondary(0)
			},
		},
		{
			name: "a directory", path: contents + "a.yaml?ref=main", wantStatus: http.StatusOK,
			wantBody: `[{"name":"a.yaml","type":"file"}]`,
			setup:    func(s *githubfake.Server) { s.Dir("a.yaml") },
		},
		{
			name: "a removed file", path: contents + "a.yaml?ref=main", wantStatus: http.StatusNotFound,
			setup: func(s *githubfake.Server) { s.Delete("a.yaml") },
		},
		{
			name: "a redirect", path: contents + "a.yaml?ref=main", wantStatus: http.StatusFound,
			setup: func(s *githubfake.Server) { s.Redirect("a.yaml", "http://elsewhere.invalid/x") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := githubfake.New("/api/v3", "acme/flags", "main")
			fake.Put("a.yaml", []byte(bodyOne))

			if tt.setup != nil {
				tt.setup(fake)
			}

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			got := get(t, srv.URL+tt.path, tt.header)
			assert.Equal(t, tt.wantStatus, got.status)

			if tt.wantStatus == http.StatusOK {
				assert.Equal(t, tt.wantBody, got.body)
			}

			if tt.wantHeader != "" {
				assert.Equal(t, tt.wantHeader, got.header.Get("X-Ratelimit-Reset"))
				assert.Equal(t, "0", got.header.Get("X-Ratelimit-Remaining"))
			}
		})
	}
}

func TestServer_Requests(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("", "acme/flags", "dev")
	fake.Put("dir/a.yaml", []byte(bodyOne))

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	url := srv.URL + "/repos/acme/flags/contents/dir/a.yaml?ref=dev"
	first := get(t, url, http.Header{"Authorization": {"Bearer t"}, "Accept": {"application/vnd.github.raw"}})
	require.Equal(t, http.StatusOK, first.status)

	second := get(t, url, http.Header{"If-None-Match": {first.header.Get("ETag")}})
	require.Equal(t, http.StatusNotModified, second.status)

	assert.Equal(t, []githubfake.Request{
		{
			Path: "dir/a.yaml", Ref: "dev", Authorization: "Bearer t", Accept: "application/vnd.github.raw",
			RawQuery: "ref=dev",
		},
		{Path: "dir/a.yaml", Ref: "dev", RawQuery: "ref=dev"},
	}, fake.Requests())
	assert.EqualValues(t, 2, fake.Counts().Requests)
	assert.EqualValues(t, 1, fake.Counts().Bodies)
	assert.EqualValues(t, 1, fake.Counts().NotModified)
}

func TestServer_Installation(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", "acme/flags", "main")
	fake.Installation(7, func(jwt string) (int, string) { return http.StatusCreated, `{"jwt":"` + jwt + `"}` })

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	post := func(path, auth string) int {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+path, http.NoBody)
		require.NoError(t, err)

		req.Header.Set("Authorization", auth)

		resp, err := testclient.New(t).Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		return resp.StatusCode
	}

	assert.Equal(
		t,
		http.StatusCreated,
		post("/api/v3/app/installations/7/access_tokens", "Bearer "+testsecret.Decode("dGhlLWp3dA==")),
	)
	assert.Equal(
		t,
		http.StatusNotFound,
		post("/api/v3/app/installations/8/access_tokens", "Bearer "+testsecret.Decode("b3RoZXI=")),
	)
	assert.Equal(t, []string{"the-jwt"}, fake.Exchanges(), "only the exchange of the installation is recorded")
}

func TestServer_ExchangeHeader(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("", "acme/flags", "main")
	fake.Installation(7, func(string) (int, string) { return http.StatusForbidden, "{}" })
	fake.ExchangeHeader("Retry-After", "30")

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		srv.URL+"/app/installations/7/access_tokens",
		http.NoBody,
	)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	assert.Equal(t, "30", resp.Header.Get("Retry-After"))
}
