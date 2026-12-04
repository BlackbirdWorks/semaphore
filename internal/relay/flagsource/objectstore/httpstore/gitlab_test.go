package httpstore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/gitlabfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	glPlanted    = "PLANTED-GITLAB-TOKEN-4711"
	glSlug       = "acme/team/flags"
	glFilesPath  = "/api/v4/projects/acme%2Fteam%2Fflags/repository/files/"
	glBranchMain = "main"
	glOld        = "old.yaml"
	glTag        = "v9.9.9"
)

func newGitLabStore(cfg *httpstore.GitLabConfig) (*httpstore.Store, error) {
	settings, err := cfg.StoreConfig()
	if err != nil {
		return nil, fmt.Errorf("store config: %w", err)
	}

	got, callErr := httpstore.New(settings)
	if callErr != nil {
		return got, fmt.Errorf("new: %w", callErr)
	}

	return got, nil
}

func TestGitLabConfig_StoreConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		cfg     httpstore.GitLabConfig
	}{
		{name: "group and project", cfg: httpstore.GitLabConfig{RepositorySlug: "acme/flags"}},
		{name: "nested groups", cfg: httpstore.GitLabConfig{RepositorySlug: "a/b/c/d/flags"}},
		{name: "an empty slug", cfg: httpstore.GitLabConfig{}, wantErr: httpstore.ErrGitLabSlug},
		{name: "a numeric project ID", cfg: httpstore.GitLabConfig{RepositorySlug: "12345"}},
		{name: "no project", cfg: httpstore.GitLabConfig{RepositorySlug: "acme"}, wantErr: httpstore.ErrGitLabSlug},
		{name: "an empty part", cfg: httpstore.GitLabConfig{RepositorySlug: "a//b"}, wantErr: httpstore.ErrGitLabSlug},
		{
			name:    "a trailing slash",
			cfg:     httpstore.GitLabConfig{RepositorySlug: "a/b/"},
			wantErr: httpstore.ErrGitLabSlug,
		},
		{
			name:    "a parent part",
			cfg:     httpstore.GitLabConfig{RepositorySlug: "a/../b"},
			wantErr: httpstore.ErrGitLabSlug,
		},
		{
			name:    "a current part",
			cfg:     httpstore.GitLabConfig{RepositorySlug: "a/./b"},
			wantErr: httpstore.ErrGitLabSlug,
		},
		{
			name:    "an endpoint with a query",
			cfg:     httpstore.GitLabConfig{RepositorySlug: glSlug, Endpoint: "https://gl.example.com/gitlab?x=1"},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "credentials in the endpoint",
			cfg: httpstore.GitLabConfig{
				RepositorySlug: glSlug,
				Endpoint:       "https://user:" + glPlanted + "@gl.example.com",
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name:    "a cleartext endpoint on another host",
			cfg:     httpstore.GitLabConfig{RepositorySlug: glSlug, Endpoint: "http://gl.example.com"},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a token that cannot be sent",
			cfg: httpstore.GitLabConfig{
				RepositorySlug: glSlug, Token: storekit.NewSecret("a\r\nX-Evil: " + glPlanted),
			},
			wantErr: storekit.ErrHTTPHeader,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := newGitLabStore(&tt.cfg)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), glPlanted)
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			store.CloseIdleConnections()
		})
	}
}

// startGitLab serves the fake and returns a store on it and the address of the server.
func startGitLab(
	t *testing.T, prefix string, validators httpfake.Validators, mod func(*httpstore.GitLabConfig),
) (*httpstore.Store, *gitlabfake.Server, string) {
	t.Helper()

	fake := gitlabfake.New(prefix, glSlug, glBranchMain, validators)
	srv := httptest.NewServer(fake)
	cfg := &httpstore.GitLabConfig{RepositorySlug: glSlug, Endpoint: srv.URL + prefix}

	if mod != nil {
		mod(cfg)
	}

	store, err := newGitLabStore(cfg)
	require.NoError(t, err)

	t.Cleanup(func() {
		store.CloseIdleConnections()
		srv.Close()
	})

	return store, fake, srv.URL
}

// The slug and the file path are each one path segment, whatever the key holds, and the server reads back what was
// written: nested groups and directories, a space, "#", "?", "%", "+", unicode and a dot-file.
func TestGitLabStore_Get_Request(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		key         string
		prefix      string
		wantSegment string
	}{
		{name: "a file", key: "a.yaml", wantSegment: "a%2Eyaml"},
		{name: "nested directories", key: "flagsets/team/a.yaml", wantSegment: "flagsets%2Fteam%2Fa%2Eyaml"},
		{name: "a space", key: "flag sets/team a.yaml", wantSegment: "flag%20sets%2Fteam%20a%2Eyaml"},
		{name: "a hash and a question mark", key: "a#b/c?d.yaml", wantSegment: "a%23b%2Fc%3Fd%2Eyaml"},
		{name: "a percent", key: "100%/a%2Fb.yaml", wantSegment: "100%25%2Fa%252Fb%2Eyaml"},
		{name: "a plus", key: "a+b.yaml", wantSegment: "a%2Bb%2Eyaml"},
		{name: "unicode", key: "é/ß.yaml", wantSegment: "%C3%A9%2F%C3%9F%2Eyaml"},
		{name: "a dot-file", key: "dir/.flags.yaml", wantSegment: "dir%2F%2Eflags%2Eyaml"},
		{name: "a self-managed prefix", key: "a.yaml", prefix: "/gitlab", wantSegment: "a%2Eyaml"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startGitLab(t, tt.prefix, httpfake.ETag, func(c *httpstore.GitLabConfig) {
				c.Token = storekit.NewSecret(glPlanted)
			})
			fake.Put(tt.key, []byte("flags: {}"))

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, Limit: httpLimit})
			require.NoError(t, err)
			assert.Equal(t, "flags: {}", string(obj.Bytes))

			// the held tag makes the next read conditional: a 304 and no body
			_, err = store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, ETag: obj.ETag, Limit: httpLimit})
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			seen := fake.Requests()
			require.Len(t, seen, 2)

			for _, req := range seen {
				assert.Equal(t, tt.prefix+glFilesPath+tt.wantSegment+"/raw?ref=main", req.URI)
				assert.Equal(t, glSlug, req.Project)
				assert.Equal(t, tt.key, req.File)
				assert.Equal(t, glBranchMain, req.Ref)
				assert.Equal(t, glPlanted, req.Token)
			}

			assert.EqualValues(t, 1, fake.Counts().Bodies)
			assert.EqualValues(t, 1, fake.Counts().NotModified)
		})
	}
}

// A numeric project ID, which GitLab documents in place of the path, is sent as it is.
func TestGitLabStore_Get_NumericProjectID(t *testing.T) {
	t.Parallel()

	fake := gitlabfake.New("", "12345", glBranchMain, httpfake.ETag)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	store, err := newGitLabStore(&httpstore.GitLabConfig{RepositorySlug: "12345", Endpoint: srv.URL})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	fake.Put(ghFileA, []byte("flags: {}"))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
	require.NoError(t, err)
	assert.Equal(t, "flags: {}", string(obj.Bytes))
	require.Len(t, fake.Requests(), 1)
	assert.Equal(t, "/api/v4/projects/12345/repository/files/a%2Eyaml/raw?ref=main", fake.Requests()[0].URI)
}

// The branch, tag or commit goes in ref, encoded; no branch means main; a server that sends no validator or ignores
// the condition still never turns an unchanged file into a change.
func TestGitLabStore_Get_Ref(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		branch     string
		wantRef    string
		wantRawRef string
	}{
		{name: "no branch means main", wantRef: glBranchMain, wantRawRef: "main"},
		{name: "a branch with a slash", branch: "release/1.2", wantRef: "release/1.2", wantRawRef: "release%2F1.2"},
		{name: "a tag", branch: glTag, wantRef: glTag, wantRawRef: glTag},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := gitlabfake.New("", glSlug, tt.wantRef, httpfake.ETag)
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			store, err := newGitLabStore(
				&httpstore.GitLabConfig{RepositorySlug: glSlug, Branch: tt.branch, Endpoint: srv.URL},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			fake.Put(ghFileA, []byte("x"))

			_, err = store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
			require.NoError(t, err)
			assert.Equal(t, glFilesPath+"a%2Eyaml/raw?ref="+tt.wantRawRef, fake.Requests()[0].URI)
		})
	}
}

func TestGitLabStore_Get_NoValidator(t *testing.T) {
	t.Parallel()

	store, fake, _ := startGitLab(t, "", httpfake.None, nil)
	fake.Put(ghFileA, []byte("x"))

	first, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
	require.NoError(t, err)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, ETag: first.ETag, Limit: httpLimit})
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the same bytes are the same state")

	fake.Put(ghFileA, []byte("y"))

	second, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, ETag: first.ETag, Limit: httpLimit})
	require.NoError(t, err)
	assert.Equal(t, "y", string(second.Bytes))
	assert.EqualValues(t, 0, fake.Counts().NotModified)
}

// A 404 is a missing file or project, and a wrong token is a refusal that keeps the token out of its text. A private
// project without a token is a 404, as on GitLab.
func TestGitLabStore_Get_Refusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup      func(f *gitlabfake.Server)
		mod        func(c *httpstore.GitLabConfig)
		name       string
		wantReason string
		wantMissed bool
	}{
		{
			name:       "a wrong token",
			setup:      func(f *gitlabfake.Server) { f.RequireToken("other") },
			mod:        func(c *httpstore.GitLabConfig) { c.Token = storekit.NewSecret(glPlanted) },
			wantReason: objectstore.ReasonDenied,
		},
		{
			name: "a private project without a token", wantMissed: true,
			setup: func(f *gitlabfake.Server) { f.RequireToken("other") },
		},
		{name: "a file that is away", setup: func(f *gitlabfake.Server) { f.Delete(ghFileA) }, wantMissed: true},
		{
			name: "a project that does not exist", wantMissed: true,
			mod: func(c *httpstore.GitLabConfig) { c.RepositorySlug = "acme/other" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startGitLab(t, "", httpfake.ETag, tt.mod)
			fake.Put(ghFileA, []byte("x"))

			if tt.setup != nil {
				tt.setup(fake)
			}

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})

			if tt.wantMissed {
				require.ErrorIs(t, err, objectstore.ErrNotFound)

				return
			}

			fetch := &objectstore.FetchError{}

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.False(t, fetch.Retryable)
			assert.NotContains(t, err.Error(), glPlanted)
		})
	}
}

// A 429 is a throttling answer with the wait of its Retry-After, naming the reset time; the store then sends no request
// until the reset time of the answer, and the first read after it goes out.
func TestGitLabStore_Get_RateLimit(t *testing.T) {
	t.Parallel()

	clk := newGateClock()
	store, fake, _ := startGitLab(t, "", httpfake.ETag, func(c *httpstore.GitLabConfig) { c.Now = clk.Now })
	fake.Put(ghFileA, []byte("x"))

	reset := clk.Now().Add(time.Hour).Truncate(time.Second)
	fake.Throttle(reset, 7)

	_, err := read(t, store, "")
	assertThrottled(t, err, "resets at "+reset.Format(time.RFC3339))

	fetch := &objectstore.FetchError{}

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, 7*time.Second, fetch.RetryAfter)

	// the server is fine again, the store keeps to the time it was given
	fake.Throttle(time.Time{}, 0)

	_, err = read(t, store, "")
	assertThrottled(t, err, "no request before "+reset.Format(time.RFC3339))
	require.Len(t, fake.Requests(), 1)

	clk.Advance(time.Hour)

	obj, err := read(t, store, "")
	require.NoError(t, err)
	assert.Equal(t, "x", string(obj.Bytes))
	assert.Len(t, fake.Requests(), 2)
}

// The headers of GitLab: RateLimit-Remaining and RateLimit-Reset (not the X-RateLimit ones), Retry-After.
func TestGitLabStore_Get_RateLimitHeaders(t *testing.T) {
	t.Parallel()

	now := newGateClock().Now()

	tests := []struct {
		header   http.Header
		name     string
		status   int
		wantWait time.Duration
	}{
		{
			name: "the reset time", status: http.StatusTooManyRequests,
			header: http.Header{
				"Ratelimit-Remaining": {"0"}, "Ratelimit-Reset": {strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)},
			},
			wantWait: 5 * time.Minute,
		},
		{
			name: "a reset time later than the Retry-After, without a count", status: http.StatusTooManyRequests,
			header: http.Header{
				headerRetryAfter: {"30"}, "Ratelimit-Reset": {strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)},
			},
			wantWait: 5 * time.Minute,
		},
		{
			name:   "the headers of github mean nothing",
			status: http.StatusTooManyRequests,
			header: http.Header{
				headerRemaining:     {"0"},
				"X-Ratelimit-Reset": {strconv.FormatInt(now.Add(time.Hour).Unix(), 10)},
			},
		},
		{
			name:     "seconds",
			status:   http.StatusTooManyRequests,
			header:   http.Header{headerRetryAfter: {"30"}},
			wantWait: 30 * time.Second,
		},
		{name: "a 403 is a refusal", status: http.StatusForbidden, header: http.Header{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)

				maps.Copy(w.Header(), tt.header)

				w.WriteHeader(tt.status)
			}))
			t.Cleanup(srv.Close)

			clk := newGateClock()
			store, err := newGitLabStore(
				&httpstore.GitLabConfig{RepositorySlug: glSlug, Endpoint: srv.URL, Now: clk.Now},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			_, err = read(t, store, "")
			require.Error(t, err)

			_, err = read(t, store, "")
			require.Error(t, err)

			wantRequests := int64(2)
			if tt.wantWait > 0 {
				wantRequests = 1
			}

			assert.Equal(t, wantRequests, requests.Load())

			if tt.wantWait > 0 {
				clk.Advance(tt.wantWait)

				_, err = read(t, store, "")
				require.Error(t, err)
				assert.EqualValues(t, 2, requests.Load())
			}
		})
	}
}

// Reads from many goroutines while the store waits send no request.
func TestGitLabStore_Get_WaitsConcurrently(t *testing.T) {
	t.Parallel()

	clk := newGateClock()
	store, fake, _ := startGitLab(t, "", httpfake.ETag, func(c *httpstore.GitLabConfig) { c.Now = clk.Now })
	fake.Put(ghFileA, []byte("x"))
	fake.Throttle(clk.Now().Add(time.Hour), 0)

	_, err := read(t, store, "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

	var (
		wg       sync.WaitGroup
		throttle atomic.Int64
	)

	for range 8 {
		wg.Go(func() {
			for range 25 {
				_, readErr := read(t, store, "")
				if assert.ErrorIs(t, readErr, httpstore.ErrHTTPRateLimited) {
					throttle.Add(1)
				}
			}
		})
	}

	wg.Wait()

	assert.EqualValues(t, 200, throttle.Load())
	assert.Len(t, fake.Requests(), 1)
}

// A redirect to the same origin is followed with the token; another origin is not asked, so the token cannot reach it.
func TestGitLabStore_Get_Redirect(t *testing.T) {
	t.Parallel()

	withToken := func(c *httpstore.GitLabConfig) { c.Token = storekit.NewSecret(glPlanted) }

	t.Run("the same origin", func(t *testing.T) {
		t.Parallel()

		store, fake, _ := startGitLab(t, "", httpfake.ETag, withToken)
		fake.Put("new.yaml", []byte("moved"))
		fake.Redirect(glOld, glFilesPath+"new%2Eyaml/raw?ref=main")

		obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: glOld, Limit: httpLimit})
		require.NoError(t, err)
		assert.Equal(t, "moved", string(obj.Bytes))

		seen := fake.Requests()
		require.Len(t, seen, 2)
		assert.Equal(t, glPlanted, seen[1].Token)
	})

	t.Run("another origin", func(t *testing.T) {
		t.Parallel()

		var other atomic.Int64

		elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { other.Add(1) }))
		t.Cleanup(elsewhere.Close)

		store, fake, _ := startGitLab(t, "", httpfake.ETag, withToken)
		fake.Redirect(glOld, elsewhere.URL+"/x")

		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: glOld, Limit: httpLimit})
		require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
		assert.Zero(t, other.Load(), "the other origin was not asked")
		assert.NotContains(t, err.Error(), glPlanted)
	})
}

// The token is in no text the store or its errors print, and no span attribute holds it.
func TestGitLabStore_NeverShowsTheToken(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	cfg := &httpstore.GitLabConfig{
		RepositorySlug: glSlug, Token: storekit.NewSecret(glPlanted), Tracing: tracing.New(provider, nil, nil),
	}
	store, fake, base := startGitLab(t, "", httpfake.ETag, func(c *httpstore.GitLabConfig) {
		c.Token, c.Tracing = cfg.Token, cfg.Tracing
	})
	fake.Put(ghFileA, []byte("x"))
	fake.RequireToken("other")

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
	require.Error(t, err)

	var logged bytes.Buffer

	slog.New(slog.NewJSONHandler(&logged, nil)).LogAttrs(
		t.Context(), slog.LevelWarn, "get failed", slog.Any("err", err), slog.Any("store", store), slog.Any("cfg", cfg),
	)

	for name, out := range map[string]string{
		"error": err.Error(), "plus": fmt.Sprintf("%+v", err),
		"the store":   fmt.Sprintf("%v %+v %#v %s", store, store, store, store),
		"the setting": fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), "log": logged.String(),
	} {
		assert.NotContains(t, out, glPlanted, name)
	}

	settings, err := cfg.StoreConfig()
	require.NoError(t, err)

	for name, out := range map[string]string{
		"settings": fmt.Sprintf("%v %+v %#v", settings, settings, settings), "headers": fmt.Sprintf("%v", settings.Headers),
	} {
		assert.NotContains(t, out, glPlanted, name)
	}

	assert.Contains(t, fmt.Sprintf("%v", store), "/api/v4/projects/acme%2Fteam%2Fflags/repository/files")

	spans := sink.Ended()
	require.Len(t, spans, 1, "one client span for the one request")

	attrs := map[string]string{}

	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
		assert.NotContains(t, kv.Value.String(), glPlanted, string(kv.Key))
	}

	assert.Equal(t, base+glFilesPath+"a%2Eyaml/raw?ref=main", attrs["url.full"])
}
