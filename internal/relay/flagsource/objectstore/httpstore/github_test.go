package httpstore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
)

const (
	ghPlanted     = "PLANTED-GITHUB-TOKEN-4711"
	ghSlug        = "acme/flags"
	ghBranchMain  = "main"
	ghBranchSlash = "release/1.2"
	ghFileA       = "a.yaml"
)

// newGitHubStore is the store of the setting.
func newGitHubStore(cfg *httpstore.GitHubConfig) (*httpstore.Store, error) {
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

func TestGitHubConfig_StoreConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		cfg     httpstore.GitHubConfig
	}{
		{name: "owner and repo", cfg: httpstore.GitHubConfig{RepositorySlug: ghSlug}},
		{name: "an empty slug", cfg: httpstore.GitHubConfig{}, wantErr: httpstore.ErrGitHubSlug},
		{name: "no repo", cfg: httpstore.GitHubConfig{RepositorySlug: "acme"}, wantErr: httpstore.ErrGitHubSlug},
		{name: "no owner", cfg: httpstore.GitHubConfig{RepositorySlug: "/flags"}, wantErr: httpstore.ErrGitHubSlug},
		{name: "three parts", cfg: httpstore.GitHubConfig{RepositorySlug: "a/b/c"}, wantErr: httpstore.ErrGitHubSlug},
		{
			name: "a current segment as owner", cfg: httpstore.GitHubConfig{RepositorySlug: "./repo"},
			wantErr: httpstore.ErrGitHubSlug,
		},
		{
			name: "no repo after the slash", cfg: httpstore.GitHubConfig{RepositorySlug: "owner/"},
			wantErr: httpstore.ErrGitHubSlug,
		},
		{
			name: "no owner before the slash", cfg: httpstore.GitHubConfig{RepositorySlug: "/repo"},
			wantErr: httpstore.ErrGitHubSlug,
		},
		{
			name: "a third part", cfg: httpstore.GitHubConfig{RepositorySlug: "owner/repo/extra"},
			wantErr: httpstore.ErrGitHubSlug,
		},
		{
			name: "a current segment as repo", cfg: httpstore.GitHubConfig{RepositorySlug: "acme/."},
			wantErr: httpstore.ErrGitHubSlug,
		},
		{name: "dots and dashes", cfg: httpstore.GitHubConfig{RepositorySlug: "my-org.io/flags.v2-x_y"}},
		{
			name:    "a parent segment",
			cfg:     httpstore.GitHubConfig{RepositorySlug: "acme/.."},
			wantErr: httpstore.ErrGitHubSlug,
		},
		{
			name:    "an endpoint with a query",
			cfg:     httpstore.GitHubConfig{RepositorySlug: ghSlug, Endpoint: "https://ghe.example.com/api/v3?x=1"},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name:    "a cleartext endpoint on another host",
			cfg:     httpstore.GitHubConfig{RepositorySlug: ghSlug, Endpoint: "http://ghe.example.com/api/v3"},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a token that cannot be sent",
			cfg: httpstore.GitHubConfig{
				RepositorySlug: ghSlug,
				Token:          storekit.NewSecret(testsecret.Decode("YVxyXG5YLUV2aWw6IA==") + ghPlanted),
			},
			wantErr: storekit.ErrHTTPHeader,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := newGitHubStore(&tt.cfg)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), ghPlanted)
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			store.CloseIdleConnections()
		})
	}
}

// start serves the fake and returns a store on it.
func startGitHub(
	t *testing.T, prefix, branch string, mod func(*httpstore.GitHubConfig),
) (*httpstore.Store, *githubfake.Server, string) {
	t.Helper()

	fake := githubfake.New(prefix, ghSlug, branch)
	srv := httptest.NewServer(fake)
	cfg := &httpstore.GitHubConfig{RepositorySlug: ghSlug, Branch: branch, Endpoint: srv.URL + prefix}

	if mod != nil {
		mod(cfg)
	}

	store, err := newGitHubStore(cfg)
	require.NoError(t, err)

	t.Cleanup(func() {
		store.CloseIdleConnections()
		srv.Close()
	})

	return store, fake, srv.URL
}

func TestGitHubStore_Get_Request(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mod         func(*httpstore.GitHubConfig)
		name        string
		prefix      string
		branch      string
		wantRef     string
		wantAuth    string
		wantRawPath string
	}{
		{name: "the default branch and no token", branch: ghBranchMain, wantRef: ghBranchMain},
		{name: "no branch means main", branch: "", wantRef: ghBranchMain},
		{
			name: "a branch with a slash", branch: ghBranchSlash, wantRef: ghBranchSlash,
		},
		{
			name: "a token", branch: ghBranchMain, wantRef: ghBranchMain, wantAuth: "Bearer " + ghPlanted,
			mod: func(c *httpstore.GitHubConfig) { c.Token = storekit.NewSecret(ghPlanted) },
		},
		{name: "a tag", branch: "v1.2.3", wantRef: "v1.2.3"},
		{
			name: "a commit", branch: "4396ffe3a5b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5",
			wantRef: "4396ffe3a5b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5",
		},
		{name: "an enterprise endpoint", prefix: "/api/v3", branch: ghBranchMain, wantRef: ghBranchMain},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			serveBranch := tt.branch
			if serveBranch == "" {
				serveBranch = ghBranchMain
			}

			store, fake, _ := startGitHub(t, tt.prefix, serveBranch, func(c *httpstore.GitHubConfig) {
				c.Branch = tt.branch

				if tt.mod != nil {
					tt.mod(c)
				}
			})
			fake.Put("flagsets/team a.yaml", []byte("flags: {}"))

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "flagsets/team a.yaml", Limit: httpLimit})
			require.NoError(t, err)
			assert.Equal(t, "flags: {}", string(obj.Bytes))

			// the held tag makes the next read conditional: a 304 and no body
			_, err = store.Get(
				t.Context(), objectstore.GetRequest{Key: "flagsets/team a.yaml", ETag: obj.ETag, Limit: httpLimit},
			)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			seen := fake.Requests()
			require.Len(t, seen, 2)

			for _, req := range seen {
				assert.Equal(t, "flagsets/team a.yaml", req.Path)
				assert.Equal(t, tt.wantRef, req.Ref)
				assert.Equal(t, "ref="+url2(tt.wantRef), req.RawQuery)
				assert.Equal(t, "application/vnd.github.raw", req.Accept)
				assert.Equal(t, tt.wantAuth, req.Authorization)
			}

			assert.EqualValues(t, 1, fake.Counts().Bodies)
			assert.EqualValues(t, 1, fake.Counts().NotModified)
		})
	}
}

// url2 is the query form of a branch name.
func url2(s string) string {
	if s == ghBranchSlash {
		return "release%2F1.2"
	}

	return s
}

func TestGitHubStore_Get_RateLimit(t *testing.T) {
	t.Parallel()

	reset := clocktest.Instant().Add(10 * time.Minute)
	far := time.Unix(1_900_000_000, 0)

	tests := []struct {
		setup          func(f *githubfake.Server)
		name           string
		wantText       string
		wantAbsent     string
		wantRetryAfter time.Duration
		wantThrottled  bool
	}{
		{
			name: "no request left", setup: func(f *githubfake.Server) { f.Throttle(reset) },
			wantThrottled: true, wantText: "no request before " + reset.UTC().Format(time.RFC3339),
		},
		{
			// the text names the reset time of the server: the wait is not cut
			name: "a reset time far away", setup: func(f *githubfake.Server) { f.Throttle(far) },
			wantThrottled: true,
			wantText:      "no request before " + far.UTC().Format(time.RFC3339),
			wantAbsent:    "capped",
		},
		{
			name: "a secondary limit", setup: func(f *githubfake.Server) { f.Secondary(7) },
			wantThrottled: true, wantRetryAfter: 7 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startGitHub(t, "", ghBranchMain, nil)
			fake.Put(ghFileA, []byte("x"))
			tt.setup(fake)

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
			require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, objectstore.ReasonError, fetch.Reason)
			assert.True(t, fetch.Retryable)
			assert.Equal(t, tt.wantThrottled, fetch.Throttled)
			assert.Equal(t, tt.wantRetryAfter, fetch.RetryAfter)
			assert.Contains(t, err.Error(), tt.wantText)

			if tt.wantAbsent != "" {
				assert.NotContains(t, err.Error(), tt.wantAbsent)
			}
		})
	}
}

// A 403 that does not say the limit is used up is a refusal, a 404 is a missing file, and a 401 is a refusal.
func TestGitHubStore_Get_Refusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup      func(f *githubfake.Server)
		name       string
		wantReason string
		wantMissed bool
	}{
		{
			name:       "a wrong token",
			setup:      func(f *githubfake.Server) { f.RequireToken("other") },
			wantReason: objectstore.ReasonDenied,
		},
		{name: "a file that is away", setup: func(f *githubfake.Server) { f.Delete(ghFileA) }, wantMissed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startGitHub(
				t,
				"",
				ghBranchMain,
				func(c *httpstore.GitHubConfig) { c.Token = storekit.NewSecret(ghPlanted) },
			)
			fake.Put(ghFileA, []byte("x"))
			tt.setup(fake)

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})

			if tt.wantMissed {
				require.ErrorIs(t, err, objectstore.ErrNotFound)

				return
			}

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.False(t, fetch.Retryable)
			assert.NotContains(t, err.Error(), ghPlanted)
		})
	}
}

// A redirect to the same origin is followed with the token; a redirect to another origin is not followed, and the
// other origin sees no request at all, so the token cannot reach it.
func TestGitHubStore_Get_Redirect(t *testing.T) {
	t.Parallel()

	t.Run("the same origin", func(t *testing.T) {
		t.Parallel()

		store, fake, _ := startGitHub(
			t,
			"",
			ghBranchMain,
			func(c *httpstore.GitHubConfig) { c.Token = storekit.NewSecret(ghPlanted) },
		)
		fake.Put("new.yaml", []byte("moved"))
		fake.Redirect("old.yaml", ghContentsPath+"new.yaml?ref=main")

		obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "old.yaml", Limit: httpLimit})
		require.NoError(t, err)
		assert.Equal(t, "moved", string(obj.Bytes))

		seen := fake.Requests()
		require.Len(t, seen, 2)
		assert.Equal(t, "Bearer "+ghPlanted, seen[1].Authorization)
	})

	t.Run("another origin", func(t *testing.T) {
		t.Parallel()

		var other []http.Header

		elsewhere := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			other = append(other, r.Header.Clone())
		}))
		t.Cleanup(elsewhere.Close)

		store, fake, _ := startGitHub(
			t,
			"",
			ghBranchMain,
			func(c *httpstore.GitHubConfig) { c.Token = storekit.NewSecret(ghPlanted) },
		)
		fake.Redirect("old.yaml", elsewhere.URL+"/x")

		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "old.yaml", Limit: httpLimit})
		require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
		assert.Empty(t, other, "the other origin was not asked")
		assert.NotContains(t, err.Error(), ghPlanted)
	})
}

// The token is in no text the store or its errors print, and no span attribute holds it.
func TestGitHubStore_NeverShowsTheToken(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	cfg := &httpstore.GitHubConfig{
		RepositorySlug: ghSlug, Token: storekit.NewSecret(ghPlanted), Tracing: tracing.New(provider, nil, nil),
	}
	store, fake, base := startGitHub(t, "", ghBranchMain, func(c *httpstore.GitHubConfig) {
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
		"store": fmt.Sprintf("%v %+v %#v %s", store, store, store, store),
		"cfg":   fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), "log": logged.String(),
	} {
		assert.NotContains(t, out, ghPlanted, name)
	}

	assert.Contains(t, fmt.Sprintf("%v", store), "/repos/acme/flags/contents")

	spans := sink.Ended()
	require.Len(t, spans, 1, "one client span for the one request")

	attrs := map[string]string{}

	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
		assert.NotContains(t, kv.Value.String(), ghPlanted, string(kv.Key))
	}

	assert.Equal(t, base+"/repos/acme/flags/contents/a.yaml", attrs["url.full"])
}
