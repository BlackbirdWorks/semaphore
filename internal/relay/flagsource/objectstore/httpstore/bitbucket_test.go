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
	"github.com/blackbirdworks/semaphore/testhelpers/bitbucketfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	bbPlanted    = "PLANTED-BITBUCKET-TOKEN-4711"
	bbSlug       = "acme/flags"
	bbSrcPath    = "/2.0/repositories/acme/flags/src/"
	bbBranchMain = "main"
	headerLimit  = "X-Ratelimit-Limit"
	bbFlagsJSON  = "flags.json"
)

func newBitbucketStore(cfg *httpstore.BitbucketConfig) (*httpstore.Store, error) {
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

func TestBitbucketConfig_StoreConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		cfg     httpstore.BitbucketConfig
	}{
		{name: "workspace and repository", cfg: httpstore.BitbucketConfig{RepositorySlug: bbSlug}},
		{name: "bitbucket: an empty slug", cfg: httpstore.BitbucketConfig{}, wantErr: httpstore.ErrBitbucketSlug},
		{
			name:    "no repository",
			cfg:     httpstore.BitbucketConfig{RepositorySlug: "workspace"},
			wantErr: httpstore.ErrBitbucketSlug,
		},
		{
			name:    "a third part",
			cfg:     httpstore.BitbucketConfig{RepositorySlug: "a/b/c"},
			wantErr: httpstore.ErrBitbucketSlug,
		},
		{
			name:    "a parent part",
			cfg:     httpstore.BitbucketConfig{RepositorySlug: "a/.."},
			wantErr: httpstore.ErrBitbucketSlug,
		},
		{
			name:    "bitbucket: an endpoint with a query",
			cfg:     httpstore.BitbucketConfig{RepositorySlug: bbSlug, Endpoint: "https://bb.example.com?x=1"},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "credentials in the endpoint",
			cfg: httpstore.BitbucketConfig{
				RepositorySlug: bbSlug, Endpoint: "https://user:" + bbPlanted + "@bb.example.com",
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name:    "bitbucket: a cleartext endpoint on another host",
			cfg:     httpstore.BitbucketConfig{RepositorySlug: bbSlug, Endpoint: "http://bb.example.com"},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "bitbucket: a token that cannot be sent",
			cfg: httpstore.BitbucketConfig{
				RepositorySlug: bbSlug, Token: storekit.NewSecret("a\r\nX-Evil: " + bbPlanted),
			},
			wantErr: storekit.ErrHTTPHeader,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := newBitbucketStore(&tt.cfg)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), bbPlanted)
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			store.CloseIdleConnections()
		})
	}
}

// startBitbucket serves the fake and returns a store on it and the address of the server.
func startBitbucket(
	t *testing.T, prefix string, validators httpfake.Validators, mod func(*httpstore.BitbucketConfig),
) (*httpstore.Store, *bitbucketfake.Server, string) {
	t.Helper()

	fake := bitbucketfake.New(prefix, bbSlug, bbBranchMain, validators)
	srv := httptest.NewServer(fake)
	cfg := &httpstore.BitbucketConfig{RepositorySlug: bbSlug, Endpoint: srv.URL + prefix}

	if mod != nil {
		mod(cfg)
	}

	store, err := newBitbucketStore(cfg)
	require.NoError(t, err)

	t.Cleanup(func() {
		store.CloseIdleConnections()
		srv.Close()
	})

	return store, fake, srv.URL
}

// The branch is one path segment and every element of the file path another: the server reads back what was written,
// for nested directories, a space, "#", "?", "%", "+", unicode, a dot-file and an endpoint with a path prefix.
func TestBitbucketStore_Get_Request(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		prefix   string
		wantPath string
	}{
		{name: "a file", key: ghFileA, wantPath: ghFileA},
		{name: "nested directories", key: "flagsets/team/b.yaml", wantPath: "flagsets/team/b.yaml"},
		{name: "bitbucket: a space", key: "flag sets/team a.yaml", wantPath: "flag%20sets/team%20a.yaml"},
		{name: "a hash and a question mark", key: "a#b/c?d.yaml", wantPath: "a%23b/c%3Fd.yaml"},
		{name: "a percent", key: "100%/a%2Fb.yaml", wantPath: "100%25/a%252Fb.yaml"},
		{name: "a plus", key: "b+c.yaml", wantPath: "b+c.yaml"},
		{name: "unicode", key: "é/ß.yaml", wantPath: "%C3%A9/%C3%9F.yaml"},
		{name: "a dot-file", key: "dir/.bb.yaml", wantPath: "dir/.bb.yaml"},
		{name: "an endpoint with a path prefix", key: ghFileA, prefix: "/bb/api", wantPath: ghFileA},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startBitbucket(t, tt.prefix, httpfake.ETag, func(c *httpstore.BitbucketConfig) {
				c.Token = storekit.NewSecret(bbPlanted)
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
				assert.Equal(t, tt.prefix+bbSrcPath+"main/"+tt.wantPath, req.URI)
				assert.Equal(t, "acme", req.Workspace)
				assert.Equal(t, "flags", req.Repo)
				assert.Equal(t, tt.key, req.Path)
				assert.Equal(t, bbBranchMain, req.Ref)
				assert.Equal(t, "Bearer "+bbPlanted, req.Authorization)
			}

			assert.EqualValues(t, 1, fake.Counts().Bodies)
			assert.EqualValues(t, 1, fake.Counts().NotModified)
		})
	}
}

// The branch is one path segment, escaped, and no branch means main.
func TestBitbucketStore_Get_Branch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		branch   string
		wantRef  string
		wantPath string
	}{
		{name: "bitbucket: no branch means main", wantRef: bbBranchMain, wantPath: "main"},
		{name: "bitbucket: a branch with a slash", branch: "release/2", wantRef: "release/2", wantPath: "release%2F2"},
		{name: "a branch with a hash and a space", branch: "a#b c", wantRef: "a#b c", wantPath: "a%23b%20c"},
		{name: "bitbucket: a tag", branch: glTag, wantRef: glTag, wantPath: glTag},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := bitbucketfake.New("", bbSlug, tt.wantRef, httpfake.ETag)
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			store, err := newBitbucketStore(
				&httpstore.BitbucketConfig{RepositorySlug: bbSlug, Branch: tt.branch, Endpoint: srv.URL},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			fake.Put(ghFileA, []byte("x"))

			_, err = store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
			require.NoError(t, err)
			assert.Equal(t, bbSrcPath+tt.wantPath+"/a.yaml", fake.Requests()[0].URI)
			assert.Equal(t, tt.wantRef, fake.Requests()[0].Ref)
		})
	}
}

// A server that sends no validator never turns an unchanged file into a change.
func TestBitbucketStore_Get_NoValidator(t *testing.T) {
	t.Parallel()

	store, fake, _ := startBitbucket(t, "", httpfake.None, nil)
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

// A 404 is a missing file or repository, a wrong or missing token is a refusal that keeps the token out of its text.
func TestBitbucketStore_Get_Refusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup      func(f *bitbucketfake.Server)
		mod        func(c *httpstore.BitbucketConfig)
		name       string
		wantReason string
		wantMissed bool
	}{
		{
			name:       "bitbucket: a wrong token",
			setup:      func(f *bitbucketfake.Server) { f.RequireToken("other") },
			mod:        func(c *httpstore.BitbucketConfig) { c.Token = storekit.NewSecret(bbPlanted) },
			wantReason: objectstore.ReasonDenied,
		},
		{
			name:       "a private repository without a token",
			setup:      func(f *bitbucketfake.Server) { f.RequireToken("other") },
			wantReason: objectstore.ReasonDenied,
		},
		{
			name:       "bitbucket: a file that is away",
			setup:      func(f *bitbucketfake.Server) { f.Delete(ghFileA) },
			wantMissed: true,
		},
		{
			name: "a repository that does not exist", wantMissed: true,
			mod: func(c *httpstore.BitbucketConfig) { c.RepositorySlug = "acme/other" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startBitbucket(t, "", httpfake.ETag, tt.mod)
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
			assert.NotContains(t, err.Error(), bbPlanted)
		})
	}
}

// A key that is a directory answers a JSON listing: refused, and a file next to it is read.
func TestBitbucketStore_Get_Directory(t *testing.T) {
	t.Parallel()

	store, fake, _ := startBitbucket(t, "", httpfake.ETag, nil)
	fake.Put(ghFileA, []byte("x"))
	fake.Dir("flagsets")

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "flagsets", Limit: httpLimit})
	require.ErrorIs(t, err, httpstore.ErrHTTPDirectory)
	assert.Contains(t, err.Error(), `"flagsets"`)

	_, err = read(t, store, "")
	require.NoError(t, err)
}

// A 429 is a throttling answer with the wait of its Retry-After, naming the reset time; the store then sends no request
// until the reset time of the answer, and the first read after it goes out.
func TestBitbucketStore_Get_RateLimit(t *testing.T) {
	t.Parallel()

	clk := newGateClock()
	store, fake, _ := startBitbucket(t, "", httpfake.ETag, func(c *httpstore.BitbucketConfig) { c.Now = clk.Now })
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

// The headers GO Feature Flag reads (X-RateLimit-Limit as the count that remains, X-RateLimit-Reset; NearLimit is read
// and never used) and the ones of the other kinds (X-RateLimit-Remaining, Retry-After) close the store until the reset
// time; a count alone, a reset time that is past and NearLimit hold nothing.
func TestBitbucketStore_Get_RateLimitHeaders(t *testing.T) {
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
				headerRemaining: {"0"}, headerReset: {strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)},
			},
			wantWait: 5 * time.Minute,
		},
		{
			name: "a 429 with a reset time and no count", status: http.StatusTooManyRequests,
			header:   http.Header{headerReset: {strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)}},
			wantWait: 5 * time.Minute,
		},
		{
			name:   "the limit of GO Feature Flag as the count, zero, with a reset time",
			status: http.StatusTooManyRequests,
			header: http.Header{
				headerLimit: {"0"}, headerReset: {strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)},
			},
			wantWait: 5 * time.Minute,
		},
		{
			name: "the limit as the count, zero, on a 403", status: http.StatusForbidden,
			header: http.Header{
				headerLimit: {"0"}, headerReset: {strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)},
			},
			wantWait: 5 * time.Minute,
		},
		{
			name: "the limit as the count, zero, without a reset time", status: http.StatusTooManyRequests,
			header: http.Header{headerLimit: {"0"}},
		},
		{
			name: "a reset time that is past", status: http.StatusTooManyRequests,
			header: http.Header{
				headerLimit: {"0"}, headerReset: {strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)},
			},
		},
		{
			name: "near the limit alone holds nothing", status: http.StatusTooManyRequests,
			header: http.Header{"X-Ratelimit-Nearlimit": {"true"}},
		},
		{name: "a 429 without headers holds nothing", status: http.StatusTooManyRequests, header: http.Header{}},
		{
			name:     "a wait in seconds",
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
			store, err := newBitbucketStore(
				&httpstore.BitbucketConfig{RepositorySlug: bbSlug, Endpoint: srv.URL, Now: clk.Now},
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

// A redirect to the same origin (a branch name answered with the commit-pinned address) is followed with the token; the
// escapes of the address are kept; another origin is not asked, so the token cannot reach it.
func TestBitbucketStore_Get_Redirect(t *testing.T) {
	t.Parallel()

	withToken := func(c *httpstore.BitbucketConfig) { c.Token = storekit.NewSecret(bbPlanted) }

	t.Run("the same origin, to a commit", func(t *testing.T) {
		t.Parallel()

		store, fake, _ := startBitbucket(t, "", httpfake.ETag, withToken)
		fake.AddRef("0123abc")
		fake.Put("dir/new b.yaml", []byte("moved"))
		fake.Redirect(glOld, bbSrcPath+"0123abc/dir/new%20b.yaml")

		obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: glOld, Limit: httpLimit})
		require.NoError(t, err)
		assert.Equal(t, "moved", string(obj.Bytes))

		seen := fake.Requests()
		require.Len(t, seen, 2)
		assert.Equal(t, "Bearer "+bbPlanted, seen[1].Authorization)
		assert.Equal(t, "0123abc", seen[1].Ref)
		assert.Equal(t, "dir/new b.yaml", seen[1].Path)
	})

	t.Run("another origin", func(t *testing.T) {
		t.Parallel()

		var other atomic.Int64

		elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { other.Add(1) }))
		t.Cleanup(elsewhere.Close)

		store, fake, _ := startBitbucket(t, "", httpfake.ETag, withToken)
		fake.Redirect(ghFileA, elsewhere.URL+"/x")

		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
		require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
		assert.Zero(t, other.Load(), "the other origin was not asked")
		assert.NotContains(t, err.Error(), bbPlanted)
	})
}

// The token is in no text the store or its errors print, and no span attribute holds it.
func TestBitbucketStore_NeverShowsTheToken(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	cfg := &httpstore.BitbucketConfig{
		RepositorySlug: bbSlug, Token: storekit.NewSecret(bbPlanted), Tracing: tracing.New(provider, nil, nil),
	}
	store, fake, base := startBitbucket(t, "", httpfake.ETag, func(c *httpstore.BitbucketConfig) {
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
		"the error": err.Error(), "with verbs": fmt.Sprintf("%+v", err),
		"the store":   fmt.Sprintf("%v %+v %#v %s", store, store, store, store),
		"the setting": fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), "the log": logged.String(),
	} {
		assert.NotContains(t, out, bbPlanted, name)
	}

	settings, err := cfg.StoreConfig()
	require.NoError(t, err)

	for name, out := range map[string]string{
		"settings": fmt.Sprintf("%v %+v %#v", settings, settings, settings), "headers": fmt.Sprintf("%v", settings.Headers),
	} {
		assert.NotContains(t, out, bbPlanted, name)
	}

	assert.Contains(t, fmt.Sprintf("%v", store), "/2.0/repositories/acme/flags/src/main")

	spans := sink.Ended()
	require.Len(t, spans, 1, "one client span for the one request")

	attrs := map[string]string{}

	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
		assert.NotContains(t, kv.Value.String(), bbPlanted, string(kv.Key))
	}

	assert.Equal(t, base+bbSrcPath+"main/a.yaml", attrs["url.full"])
}

// GO Feature Flag reads the headers of every answer, not only the failures: a count of zero with a reset time in the
// future closes the store after a 200 too, and the first read after the reset time goes out.
func TestBitbucketStore_Get_RateLimitOnASuccess(t *testing.T) {
	t.Parallel()

	clk := newGateClock()

	var requests atomic.Int64

	reset := strconv.FormatInt(clk.Now().Add(time.Hour).Unix(), 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)

		w.Header().Set(headerLimit, "0")
		w.Header().Set(headerReset, reset)
		_, _ = w.Write([]byte("x"))
	}))
	t.Cleanup(srv.Close)

	store, err := newBitbucketStore(&httpstore.BitbucketConfig{RepositorySlug: bbSlug, Endpoint: srv.URL, Now: clk.Now})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := read(t, store, "")
	require.NoError(t, err)
	assert.Equal(t, "x", string(obj.Bytes), "the answer itself is served")

	_, err = read(t, store, "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)
	assert.EqualValues(t, 1, requests.Load(), "no request before the reset time")

	clk.Advance(time.Hour)

	obj, err = read(t, store, "")
	require.NoError(t, err)
	assert.Equal(t, "x", string(obj.Bytes))
	assert.EqualValues(t, 2, requests.Load(), "the first read after the reset time goes out")
}

// A JSON flag file is a file whatever media type it is served with. Only the paginated listing of a directory is
// refused, by its shape: no valid flag file has it, also not one with flags called values and pagelen.
func TestBitbucketStore_Get_Listing(t *testing.T) {
	t.Parallel()

	const flag = `{"variations":{"a":1,"b":2},"defaultRule":{"variation":"a"}}`

	const listing = `{"pagelen":10,"page":1,"values":[{"path":"a.yaml","type":"commit_file"},` +
		`{"path":"d","type":"commit_directory"}]}`

	tests := []struct {
		name    string
		key     string
		body    string
		wantDir bool
	}{
		{name: "a json flag file", key: bbFlagsJSON, body: `{"my-flag":` + flag + `}`},
		{
			name: "flags called values and pagelen",
			key:  bbFlagsJSON,
			body: `{"pagelen":` + flag + `,"values":` + flag + `}`,
		},
		{name: "a list called values", key: bbFlagsJSON, body: `{"pagelen":10,"values":[{"name":"x"}]}`},
		{name: "a json array", key: bbFlagsJSON, body: `[{"type":"commit_file"}]`},
		{name: "a yaml flag file", key: ghFileA, body: "my-flag:\n  variations: {a: 1}\n"},
		{name: "the listing of a directory", key: "dir.json", wantDir: true, body: listing},
		{name: "the listing of an empty directory", key: "dir.json", wantDir: true, body: `{"pagelen":10,"values":[]}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake, _ := startBitbucket(t, "", httpfake.ETag, nil)
			fake.Put(tt.key, []byte(tt.body))

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, Limit: httpLimit})

			if tt.wantDir {
				require.ErrorIs(t, err, httpstore.ErrHTTPDirectory)
				assert.Contains(t, err.Error(), tt.key)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.body, string(obj.Bytes))
		})
	}
}
