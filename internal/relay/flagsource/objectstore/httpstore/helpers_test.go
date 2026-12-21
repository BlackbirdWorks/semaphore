package httpstore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	httpLimit        = 1 << 20
	encodingIdentity = "identity"
	headerDate       = "Date"
	etagABC          = `"abc"`
	tagETagABC       = `etag:"abc"`
)

// The keys and bodies the tests of the store use.
const (
	helloBody       = "hello"
	keyBackslash    = "a\\b"
	keyParentInside = "a/../b"
)

// httpSeen is one request that reached a test server.
type httpSeen struct {
	header http.Header
	uri    string
	method string
}

// httpLog records the requests of a test server.
type httpLog struct {
	seen []httpSeen
	mu   sync.Mutex
}

// httpWant is what a Get must give. Exactly one of the results is set.
type httpWant struct {
	// cause is an error that errors.Is must find in a failure.
	cause error
	// reason, retryable, throttled and retryAfter are the fields of the [*objectstore.FetchError].
	reason     string
	body       string
	retryAfter time.Duration
	// fetchError says that the result is a [*objectstore.FetchError].
	fetchError  bool
	retryable   bool
	throttled   bool
	notFound    bool
	notModified bool
	tooLarge    bool
}

func (l *httpLog) record(r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.seen = append(l.seen, httpSeen{uri: r.RequestURI, method: r.Method, header: r.Header.Clone()})
}

func (l *httpLog) all() []httpSeen {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]httpSeen(nil), l.seen...)
}

func (l *httpLog) count() int { return len(l.all()) }

// logged wraps the handler so that every request is recorded before it is answered.
func logged(log *httpLog, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.record(r)
		next.ServeHTTP(w, r)
	})
}

// startHTTP starts a server that closes with the test, and a log of its requests.
func startHTTP(t *testing.T, handler http.Handler) (*httptest.Server, *httpLog) {
	t.Helper()

	log := &httpLog{}
	srv := httptest.NewServer(logged(log, handler))
	t.Cleanup(srv.Close)

	return srv, log
}

// storeOn builds a store for the base URL; mod adjusts the setting. A negative MaxRedirects is the default.
func storeOn(t *testing.T, base string, mod func(*httpstore.Config)) *httpstore.Store {
	t.Helper()

	cfg := &httpstore.Config{BaseURL: base, MaxRedirects: -1, Tracing: tracing.Providers{
		TracerProvider: nil,
		MeterProvider:  nil,
		Propagator:     nil,
	},
		DialContext:      nil,
		RoundTripper:     nil,
		Headers:          nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Client:           nil,
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		CABundlePEM:      nil,
		ConnectTimeout:   0,
		HeaderTimeout:    0,
		RequestTimeout:   0,
		MaxRetryAfter:    0,
		MinTLSVersion:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false}
	if mod != nil {
		mod(cfg)
	}

	store, err := httpstore.New(cfg)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return store
}

func getHTTP(
	ctx context.Context, store *httpstore.Store, key, tag string,
) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: tag, Limit: httpLimit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

func assertHTTP(t *testing.T, want *httpWant, obj *objectstore.Object, err error) {
	t.Helper()

	switch {
	case want.notFound:
		require.ErrorIs(t, err, objectstore.ErrNotFound)
		assert.Equal(t, objectstore.Object{}, *obj)
	case want.notModified:
		require.ErrorIs(t, err, objectstore.ErrNotModified)
		assert.Equal(t, objectstore.Object{}, *obj)
	case want.tooLarge:
		require.ErrorIs(t, err, objectstore.ErrTooLarge)
		assert.Equal(t, objectstore.Object{}, *obj)
	case want.fetchError:
		fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok, "%T %v", err, err)
		assert.Equal(t, want.reason, fetchErr.Reason)
		assert.Equal(t, want.retryable, fetchErr.Retryable)
		assert.Equal(t, want.throttled, fetchErr.Throttled)
		assert.Equal(t, want.retryAfter, fetchErr.RetryAfter)
		assert.Equal(t, objectstore.Object{}, *obj)

		if want.cause != nil {
			require.ErrorIs(t, err, want.cause)
		}
	default:
		require.NoError(t, err)
		assert.Equal(t, want.body, string(obj.Bytes))
	}
}
