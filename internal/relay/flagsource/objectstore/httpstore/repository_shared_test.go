package httpstore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// The helpers below hold what the tests of the Bitbucket and the GitLab store assert in the same way; each test of a
// kind builds its store with the settings and the fake of the kind and hands them over.

// repositoryFake is what the fakes of a Bitbucket and a GitLab repository share.
type repositoryFake interface {
	Put(key string, data []byte)
	Throttle(reset time.Time, retryAfterSeconds int)
	Counts() httpfake.Counts
}

// assertNoValidatorMeansBytesCompare checks that a server that sends no validator never turns an unchanged file into a
// change: the same bytes are the same state, and different bytes are a new read.
func assertNoValidatorMeansBytesCompare(t *testing.T, store *httpstore.Store, fake repositoryFake) {
	t.Helper()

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

// assertRefusalOfGet reads the file and checks that a missing file or repository is [objectstore.ErrNotFound] and that
// any other refusal is a [*objectstore.FetchError] of the reason, not retryable, with the planted token out of its
// text.
func assertRefusalOfGet(t *testing.T, store *httpstore.Store, wantMissed bool, wantReason, planted string) {
	t.Helper()

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})

	if wantMissed {
		require.ErrorIs(t, err, objectstore.ErrNotFound)

		return
	}

	fetch := &objectstore.FetchError{}

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, wantReason, fetch.Reason)
	assert.False(t, fetch.Retryable)
	assert.NotContains(t, err.Error(), planted)
}

// assertRateLimitHoldsTheStore checks that a throttled answer closes the store until the reset time, that the store
// keeps to the time it was given when the server is fine again, and that the first read after the time goes out. The
// fake answers with the throttle; requests counts the requests that reached it.
func assertRateLimitHoldsTheStore(
	t *testing.T,
	store *httpstore.Store,
	fake repositoryFake,
	clk *gateClock,
	requests func() int,
) {
	t.Helper()

	fake.Put(ghFileA, []byte("x"))

	reset := clk.Now().Add(time.Hour).Truncate(time.Second)
	fake.Throttle(reset, 7)

	_, err := read(t, store, "")
	assertThrottled(t, err, "no request before "+reset.Format(time.RFC3339))

	fetch := &objectstore.FetchError{}

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, 7*time.Second, fetch.RetryAfter)

	// the server is fine again, the store keeps to the time it was given
	fake.Throttle(time.Time{}, 0)

	_, err = read(t, store, "")
	assertThrottled(t, err, "no request before "+reset.Format(time.RFC3339))
	require.Equal(t, 1, requests(), "one request reached the fake: none after the throttle")

	clk.Advance(time.Hour)

	obj, err := read(t, store, "")
	require.NoError(t, err)
	assert.Equal(t, "x", string(obj.Bytes))
	assert.Equal(t, 2, requests(), "the read after the reset time went out")
}

// statusGateRow is one answer of a server that does not serve files, and how long the store keeps closed after it.
type statusGateRow struct {
	header   http.Header
	name     string
	status   int
	wantWait time.Duration
}

// assertStatusClosesTheStore serves the row from a bare server, reads twice, and checks that the second read sent no
// request when the answer closes the store, that it did otherwise, and that the store reads again after the wait.
// newStore makes the store of a kind on the address, with the clock of the test.
func assertStatusClosesTheStore(
	t *testing.T, row statusGateRow, newStore func(address string, now func() time.Time) (*httpstore.Store, error),
) {
	t.Helper()

	var requests atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)

		maps.Copy(w.Header(), row.header)

		w.WriteHeader(row.status)
	}))
	t.Cleanup(srv.Close)

	clk := newGateClock()
	store, err := newStore(srv.URL, clk.Now)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	_, err = read(t, store, "")
	require.Error(t, err)

	_, err = read(t, store, "")
	require.Error(t, err)

	wantRequests := int64(2)
	if row.wantWait > 0 {
		wantRequests = 1
	}

	assert.Equal(t, wantRequests, requests.Load())

	if row.wantWait > 0 {
		clk.Advance(row.wantWait - time.Second)

		_, err = read(t, store, "")
		require.Error(t, err)
		assert.EqualValues(t, 1, requests.Load(), "still held a second before the reset time")

		clk.Advance(time.Second)

		_, err = read(t, store, "")
		require.Error(t, err)
		assert.EqualValues(t, 2, requests.Load())
	}
}

// recordedTracing is a tracing setup whose spans the test can read.
func recordedTracing(t *testing.T) (*tracetest.SpanRecorder, tracing.Providers) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return sink, tracing.New(provider, nil, nil)
}

// storeSettings is a setting of a kind that makes the settings of the store.
type storeSettings interface {
	StoreConfig() (*httpstore.Config, error)
}

// assertTokenNeverShown checks, after a refused read, that the planted token is in no text the store, its settings, its
// error or the log print, and in no attribute of the one client span; the text of the store names storeText, and the
// url.full of the span is wantURL.
func assertTokenNeverShown(
	t *testing.T,
	sink *tracetest.SpanRecorder,
	store *httpstore.Store,
	cfg storeSettings,
	planted, storeText, wantURL string,
) {
	t.Helper()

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
		assert.NotContains(t, out, planted, name)
	}

	settings, err := cfg.StoreConfig()
	require.NoError(t, err)

	for name, out := range map[string]string{
		"settings": fmt.Sprintf("%v %+v %#v", settings, settings, settings), "headers": fmt.Sprintf("%v", settings.Headers),
	} {
		assert.NotContains(t, out, planted, name)
	}

	assert.Contains(t, fmt.Sprintf("%v", store), storeText)

	spans := sink.Ended()
	require.Len(t, spans, 1, "one client span for the one request")

	attrs := map[string]string{}

	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
		assert.NotContains(t, kv.Value.String(), planted, string(kv.Key))
	}

	assert.Equal(t, wantURL, attrs["url.full"])
}
