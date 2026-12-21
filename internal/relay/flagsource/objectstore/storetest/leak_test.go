package storetest_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

// bodyStore is a store over HTTP whose Get leaves the body of the answer open when leak is set, and reads and
// closes it otherwise.
type bodyStore struct {
	objectstore.NoLifecycle

	client  *http.Client
	server  *httptest.Server
	finish  chan struct{}
	content map[string][]byte
	mu      sync.Mutex
	leak    bool
}

// TestCheck_UnknownAndUnsupportedCase: a name that is not a case does not run, and says so; a case that needs a
// capability the fixture waives does not run, and is not a failure.
func TestCheck_UnknownAndUnsupportedCase(t *testing.T) {
	t.Parallel()

	failures, ran := storetest.Check("no-such-case", storetest.Fixture{})
	assert.False(t, ran)
	assert.Equal(t, []string{"no such case: no-such-case"}, failures)

	failures, ran = storetest.Check(
		"denied-is-not-retryable", storetest.Fixture{Unsupported: storetest.NewWaivers().With(storetest.CapDeny, "no")},
	)
	assert.False(t, ran)
	assert.Nil(t, failures)
}

// TestHang: a read that hangs is counted while it does, ends with its context, and a hang that was released lets
// every later read through.
func TestHang(t *testing.T) {
	t.Parallel()

	hang := storetest.NewHang()
	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan error, 1)

	go func() { done <- hang.Block(ctx) }()

	<-hang.Entered()
	assert.Equal(t, 1, hang.Active())

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	assert.Equal(t, 0, hang.Active())

	hang.Release()
	hang.Release() // twice is fine
	require.NoError(t, hang.Block(t.Context()))
}

// TestHang_ContextEndedWinsOverARelease: when the context has ended and the hang is released, Block returns the
// error of the context, every time. (select picks at random between two ready cases.)
func TestHang_ContextEndedWinsOverARelease(t *testing.T) {
	t.Parallel()

	const rounds = 200

	for range rounds {
		hang := storetest.NewHang()
		hang.Release()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		require.ErrorIs(t, hang.Block(ctx), context.Canceled)
	}
}

// TestCheckWaivers: the fixture has to declare exactly the waivers the test of the store states, each with a
// reason.
func TestCheckWaivers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		waivers     storetest.Waivers
		declared    storetest.Waivers
		name        string
		wantFailure bool
	}{
		{name: "none and none", waivers: nil, declared: nil},
		{name: "none and an empty map", waivers: nil, declared: storetest.NewWaivers()},
		{
			name: "the same",
			waivers: storetest.NewWaivers().
				With(storetest.CapHang, "a"),
			declared: storetest.NewWaivers().With(storetest.CapHang, "a"),
		},
		{
			name: "a waiver the test did not state", waivers: nil,
			declared: storetest.NewWaivers().With(storetest.CapHang, "a"), wantFailure: true,
		},
		{
			name: "a waiver the fixture dropped", waivers: storetest.NewWaivers().With(storetest.CapHang, "a"),
			declared: nil, wantFailure: true,
		},
		{
			name:     "another reason",
			waivers:  storetest.NewWaivers().With(storetest.CapHang, "a"),
			declared: storetest.NewWaivers().With(storetest.CapHang, "b"), wantFailure: true,
		},
		{
			name:     "a waiver without a reason",
			waivers:  storetest.NewWaivers().With(storetest.CapHang, ""),
			declared: storetest.NewWaivers().With(storetest.CapHang, ""), wantFailure: true,
		},
		{
			name:     "a waiver with a blank reason",
			waivers:  storetest.NewWaivers().With(storetest.CapHang, " \t"),
			declared: storetest.NewWaivers().With(storetest.CapHang, " \t"), wantFailure: true,
		},
		{
			name:     "another capability",
			waivers:  storetest.NewWaivers().With(storetest.CapHang, "a"),
			declared: storetest.NewWaivers().With(storetest.CapDeny, "a"), wantFailure: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			failures := storetest.CheckWaivers(tt.waivers, storetest.Fixture{Unsupported: tt.declared})
			assert.Equal(t, tt.wantFailure, len(failures) > 0, "%v", failures)
		})
	}
}

// TestCheck_OtherGoroutinesAreNotLeaks: only the goroutines a case causes count. One that is blocked outside any
// case, and one that carries the labels of a case of the same name in another run, do not make a store that
// leaves nothing fail.
func TestCheck_OtherGoroutinesAreNotLeaks(t *testing.T) {
	t.Parallel()

	stop := make(chan struct{})
	started := make(chan struct{}, 2)

	t.Cleanup(func() { close(stop) })

	go func() {
		started <- struct{}{}

		<-stop
	}()

	pprof.Do(t.Context(), pprof.Labels("storetest-run", "another-run", "storetest-case", "get-unconditional"),
		func(context.Context) {
			go func() {
				started <- struct{}{}

				<-stop
			}()
		})

	<-started
	<-started

	fixture, toy := toyFixture(defectNone)
	failures, ran := storetest.Check("get-unconditional", fixture)

	close(toy.release)

	assert.True(t, ran)
	assert.Empty(t, failures)
}

func newBodyStore(t *testing.T, leak bool) *bodyStore {
	t.Helper()

	store := &bodyStore{content: map[string][]byte{}, finish: make(chan struct{}), leak: leak}

	var releaseOnce sync.Once

	release := func() { releaseOnce.Do(func() { close(store.finish) }) }

	store.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		store.mu.Lock()
		body := store.content[r.URL.Path]
		store.mu.Unlock()

		if !leak {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write(body)

			return
		}

		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write(bytes.Repeat([]byte("a"), 50))
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = http.NewResponseController(w).Flush()

		<-store.finish
	}))

	transport := &http.Transport{}
	store.client = &http.Client{Transport: transport}

	// the cleanups run in reverse order: the handler is released first, then the idle connections are closed, and
	// only then does the server wait for its handlers; this holds on every exit path of the test
	t.Cleanup(store.server.Close)
	t.Cleanup(transport.CloseIdleConnections)
	t.Cleanup(release)

	return store
}

func (s *bodyStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if s.leak {
		// the request outlives the context of the case, as a store with a pool of its own does: a cancelled request
		// would close the connection and end the reader
		ctx = context.WithoutCancel(ctx)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, s.server.URL+"/"+req.Key, http.NoBody)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("new request with context: %w", err)
	}

	resp, err := s.client.Do(httpReq)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("do: %w", err)
	}

	if s.leak {
		// the answer arrived and the store goes on without reading or closing its body
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("read all: %w", err)
	}

	return objectstore.Object{Bytes: data, ETag: toyETag(data)}, nil
}

func (s *bodyStore) Put(key string, content []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.content["/"+key] = bytes.Clone(content)

	return nil
}

func (*bodyStore) Overwrite(string, []byte) error { return storetest.ErrUnsupported }

func (*bodyStore) Delete(string) error { return storetest.ErrUnsupported }

func (*bodyStore) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*bodyStore) Hang(string) (*storetest.Hang, error) {
	return nil, storetest.ErrUnsupported
}

func (*bodyStore) HangBody(string) (*storetest.Hang, error) {
	return nil, storetest.ErrUnsupported
}

func (*bodyStore) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

// TestCheck_ResponseBodies: a store that returns without closing the body of an answer leaves the connection
// reader waiting for it, which is a leak. When the body is read and closed the connection is idle, and its loops
// are not a leak (they belong to the pool of the transport, which outlives the case).
func TestCheck_ResponseBodies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		leak     bool
		wantLeak bool
	}{
		{name: "the body is left open", leak: true, wantLeak: true},
		{name: "the body is read and closed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newBodyStore(t, tt.leak)

			failures, ran := storetest.Check("get-unconditional", storetest.Fixture{Store: store, Backend: store})
			require.True(t, ran)

			if tt.wantLeak {
				assert.Contains(t, strings.Join(failures, "\n"), idLeak)

				return
			}

			assert.Empty(t, failures)
		})
	}
}

// TestCheckWithin_ALateReadIsNotAStoreThatIgnoresItsContext: the short bound of CheckWithin is for the wait after
// a cancellation. A read that reaches the backend late is not a store that ignores its context, so the wait for
// it keeps the normal bound: the read here reaches the backend after twice the short bound, and the case passes.
func TestCheckWithin_ALateReadIsNotAStoreThatIgnoresItsContext(t *testing.T) {
	t.Parallel()

	const bound = time.Second

	fixture, toy := toyFixture(defectNone)
	toy.lateEntry = make(chan struct{})

	// the property under test is a duration: the read is late by more than the short bound
	time.AfterFunc(2*bound, func() { close(toy.lateEntry) })

	failures, ran := storetest.CheckWithin("cancel-while-reading", fixture, bound)

	close(toy.release)

	assert.True(t, ran)
	assert.Empty(t, failures)
}
