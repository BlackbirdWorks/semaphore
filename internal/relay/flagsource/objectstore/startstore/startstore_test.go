package startstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/startstore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/startbound"
)

const bound = time.Minute

// stub is a store and a lister that records the deadline of each call and blocks until its context ends.
type stub struct {
	deadlines []time.Time
	hasLimit  []bool
	closed    int
	idle      int
	mu        sync.Mutex
	block     bool
}

func (s *stub) Get(ctx context.Context, _ objectstore.GetRequest) (objectstore.Object, error) {
	return objectstore.Object{}, s.serve(ctx)
}

func (s *stub) List(ctx context.Context, _ objectstore.ListRequest) (objectstore.ListPage, error) {
	return objectstore.ListPage{}, s.serve(ctx)
}

func (s *stub) Head(ctx context.Context, _ string) (objectstore.ListEntry, error) {
	return objectstore.ListEntry{}, s.serve(ctx)
}

func (*stub) CanHead() bool { return true }

func (s *stub) Close(context.Context) error {
	s.closed++

	return nil
}

func (s *stub) CloseIdleConnections() { s.idle++ }

// serve notes the deadline of the call, and with block set waits for the end of its context.
func (s *stub) serve(ctx context.Context) error {
	deadline, ok := ctx.Deadline()

	s.mu.Lock()
	s.deadlines, s.hasLimit = append(s.deadlines, deadline), append(s.hasLimit, ok)
	s.mu.Unlock()

	if !s.block {
		return nil
	}

	<-ctx.Done()

	return fmt.Errorf("stub: %w", ctx.Err())
}

// call makes one request of a kind on the store or its lister, and returns its error.
func call(ctx context.Context, kind string, store *startstore.Store, lister *startstore.Lister) error {
	var err error

	switch kind {
	case "get":
		_, err = store.Get(ctx, objectstore.GetRequest{Key: "k"})
	case "list":
		_, err = lister.List(ctx, objectstore.ListRequest{})
	case "head":
		_, err = lister.Head(ctx, "k")
	}

	if err != nil {
		return fmt.Errorf("%s: %w", kind, err)
	}

	return nil
}

// A request that never ends is cancelled at exactly the start timeout and fails as a timeout the source can report; the
// requests before the end of the start carry the deadline, the ones after it do not.
func TestStore_StartDeadline(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"get", "list", "head"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				win := startbound.New(context.Background(), bound)

				defer win.Release()

				inner := &stub{block: true}
				store, lister := startstore.Wrap("conn", win, inner, inner)

				var logs bytes.Buffer

				ctx := logctx.With(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)))

				done := make(chan error, 1)

				go func() { done <- call(ctx, kind, store, lister) }()

				synctest.Wait()
				time.Sleep(bound - time.Nanosecond)
				synctest.Wait()
				require.Empty(t, done, "not cut before the start timeout")

				time.Sleep(time.Nanosecond)
				synctest.Wait()

				err := <-done
				require.Error(t, err)

				fetch, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "a fetch error: the source reports it and polls again")
				assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason)
				assert.True(t, fetch.Retryable)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Equal(t, begin.Add(bound), inner.deadlines[0])
				assert.Contains(t, logs.String(), "connection=conn")

				// after the deadline a request is not bound any more
				inner.block = false

				require.NoError(t, call(ctx, kind, store, lister))
				assert.False(t, inner.hasLimit[1])
			})
		})
	}
}

// After the first pull is complete a request keeps its own timeouts, and a stopped caller is no start timeout.
func TestStore_EndOfTheStartAndStoppedCaller(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		end       bool
		stop      bool
		wantLimit bool
		wantFetch bool
	}{
		{name: "open start: the request has the deadline", wantLimit: true},
		{name: "the first pull is complete", end: true},
		{name: "the caller stops: the error is the caller's own", stop: true, wantLimit: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				win := startbound.New(context.Background(), bound)

				defer win.Release()

				if tcase.end {
					win.End()
				}

				inner := &stub{block: tcase.stop}
				store, _ := startstore.Wrap("conn", win, inner, nil)
				ctx, cancel := context.WithCancel(context.Background())

				if tcase.stop {
					cancel()
				}

				defer cancel()

				_, err := store.Get(ctx, objectstore.GetRequest{Key: "k"})
				if tcase.stop {
					require.ErrorIs(t, err, context.Canceled)

					_, isFetch := errors.AsType[*objectstore.FetchError](err)
					assert.False(t, isFetch)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, tcase.wantLimit, inner.hasLimit[0])
			})
		})
	}
}

// A store with no lister has none after the wrap, and Close and CloseIdleConnections pass through.
func TestWrap_PassesThrough(t *testing.T) {
	t.Parallel()

	inner := &stub{}
	store, lister := startstore.Wrap("conn", nil, inner, nil)

	assert.Nil(t, lister)
	require.NoError(t, store.Close(t.Context()))
	store.CloseIdleConnections()
	assert.Equal(t, 1, inner.closed)
	assert.Equal(t, 1, inner.idle)

	_, withLister := startstore.Wrap("conn", nil, inner, inner)
	assert.True(t, withLister.CanHead())
}
