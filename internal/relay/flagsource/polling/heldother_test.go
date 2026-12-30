package polling_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// blockedStore is a memStore whose first read ignores its context, waits to be released and then fails.
type blockedStore struct {
	*memStore

	release chan struct{}
	read    atomic.Bool
}

// hookedLister is a memStore that calls a hook before each listing.
type hookedLister struct {
	*memStore

	hook func()
}

// Get implements objectstore.ObjectStore.
func (s *blockedStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if s.read.CompareAndSwap(false, true) {
		<-s.release

		return objectstore.Object{}, &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonError}
	}

	obj, err := s.memStore.Get(ctx, req)
	if err != nil {
		return obj, fmt.Errorf("get: %w", err)
	}

	return obj, nil
}

// List implements objectstore.Lister.
func (l *hookedLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	l.hook()

	page, err := l.memStore.List(ctx, req)
	if err != nil {
		return page, fmt.Errorf("list: %w", err)
	}

	return page, nil
}

// A failure that no request of the pass made (a prefix over its limits) is another failure than a held request: the
// Refresh that the pass answers is not told that it only waits. The pass is the one of Poll, which looks at every
// source.
func TestSource_Poll_HeldAndAnotherFailure(t *testing.T) {
	t.Parallel()

	const (
		second  = "second"
		healthy = "healthy"
		prefix  = "other/"
	)

	held := &objectstore.FetchError{
		Err: errDown, Reason: objectstore.ReasonError, Retryable: true, Held: true, RetryAfter: time.Minute,
	}

	tests := []struct {
		name        string
		keys        int  // below the prefix of the second source
		third       bool // a source that works, so that the pass is not one where nothing could be listed
		wantWaiting bool
	}{
		{name: "only a hold", third: true, wantWaiting: true},
		{name: "too many keys", keys: 5},
		{name: "too many keys, with a source that works", keys: 5, third: true},
		{name: "too many flag set files", keys: 3},
		{name: "too many flag set files, with a source that works", keys: 3, third: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				one := newMemStore(nil)
				one.failList, one.failErr = true, held

				objects := map[string]string{}
				for i := range tt.keys {
					objects[prefix+string(rune('a'+i))+".yaml"] = setA
				}

				two := newMemStore(objects)
				src := newSource(t, one, func(cfg *polling.Config) {
					cfg.MaxObjects = 2
					cfg.Backends[second] = polling.Backend{Store: two, Lister: two}
					cfg.Backends[healthy] = polling.Backend{Store: newMemStore(nil), Lister: newMemStore(nil)}
					cfg.Sources = []polling.SourceSpec{
						{Connection: connSrc, Prefix: setsPrefix},
						{Connection: second, Prefix: prefix},
					}

					if tt.third {
						cfg.Sources = append(cfg.Sources, polling.SourceSpec{Connection: healthy, Prefix: setsPrefix})
					}
				})

				answer := refreshAsync(t.Context(), src)

				synctest.Wait()

				require.Error(t, src.Poll(t.Context(), make(chan flagsource.Event, 64)))

				err := <-answer
				require.Error(t, err)

				_, ok := errors.AsType[*polling.WaitingError](err)
				assert.Equal(t, tt.wantWaiting, ok, "%v", err)
			})
		})
	}
}

// A read that a pass left behind and that fails during the next one is no failure of that next pass: a Refresh that
// it answers is still told that it only waits. A read that still runs is one.
func TestSource_Poll_HeldAndAReadLeftBehind(t *testing.T) {
	t.Parallel()

	const second = "second"

	held := &objectstore.FetchError{
		Err: errDown, Reason: objectstore.ReasonError, Retryable: true, Held: true, RetryAfter: time.Minute,
	}

	tests := []struct {
		name        string
		release     bool // the read left behind fails while the second pass runs
		wantWaiting bool
	}{
		{name: "it fails in the second pass", release: true, wantWaiting: true},
		{name: "it still runs"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				var during func()

				one := &hookedLister{memStore: newMemStore(nil), hook: func() {
					if during != nil {
						during()
					}
				}}
				two := &blockedStore{
					memStore: newMemStore(map[string]string{setsPrefix + "a.yaml": setA}),
					release:  make(chan struct{}),
				}
				src := newSource(t, one.memStore, func(cfg *polling.Config) {
					cfg.Backends[connSrc] = polling.Backend{Store: one, Lister: one}
					cfg.Backends[second] = polling.Backend{Store: two, Lister: two}
					cfg.Sources = []polling.SourceSpec{
						{Connection: connSrc, Prefix: setsPrefix},
						{Connection: second, Prefix: setsPrefix},
					}
				})
				events := make(chan flagsource.Event, 64)

				// the first pass stops waiting for the read at its bound
				require.Error(t, src.Poll(t.Context(), events))

				one.failList, one.failErr = true, held
				release := sync.OnceFunc(func() { close(two.release) })

				if tt.release {
					during = func() {
						release()
						synctest.Wait()
					}
				}

				answer := refreshAsync(t.Context(), src)

				synctest.Wait()

				require.Error(t, src.Poll(t.Context(), events))

				err := <-answer
				require.Error(t, err)

				_, ok := errors.AsType[*polling.WaitingError](err)
				assert.Equal(t, tt.wantWaiting, ok, "%v", err)

				release()
			})
		})
	}
}
