package polling_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// repeating is a store that reads the object of its key again, as a store does when the value changes while it is read:
// each read of the key repeats itself repeats times, and ends as the store gives up when exhausted is set.
type repeating struct {
	objectstore.NoLifecycle

	inner     *memStore
	key       string
	repeats   int
	exhausted bool
}

// repeatingList is a lister that reads again in a listing, as a store does that reads the content of the keys for
// their markers: each listing repeats itself repeats times, and ends as the store gives up when exhausted is set.
type repeatingList struct {
	*memStore

	repeats   int
	exhausted bool
}

// headGivingUp is a lister whose single-key look at one key gives up on a changing value, as the Get of the same key
// does in the test below.
type headGivingUp struct {
	*memStore

	key string
}

func (r *repeating) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if req.Key == r.key {
		for range r.repeats {
			objectstore.CountReread(ctx)
		}

		if r.exhausted {
			return objectstore.Object{}, &objectstore.FetchError{
				Err: errDown, Reason: objectstore.ReasonChanging, Retryable: true,
			}
		}
	}

	obj, err := r.inner.Get(ctx, req)
	if err != nil {
		return obj, fmt.Errorf("get: %w", err)
	}

	return obj, nil
}

// The stats say how often a store repeated a read, and how often it gave up: the repeats are the early signal, the
// exhausted reads (once for each object and pass) are the old flags that stay served.
func TestSource_Stats_Rereads(t *testing.T) {
	t.Parallel()

	type want struct {
		rereads   uint64
		exhausted uint64
		failed    bool
	}

	tests := []struct {
		name      string
		repeats   int
		passes    int
		exhausted bool
		want      want
	}{
		{name: "a clean read counts nothing", passes: 1},
		{name: "repeats that end steady", repeats: 2, passes: 1, want: want{rereads: 2}},
		{name: "repeats until the store gives up", repeats: 3, passes: 1, exhausted: true, want: want{3, 1, true}},
		{name: "no retry, the first torn read gives up", passes: 1, exhausted: true, want: want{0, 1, true}},
		{name: "each pass counts its own", repeats: 2, passes: 3, exhausted: true, want: want{6, 3, true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			inner := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			store := &repeating{inner: inner, key: setsPrefix + "a.yaml", repeats: tt.repeats, exhausted: tt.exhausted}

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connSrc: {Store: store, Lister: inner}},
				Sources:  []polling.SourceSpec{sourceSpec()},
			})
			require.NoError(t, err)

			var failed bool

			for range tt.passes {
				_, passErr := pass(t, src)
				failed = failed || passErr != nil
			}

			stats := src.Stats()

			assert.Equal(t, tt.want, want{rereads: stats.Rereads, exhausted: stats.RereadsExhausted, failed: failed})
		})
	}
}

func (r *repeatingList) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	for range r.repeats {
		objectstore.CountReread(ctx)
	}

	if r.exhausted {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonChanging, Retryable: true,
		}
	}

	page, err := r.memStore.List(ctx, req)
	if err != nil {
		return page, fmt.Errorf("list: %w", err)
	}

	return page, nil
}

// The repeated reads of a listing count as the ones of a read, and a listing that gives up is an exhausted read: once
// for each pass and prefix.
func TestSource_Stats_RereadsOfAListing(t *testing.T) {
	t.Parallel()

	type want struct {
		rereads   uint64
		exhausted uint64
	}

	tests := []struct {
		name      string
		repeats   int
		passes    int
		exhausted bool
		want      want
	}{
		{name: "repeats that end steady", repeats: 2, passes: 1, want: want{rereads: 2}},
		{name: "a listing that gives up", repeats: 3, passes: 1, exhausted: true, want: want{3, 1}},
		{name: "each pass counts its own", repeats: 1, passes: 3, exhausted: true, want: want{3, 3}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			inner := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			lister := &repeatingList{memStore: inner, repeats: tt.repeats, exhausted: tt.exhausted}

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connSrc: {Store: inner, Lister: lister}},
				Sources:  []polling.SourceSpec{sourceSpec()},
			})
			require.NoError(t, err)

			for range tt.passes {
				//nolint:errcheck // test checks concurrency or faults; return error not under test
				_, _ = pass(t, src)
			}

			stats := src.Stats()

			assert.Equal(t, tt.want, want{rereads: stats.Rereads, exhausted: stats.RereadsExhausted})
		})
	}
}

func (h *headGivingUp) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	if key == h.key {
		return objectstore.ListEntry{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonChanging, Retryable: true,
		}
	}

	return h.memStore.Head(ctx, key)
}

// An object whose single-key look and whose read both give up on a changing value is one exhausted read of the pass:
// the read follows the look, and the object is counted once.
func TestSource_Stats_RereadsExhaustedOnceForTheLookAndTheRead(t *testing.T) {
	t.Parallel()

	inner := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	store := &repeating{inner: inner, key: fileA, exhausted: true}
	lister := &headGivingUp{memStore: inner, key: fileA}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{connSrc: {Store: store, Lister: lister}},
		Sources:  []polling.SourceSpec{sourceSpec()},
	})
	require.NoError(t, err)

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	_, _ = pass(t, src)

	assert.Equal(t, uint64(1), src.Stats().RereadsExhausted)
}
