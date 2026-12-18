package ratelimit_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
)

type store struct {
	objectstore.NoLifecycle

	gets, lists, heads atomic.Int64
	noHead             bool
}

func (s *store) CanHead() bool { return !s.noHead }

func (s *store) Head(_ context.Context, key string) (objectstore.ListEntry, error) {
	if s.noHead {
		return objectstore.ListEntry{}, objectstore.ErrHeadUnsupported
	}

	s.heads.Add(1)

	return objectstore.ListEntry{Key: key, Marker: "m"}, nil
}

func (s *store) Get(context.Context, objectstore.GetRequest) (objectstore.Object, error) {
	s.gets.Add(1)

	return objectstore.Object{Bytes: []byte("x")}, nil
}

func (s *store) List(context.Context, objectstore.ListRequest) (objectstore.ListPage, error) {
	s.lists.Add(1)

	return objectstore.ListPage{}, nil
}

func TestWrap(t *testing.T) {
	t.Parallel()

	start := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		perSecond    int
		requests     int
		advance      time.Duration
		afterAdvance int
		wantRefused  int
		wantAfter    int
	}{
		{name: "no limit", perSecond: 0, requests: 50, wantRefused: 0},
		{name: "refused over the burst", perSecond: 5, requests: 8, wantRefused: 3},
		{name: "allowed again later", perSecond: 5, requests: 8, advance: time.Second, afterAdvance: 5,
			wantRefused: 3, wantAfter: 0},
		{name: "partly refilled", perSecond: 10, requests: 10, advance: 500 * time.Millisecond, afterAdvance: 8,
			wantRefused: 0, wantAfter: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := start
			inner := &store{}
			limited, lister := ratelimit.Wrap("c", tt.perSecond, inner, inner, func() time.Time { return now })

			refused := func(count int) int {
				got := 0

				for i := range count {
					var err error
					if i%2 == 0 {
						_, err = limited.Get(t.Context(), objectstore.GetRequest{Key: "k"})
					} else {
						_, err = lister.List(t.Context(), objectstore.ListRequest{Prefix: "p"})
					}

					if err != nil {
						require.ErrorIs(t, err, ratelimit.ErrRateLimited)

						got++
					}
				}

				return got
			}

			assert.Equal(t, tt.wantRefused, refused(tt.requests))
			assert.EqualValues(t, tt.wantRefused, limited.Refused())
			assert.Equal(t, "c", limited.Connection())
			assert.Equal(t, tt.perSecond, limited.PerSecond())

			now = now.Add(tt.advance)

			assert.Equal(t, tt.wantAfter, refused(tt.afterAdvance))
			assert.EqualValues(t, tt.wantRefused+tt.wantAfter, limited.Refused())
			wantMade := tt.requests + tt.afterAdvance - tt.wantRefused - tt.wantAfter

			assert.EqualValues(t, wantMade, inner.gets.Load()+inner.lists.Load())
		})
	}
}

// TestWrap_ClockStepsBack: a clock that steps backward neither takes tokens away nor refuses requests the bucket
// still has room for, and the bucket refills from the new time.
func TestWrap_ClockStepsBack(t *testing.T) {
	t.Parallel()

	start := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		step        time.Duration
		wantRefused int
	}{
		{name: "one second back", step: -time.Second, wantRefused: 0},
		{name: "an hour back", step: -time.Hour, wantRefused: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := start
			inner := &store{}
			limited, _ := ratelimit.Wrap("c", 5, inner, nil, func() time.Time { return now })

			// two of the five tokens are used, three are left
			for range 2 {
				_, err := limited.Get(t.Context(), objectstore.GetRequest{Key: "k"})
				require.NoError(t, err)
			}

			now = now.Add(tt.step)

			for range 3 {
				_, err := limited.Get(t.Context(), objectstore.GetRequest{Key: "k"})
				require.NoError(t, err)
			}

			assert.EqualValues(t, tt.wantRefused, limited.Refused())

			// the bucket is empty now, and refills from the stepped-back time
			_, err := limited.Get(t.Context(), objectstore.GetRequest{Key: "k"})
			require.ErrorIs(t, err, ratelimit.ErrRateLimited)

			now = now.Add(time.Second)

			_, err = limited.Get(t.Context(), objectstore.GetRequest{Key: "k"})
			require.NoError(t, err)
		})
	}
}

func TestLister_Head(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantHeads   int64
		perSecond   int
		calls       int
		wantRefused int
		wantUnsupp  int
		noHead      bool
		wantCan     bool
	}{
		{name: "counts one request", perSecond: 3, calls: 5, wantHeads: 3, wantRefused: 2, wantCan: true},
		{name: "a store without head costs nothing", noHead: true, perSecond: 1, calls: 4, wantHeads: 0,
			wantRefused: 0, wantCan: false, wantUnsupp: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
			inner := &store{noHead: tt.noHead}
			limited, lister := ratelimit.Wrap("c", tt.perSecond, inner, inner, func() time.Time { return now })

			refused, unsupported := 0, 0

			for range tt.calls {
				item, err := lister.Head(t.Context(), "k")

				switch {
				case errors.Is(err, ratelimit.ErrRateLimited):
					refused++
				case errors.Is(err, objectstore.ErrHeadUnsupported):
					unsupported++
				default:
					require.NoError(t, err)
					assert.Equal(t, "k", item.Key)
				}
			}

			assert.Equal(t, tt.wantCan, lister.CanHead())
			assert.Equal(t, tt.wantHeads, inner.heads.Load())
			assert.Equal(t, tt.wantRefused, refused)
			assert.Equal(t, tt.wantUnsupp, unsupported)
			assert.EqualValues(t, tt.wantRefused, limited.Refused())
		})
	}
}

var errClose = errors.New("close failed")

type closing struct {
	store

	closed, idled atomic.Bool
}

func (c *closing) Close(context.Context) error {
	c.closed.Store(true)

	return errClose
}

func (c *closing) CloseIdleConnections() { c.idled.Store(true) }

func TestStore_Close(t *testing.T) {
	t.Parallel()

	tests := []struct {
		inner      objectstore.ObjectStore
		name       string
		wantClosed bool
	}{
		{name: "a store that closes", inner: &closing{}, wantClosed: true},
		{name: "a store that does not", inner: &store{}, wantClosed: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limited, lister := ratelimit.Wrap("c", 5, tt.inner, nil, func() time.Time { return time.Unix(0, 0) })

			err := limited.Close(context.Background())
			limited.CloseIdleConnections()

			assert.Nil(t, lister)

			if tt.wantClosed {
				require.ErrorIs(t, err, errClose)
			} else {
				require.NoError(t, err)
			}

			if inner, ok := tt.inner.(*closing); ok {
				assert.True(t, inner.closed.Load())
				assert.True(t, inner.idled.Load())
			}
		})
	}
}
