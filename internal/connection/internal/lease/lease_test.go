package lease_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection/internal/lease"
)

var errUnknown = errors.New("unknown entry")

// TestDo: an entry that was retired between the lookup and the lock is skipped, and the lookup is asked
// again; the work runs once, under the lock of the live entry.
func TestDo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		retired     int
		failAfter   int
		wantLookups int
	}{
		{name: "a live entry", wantLookups: 1},
		{name: "one retired entry, then the entry that took its place", retired: 1, wantLookups: 2},
		{name: "three retired entries", retired: 3, wantLookups: 4},
		{
			name: "the entry is gone for good", retired: 1, failAfter: 1, wantErr: errUnknown, wantLookups: 2,
		},
		{name: "unknown at once", failAfter: -1, wantErr: errUnknown, wantLookups: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stale := make([]*lease.Lock, tt.retired)
			for i := range stale {
				stale[i] = &lease.Lock{}
				stale[i].Retire(nil)
			}

			live := &lease.Lock{}
			retired := make(chan struct{})
			lookups := 0

			ran := 0
			retiredDuringWork := false

			err := lease.Do(func() (*lease.Lock, error) {
				lookups++

				switch {
				case tt.failAfter == -1 || (tt.failAfter > 0 && lookups > tt.failAfter):
					return nil, errUnknown
				case lookups <= len(stale):
					return stale[lookups-1], nil
				default:
					return live, nil
				}
			}, func() {
				ran++

				// the lock is held: a retirement waits for the work, and runs once it is done
				go func() {
					live.Retire(func() { close(retired) })
				}()

				select {
				case <-retired:
					retiredDuringWork = true
				default:
				}
			})

			assert.Equal(t, tt.wantLookups, lookups)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Zero(t, ran, "the work does not run")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, 1, ran)
			assert.False(t, retiredDuringWork, "the entry was retired while the work held it")
			<-retired
		})
	}
}

// TestLock_Retire: the function runs under the lock, once the holder is done, and a retired entry is never handed
// out again.
func TestLock_Retire(t *testing.T) {
	t.Parallel()

	var lock lease.Lock

	ran := 0

	lock.Retire(func() { ran++ })
	assert.Equal(t, 1, ran)

	next := &lease.Lock{}
	lookups := 0

	var worked *lease.Lock

	err := lease.Do(func() (*lease.Lock, error) {
		lookups++

		if lookups == 1 {
			return &lock, nil
		}

		return next, nil
	}, func() { worked = next })
	require.NoError(t, err)
	assert.Same(t, next, worked)
	assert.Equal(t, 2, lookups)
}
