package segmentadmin_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

var errNoAnswer = errors.New("no answer")

// renewSpy is a store whose renewals the test follows: each one is reported on renewed once it has run, and a number
// of the first ones fail with no answer.
type renewSpy struct {
	segmentadmin.Store

	before  func() // runs before the renewal: another run takes the lock, say
	renewed chan struct{}
	failing int
}

// blockedSource is an input that waits for the test before it gives its only id.
type blockedSource struct {
	gate chan struct{}
	done bool
}

// panicSource is an input whose read panics.
type panicSource struct{}

func (s *renewSpy) Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	if s.before != nil {
		s.before()
	}

	held, err := s.Store.Renew(ctx, key, token, ttl)

	if s.failing > 0 {
		s.failing--
		held, err = false, errNoAnswer
	}

	select {
	case s.renewed <- struct{}{}:
	case <-ctx.Done():
	}

	return held, err
}

func (b *blockedSource) Next() (segmentadmin.Record, error) {
	if b.done {
		return segmentadmin.Record{}, io.EOF
	}

	<-b.gate

	b.done = true

	return segmentadmin.Record{ID: "a"}, nil
}

// driven is a ticker that the test drives: a tick is sent on the channel, and stops nothing.
func driven(ctx context.Context, ticks chan time.Time) context.Context {
	return segmentstest.WithTicker(ctx, func(time.Duration) (<-chan time.Time, func()) { return ticks, func() {} })
}

func tick(t *testing.T, ticks chan<- time.Time, spy *renewSpy) {
	t.Helper()

	ticks <- time.Time{}

	<-spy.renewed
}

// TestImport_keeper: the lock is renewed by time, whatever blocks the run: a source that waits for three lock lives.
func TestImport_keeper(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		wantLive    []string
		ticks       int
		failing     int
		wantRenewed int64
		steal       bool
		wantSwapped bool
	}{
		{
			name: "a blocked read of three lock lives keeps the lock", ticks: 9, wantRenewed: 9, wantSwapped: true,
			wantLive: []string{"a"},
		},
		{
			name: "a renewal without an answer is tried again at the next tick", ticks: 2, failing: 1, wantRenewed: 1,
			wantSwapped: true, wantLive: []string{"a"},
		},
		{
			name: "a stolen lock cancels the run", ticks: 1, steal: true, wantErr: segmentadmin.ErrLockLost,
			wantLive: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			spy := &renewSpy{Store: store, renewed: make(chan struct{}), failing: tt.failing}
			ticks := make(chan time.Time)

			if tt.steal {
				spy.before = func() { store.Delete(lockKey) }
			}

			src := &blockedSource{gate: make(chan struct{})}

			type result struct {
				rep *segmentadmin.Report
				err error
			}

			out := make(chan result, 1)

			go func() {
				rep, err := segmentadmin.Import(
					driven(t.Context(), ticks),
					spy,
					vipTarget(),
					src,
					&segmentadmin.ImportOptions{
						Token:       runToken,
						LockTTL:     time.Minute,
						AfterLock:   nil,
						Fingerprint: "",
						BatchSize:   0,
						TempTTL:     0,
						AllowEmpty:  false,
						Held:        false,
						DryRun:      false,
					},
				)
				out <- result{rep, err}
			}()

			for range tt.ticks {
				tick(t, ticks, spy)
			}

			close(src.gate)

			got := <-out

			require.ErrorIs(t, got.err, tt.wantErr)
			assert.Equal(t, tt.wantSwapped, got.rep.Swapped)
			assert.Equal(t, tt.wantRenewed, got.rep.Renewed)
			assert.Equal(t, tt.wantLive, store.Members(liveKey))
			assert.NotContains(t, strings.Join(store.Keys(), " "), runToken, "no temporary key is left")
		})
	}
}

// TestImport_readOnlyIsNotRetried: a read-only endpoint answers the lock once; nothing waits.
func TestImport_readOnlyIsNotRetried(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	store.ReadOnly()

	waits := 0

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	ctx := segmentstest.WithWait(t.Context(), func(context.Context, time.Duration) error {
		waits++

		return nil
	})

	_, err = segmentadmin.Import(
		ctx,
		store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       runToken,
			AfterLock:   nil,
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.ErrorIs(t, err, segmentadmin.ErrReadOnly)

	locks := 0

	for _, call := range store.Calls() {
		if strings.HasPrefix(call, "LOCK ") {
			locks++
		}
	}

	assert.Equal(t, [2]int{1, 0}, [2]int{locks, waits})
}

func (panicSource) Next() (segmentadmin.Record, error) { panic("the input failed") }

// TestImport_keeperStopsWhenTheSourcePanics: a caller that recovers a panic of the input does not leave the keeper
// renewing the lock of an abandoned run (the leak guard of this package fails for the goroutine that stays).
func TestImport_keeperStopsWhenTheSourcePanics(t *testing.T) {
	t.Parallel()

	store := admintest.New()

	assert.PanicsWithValue(t, "the input failed", func() {
		_, err := segmentadmin.Import(
			driven(t.Context(), make(chan time.Time)),
			store,
			vipTarget(),
			panicSource{},
			&segmentadmin.ImportOptions{
				Token:       runToken,
				AfterLock:   nil,
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		)
		assert.NoError(t, err)
	})
}
