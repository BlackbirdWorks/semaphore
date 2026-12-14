package storekit_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

var (
	errGrew  = errors.New("grew")
	errOther = errors.New("errOther")
)

func again(err error) bool { return errors.Is(err, errGrew) }

// The limits: unset is three retries, zero is none, and a count or a pause outside its bounds is refused.
func TestRereadLimits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retry   *int
		wantErr error
		name    string
		backoff time.Duration
		want    int
	}{
		{name: "unset", want: 3},
		{name: "zero", retry: new(0), want: 0},
		{name: "one", retry: new(1), want: 1},
		{name: "the most", retry: new(10), want: 10, backoff: 10 * time.Second},
		{name: "a pause", retry: new(2), want: 2, backoff: time.Second},
		{name: "negative", retry: new(-1), wantErr: storekit.ErrRereadOutOfBounds},
		{name: "too many", retry: new(11), wantErr: storekit.ErrRereadOutOfBounds},
		{name: "negative pause", backoff: -time.Nanosecond, wantErr: storekit.ErrRereadOutOfBounds},
		{name: "too long a pause", backoff: 10*time.Second + time.Nanosecond, wantErr: storekit.ErrRereadOutOfBounds},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := storekit.RereadLimits(tt.retry, tt.backoff)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// Reread makes one attempt and the retries that were asked for, as long as the error is worth anerrOther try, and waits
// exactly the backoff between two attempts (on fake time) and not at all when it is zero.
func TestReread(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		failWith  error
		name      string
		failures  int // the attempts that fail with the error before one succeeds; a large number fails for ever
		retries   int
		backoff   time.Duration
		wantTries int
		wantWait  time.Duration
	}{
		{name: "no retry, grows", failures: 99, retries: 0, wantTries: 1, wantErr: errGrew},
		{name: "one retry, grows", failures: 99, retries: 1, wantTries: 2, wantErr: errGrew},
		{name: "three retries, grows", failures: 99, retries: 3, wantTries: 4, wantErr: errGrew},
		{name: "success on the last attempt", failures: 3, retries: 3, wantTries: 4},
		{name: "success at once", retries: 3, wantTries: 1},
		{
			name:      "an error that is not worth a try",
			failures:  99,
			failWith:  errOther,
			retries:   3,
			wantTries: 1,
			wantErr:   errOther,
		},
		{
			name: "three retries, a pause", failures: 99, retries: 3, backoff: 2 * time.Second, wantTries: 4,
			wantWait: 6 * time.Second, wantErr: errGrew,
		},
		{
			name: "a pause and a success on the second", failures: 1, retries: 3, backoff: 5 * time.Second,
			wantTries: 2, wantWait: 5 * time.Second,
		},
		{name: "no retry, no pause", failures: 99, retries: 0, backoff: time.Second, wantTries: 1, wantErr: errGrew},
		{name: "negative retries are one attempt", failures: 99, retries: -2, wantTries: 1, wantErr: errGrew},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cause := tt.failWith
				if cause == nil {
					cause = errGrew
				}

				tries := 0
				begun := time.Now()

				var rereads atomic.Uint64

				ctx := objectstore.WithRereadCounter(t.Context(), &rereads)

				err := storekit.Reread(ctx, tt.retries, tt.backoff, again, func() error {
					tries++

					if tries <= tt.failures {
						return cause
					}

					return nil
				})

				assert.Equal(t, tt.wantTries, tries)
				assert.Equal(t, tt.wantWait, time.Since(begun))
				assert.Equal(t, uint64(tt.wantTries-1), rereads.Load(), "every attempt after the first is counted")

				if tt.wantErr == nil {
					require.NoError(t, err)

					return
				}

				require.ErrorIs(t, err, tt.wantErr)
			})
		})
	}
}

// A context that ends during the pause ends the read at once with its own cause, and no attempt follows; a deadline
// shorter than the pauses is never outlasted.
func TestReread_ContextEndsDuringThePause(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		deadline  time.Duration // zero: the context is cancelled after cancelAt
		cancelAt  time.Duration
		wantTries int
		wantWait  time.Duration
	}{
		{
			name: "cancelled in the first pause", cancelAt: time.Second, wantErr: context.Canceled, wantTries: 1,
			wantWait: time.Second,
		},
		{
			name: "cancelled in the second pause", cancelAt: 7 * time.Second, wantErr: context.Canceled, wantTries: 2,
			wantWait: 7 * time.Second,
		},
		{
			name: "a deadline inside the second pause", deadline: 9 * time.Second, wantErr: context.DeadlineExceeded,
			wantTries: 2, wantWait: 9 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				if tt.deadline > 0 {
					var stop context.CancelFunc

					ctx, stop = context.WithTimeout(ctx, tt.deadline)
					defer stop()
				} else {
					time.AfterFunc(tt.cancelAt, cancel)
				}

				tries := 0
				begun := time.Now()

				var rereads atomic.Uint64

				ctx = objectstore.WithRereadCounter(ctx, &rereads)

				err := storekit.Reread(ctx, 5, 5*time.Second, again, func() error {
					tries++

					return errGrew
				})

				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, tt.wantTries, tries)
				assert.Equal(t, tt.wantWait, time.Since(begun))
				assert.Equal(t, uint64(tt.wantTries-1), rereads.Load(), "a pause cut short counts no read")
			})
		})
	}
}
