package retryread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/retryread"
)

var (
	errRetry   = errors.New("retry me")
	errFatal   = errors.New("fatal")
	errStopped = errors.New("not usable")
)

func TestRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		failures     []error // the error of each attempt; nil is a success
		name         string
		wantValue    string
		wantFailed   []int
		wantRetrying []bool // for each failed attempt: another attempt follows
		retries      int
		cancelAfter  int // the attempt after which the context ends, zero for never
		beforeFailAt int // the attempt whose Before fails, zero for never
		wantAttempts int
	}{
		{
			name: "success at once", retries: 2, failures: []error{nil},
			wantAttempts: 1, wantValue: "ok",
		},
		{
			name: "one failure then success", retries: 2, failures: []error{errRetry, nil},
			wantAttempts: 2, wantFailed: []int{1}, wantRetrying: []bool{true}, wantValue: "ok",
		},
		{
			name: "fails always: one plus the retries", retries: 2,
			failures:     []error{errRetry, errRetry, errRetry, nil},
			wantAttempts: 3, wantFailed: []int{1, 2, 3}, wantRetrying: []bool{true, true, false}, wantErr: errRetry,
		},
		{
			name: "no retries configured", retries: 0, failures: []error{errRetry, nil},
			wantAttempts: 1, wantFailed: []int{1}, wantRetrying: []bool{false}, wantErr: errRetry,
		},
		{
			name: "negative retries are one attempt", retries: -3, failures: []error{errRetry, nil},
			wantAttempts: 1, wantFailed: []int{1}, wantRetrying: []bool{false}, wantErr: errRetry,
		},
		{
			name: "an error that is not retryable stops", retries: 2, failures: []error{errFatal, nil},
			wantAttempts: 1, wantFailed: []int{1}, wantRetrying: []bool{false}, wantErr: errFatal,
		},
		{
			name: "the context ends between attempts", retries: 5, failures: []error{errRetry, errRetry, nil},
			cancelAfter: 1, wantAttempts: 1, wantFailed: []int{1}, wantRetrying: []bool{false}, wantErr: errRetry,
		},
		{
			name: "before fails on the second attempt", retries: 5, failures: []error{errRetry, nil},
			beforeFailAt: 2, wantAttempts: 1, wantFailed: []int{1}, wantRetrying: []bool{true}, wantErr: errStopped,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var (
				calls    int
				before   int
				failed   []int
				retrying []bool
			)

			policy := retryread.Policy{
				Retries:   tt.retries,
				Retryable: func(err error) bool { return errors.Is(err, errRetry) },
				Before: func() error {
					before++
					if before == tt.beforeFailAt {
						return errStopped
					}

					return nil
				},
				Failed: func(attempt int, _ error, more bool) {
					failed = append(failed, attempt)
					retrying = append(retrying, more)
				},
			}

			out := ""

			attempts, err := retryread.Run(ctx, policy, func(context.Context) error {
				calls++
				if calls == tt.cancelAfter {
					cancel()
				}

				if tt.failures[calls-1] != nil {
					return tt.failures[calls-1]
				}

				out = "ok"

				return nil
			})

			assert.Equal(t, tt.wantAttempts, attempts)
			assert.Equal(t, tt.wantFailed, failed)
			assert.Equal(t, tt.wantRetrying, retrying)
			assert.Equal(t, tt.wantValue, out)

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}
