package ctxwait_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

var errStop = errors.New("stopped on purpose")

func TestSleep(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		delay     time.Duration
		cancel    bool
		cause     error
		wantErr   bool
		wantIs    error
		wantError string
	}{
		{name: "the delay passes", delay: time.Nanosecond},
		{name: "a zero delay returns at once", delay: 0},
		{
			name: "a cancelled context ends the wait", delay: time.Hour, cancel: true,
			wantErr: true, wantIs: context.Canceled, wantError: "wait: context canceled",
		},
		{
			name: "the cause of the context is in the error", delay: time.Hour, cancel: true, cause: errStop,
			wantErr: true, wantIs: errStop, wantError: "wait: stopped on purpose",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancelCause(context.Background())
			t.Cleanup(func() { cancel(nil) })

			if tc.cancel {
				cancel(tc.cause)
			}

			err := ctxwait.Sleep(ctx, tc.delay)
			if !tc.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tc.wantIs)
			assert.EqualError(t, err, tc.wantError)
		})
	}
}
