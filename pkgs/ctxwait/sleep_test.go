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
		cause     error
		wantIs    error
		name      string
		wantError string
		delay     time.Duration
		cancel    bool
	}{
		{name: "the delay passes", delay: time.Nanosecond},
		{name: "a zero delay returns at once", delay: 0},
		{
			name: "a cancelled context ends the wait", delay: time.Hour, cancel: true,
			wantIs: context.Canceled, wantError: "wait: context canceled",
		},
		{
			name: "the cause of the context is in the error", delay: time.Hour, cancel: true, cause: errStop,
			wantIs: errStop, wantError: "wait: stopped on purpose",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancelCause(context.Background())

			t.Cleanup(func() { cancel(nil) })

			if tt.cancel {
				cancel(tt.cause)
			}

			err := ctxwait.Sleep(ctx, tt.delay)
			if tt.wantError == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantIs)
			assert.EqualError(t, err, tt.wantError)
		})
	}
}
