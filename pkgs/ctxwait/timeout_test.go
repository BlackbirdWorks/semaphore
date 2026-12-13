package ctxwait_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

func TestWithTimeoutUnbound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    error
		name    string
		timeout time.Duration
		cancel  bool
	}{
		{name: "the timeout passes", timeout: time.Nanosecond, want: context.DeadlineExceeded},
		{name: "the caller cancels", timeout: time.Hour, cancel: true, want: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()

			ctx, cancel := ctxwait.WithTimeoutUnbound(parent, tt.timeout)
			defer cancel()

			_, has := ctx.Deadline()
			assert.False(t, has, "the client sees no deadline")

			if tt.cancel {
				cancelParent()
			}

			<-ctx.Done()

			require.ErrorIs(t, context.Cause(ctx), tt.want)
			require.ErrorIs(t, ctx.Err(), context.Canceled)
		})
	}
}
