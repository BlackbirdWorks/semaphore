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
		// parentFor is the deadline of the parent; zero means the parent has none.
		parentFor time.Duration
	}{
		{name: "the timeout passes", timeout: time.Nanosecond, want: context.DeadlineExceeded},
		{name: "the caller cancels", timeout: time.Hour, cancel: true, want: context.Canceled},
		{
			name: "the parent's deadline is earlier", timeout: time.Hour, parentFor: time.Nanosecond,
			want: context.DeadlineExceeded,
		},
		{
			name: "the parent's deadline is later", timeout: time.Nanosecond, parentFor: time.Hour,
			want: context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()

			if tt.parentFor > 0 {
				var stop context.CancelFunc

				parent, stop = context.WithTimeout(parent, tt.parentFor)
				defer stop()
			}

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

// A parent that has ended before the call makes a context that has ended when it is returned, with the cause of the
// parent.
func TestWithTimeoutUnboundParentEndedBefore(t *testing.T) {
	t.Parallel()

	parent, cancelParent := context.WithCancelCause(t.Context())
	cancelParent(context.DeadlineExceeded)

	ctx, cancel := ctxwait.WithTimeoutUnbound(parent, time.Hour)
	defer cancel()

	require.Error(t, ctx.Err(), "ended when returned")
	assert.ErrorIs(t, context.Cause(ctx), context.DeadlineExceeded)
}
