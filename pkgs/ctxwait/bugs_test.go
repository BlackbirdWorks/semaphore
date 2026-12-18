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

var errParentGone = errors.New("the parent is gone")

// A timeout of zero or less has ended the context when it is returned (no timer decides it), and a parent that has
// ended gives its own cause.
func TestWithTimeoutUnboundNoTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		timeout      time.Duration
		parentEnded  bool
		wantCause    error
	}{
		{name: "zero timeout, live parent", timeout: 0, wantCause: context.DeadlineExceeded},
		{name: "negative timeout, live parent", timeout: -time.Second, wantCause: context.DeadlineExceeded},
		{name: "zero timeout, ended parent", timeout: 0, parentEnded: true, wantCause: errParentGone},
		{name: "negative timeout, ended parent", timeout: -1, parentEnded: true, wantCause: errParentGone},
		{name: "a timeout, ended parent", timeout: time.Hour, parentEnded: true, wantCause: errParentGone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parent, cancelParent := context.WithCancelCause(t.Context())
			defer cancelParent(nil)

			if tt.parentEnded {
				cancelParent(errParentGone)
			}

			ctx, cancel := ctxwait.WithTimeoutUnbound(parent, tt.timeout)
			defer cancel()

			require.ErrorIs(t, ctx.Err(), context.Canceled, "ended when returned")
			assert.ErrorIs(t, context.Cause(ctx), tt.wantCause)
		})
	}
}
