package ctxwait_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

var errParentGone = errors.New("the parent is gone")

// payload is a value that a parent context holds; its weak pointer tells whether anything still references the chain.
type payload struct{ _ [64]byte }

type payloadKey struct{}

// A timeout of zero or less has ended the context when it is returned (no timer decides it), and a parent that has
// ended gives its own cause.
func TestWithTimeoutUnboundNoTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantCause   error
		name        string
		timeout     time.Duration
		parentEnded bool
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

			// the cause of an ended parent raced with a timer on the old code, a few runs in a hundred: many
			// contexts in one row make that race show on every run
			for range 5000 {
				ctx, cancel := ctxwait.WithTimeoutUnbound(parent, tt.timeout)

				require.ErrorIs(t, ctx.Err(), context.Canceled, "ended when returned")
				require.ErrorIs(t, context.Cause(ctx), tt.wantCause)
				cancel()
			}
		})
	}
}

// ended returns a weak pointer to a value that the parent holds, once the context made from the parent has ended
// because the parent did. No reference to the parent, the context or the value leaves the function.
func ended(timeout time.Duration) weak.Pointer[payload] {
	held := &payload{}
	parent, cancelParent := context.WithCancel(context.WithValue(context.Background(), payloadKey{}, held))

	// the cancel function is not called: the parent ending is what releases the timer
	ctx, _ := ctxwait.WithTimeoutUnbound(parent, timeout)

	pointer := weak.Make(held)

	cancelParent()
	<-ctx.Done()

	return pointer
}

// A context that ended with its parent holds nothing: the timer that was to end it is stopped, so the parent, and
// what it holds, can be freed long before the timeout. (A pending timer keeps the whole chain until it fires.)
func TestWithTimeoutUnboundEndedParentFreesTheChain(t *testing.T) {
	t.Parallel()

	pointer := ended(time.Hour)

	for range 5 {
		//nolint:revive // forces GC to assert expired context timer is collected
		runtime.GC()

		if pointer.Value() == nil {
			break
		}
	}

	assert.Nil(t, pointer.Value(), "the chain of the ended context is still referenced")
}
