package ctxwait_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

func TestWithStop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		end  func(stop chan struct{}, cancelParent, cancel context.CancelFunc)
		name string
	}{
		{name: "stop closed", end: func(stop chan struct{}, _, _ context.CancelFunc) { close(stop) }},
		{name: "parent ends", end: func(_ chan struct{}, cancelParent, _ context.CancelFunc) { cancelParent() }},
		{name: "cancel called", end: func(_ chan struct{}, _, cancel context.CancelFunc) { cancel() }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				parent, cancelParent := context.WithCancel(t.Context())
				defer cancelParent()

				stop := make(chan struct{})
				ctx, cancel := ctxwait.WithStop(parent, stop)

				defer cancel()

				require.NoError(t, ctx.Err())
				require.NoError(t, ctxwait.Sleep(ctx, time.Second), "the wait runs while nothing ends the context")

				done := make(chan error, 1)

				go func() { done <- ctxwait.Sleep(ctx, time.Hour) }()

				synctest.Wait()
				tt.end(stop, cancelParent, cancel)

				require.Error(t, <-done, "the wait ends at once")
				assert.Error(t, ctx.Err())
			})
		})
	}
}
