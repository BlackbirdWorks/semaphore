package notification_test

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// gateNotifier tells when a call started, waits for the gate or for its context, and tells how the call ended.
type gateNotifier struct {
	gate    chan struct{}
	entered chan struct{}
	ended   chan error
}

// ctxOnlyNotifier returns only when its context ends.
type ctxOnlyNotifier struct{ calls atomic.Int64 }

// gateOnlyNotifier ignores its context: it returns only when its gate is closed.
type gateOnlyNotifier struct{ gate chan struct{} }

func newGateNotifier() *gateNotifier {
	return &gateNotifier{gate: make(chan struct{}), entered: make(chan struct{}, 1), ended: make(chan error, 1)}
}

func (n *gateNotifier) Notify(ctx context.Context, _ notifier.DiffCache) error {
	n.entered <- struct{}{}

	select {
	case <-n.gate:
		n.ended <- nil
	case <-ctx.Done():
		n.ended <- context.Cause(ctx)
	}

	return nil
}

// Close lets the sends in flight finish; only when its bound passes it cancels them, and it returns once they did.
// The test runs on the fake clock of a bubble, so each step is a synchronisation point and nothing sleeps.
func TestDispatcher_Close(t *testing.T) {
	t.Parallel()

	oldCache := map[string]flagdef.Flag{}
	newCache := map[string]flagdef.Flag{"yo": &flagdef.InternalFlag{Version: new("1.0")}}

	tests := []struct {
		wantEnded error
		name      string
		release   bool
	}{
		{name: "a send that is running when Close is called is delivered, not cancelled", release: true},
		{name: "a send that hangs is cancelled when the bound passes", wantEnded: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				hook := newGateNotifier()
				svc := notification.NewDispatcher([]notifier.Notifier{hook})

				svc.Notify(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), oldCache, newCache)
				<-hook.entered

				closed := make(chan struct{})

				go func() {
					assert.NoError(t, svc.Close(t.Context()))
					close(closed)
				}()

				// Close is waiting: the send is held, its context is not cancelled and Close has not returned
				synctest.Wait()
				assert.Empty(t, hook.ended, "the send was not cancelled when Close began")

				select {
				case <-closed:
					require.FailNow(t, "Close returned while the send was running")
				default:
				}

				if tt.release {
					close(hook.gate)
				}

				// without the release, the clock moves to the bound while the test waits here
				<-closed

				require.Len(t, hook.ended, 1)
				assert.Equal(t, tt.wantEnded, <-hook.ended)
			})
		})
	}
}

// Close refuses new sends: a Notify that races it is either admitted before and then drained or cancelled within the
// bound, or sends nothing; Close always returns, and a Notify after it sends nothing.
func TestDispatcher_Close_RacingNotify(t *testing.T) {
	t.Parallel()

	newCache := map[string]flagdef.Flag{"yo": &flagdef.InternalFlag{Version: new("1.0")}}
	hook := &ctxOnlyNotifier{}
	svc := notification.NewDispatcher([]notifier.Notifier{hook}, notification.WithCloseTimeout(time.Millisecond))

	var group sync.WaitGroup

	for range 4 {
		group.Go(func() {
			for range 50 {
				svc.Notify(
					logctx.With(t.Context(), slog.New(slog.DiscardHandler)),
					map[string]flagdef.Flag{},
					newCache,
				)
			}
		})
	}

	require.NoError(t, svc.Close(t.Context())) // returns: a send admitted after the cancel pass cannot exist

	group.Wait()

	calls := hook.calls.Load()

	svc.Notify(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), map[string]flagdef.Flag{}, newCache)
	require.NoError(t, svc.Close(t.Context()))

	assert.Equal(t, calls, hook.calls.Load(), "a Notify after Close sends nothing")
}

func (n *ctxOnlyNotifier) Notify(ctx context.Context, _ notifier.DiffCache) error {
	n.calls.Add(1)
	<-ctx.Done()

	return nil
}

func (n *gateOnlyNotifier) Notify(context.Context, notifier.DiffCache) error {
	<-n.gate

	return nil
}

// A notifier that ignores its context does not hold Close past the context of the caller: the error wraps the cause
// of the context and the send stays running until the notifier returns.
func TestDispatcher_Close_ContextEnds(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hook := &gateOnlyNotifier{gate: make(chan struct{})}
		svc := notification.NewDispatcher([]notifier.Notifier{hook}, notification.WithCloseTimeout(time.Second))

		newCache := map[string]flagdef.Flag{"yo": &flagdef.InternalFlag{Version: new("1.0")}}
		svc.Notify(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), map[string]flagdef.Flag{}, newCache)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		err := svc.Close(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "1 goroutine(s) still running")

		close(hook.gate)
		synctest.Wait()
		require.NoError(t, svc.Close(t.Context()), "the send ended, so a second Close is done")
	})
}
