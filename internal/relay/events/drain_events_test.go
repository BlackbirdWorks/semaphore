package events_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/notifier"
)

// ctxNotifier is a notifier that honours its context, like the HTTP notifiers: it waits for the release, or for the
// end of its context, and reports how the call ended.
type ctxNotifier struct {
	release chan struct{}
	entered chan struct{}
	ended   chan error
}

func newCtxNotifier() *ctxNotifier {
	return &ctxNotifier{
		release: make(chan struct{}), entered: make(chan struct{}, 1), ended: make(chan error, 1),
	}
}

func (n *ctxNotifier) Notify(ctx context.Context, _ notifier.DiffCache) error {
	n.entered <- struct{}{}

	select {
	case <-n.release:
		n.ended <- nil

		return nil
	case <-ctx.Done():
		n.ended <- ctx.Err()

		return fmt.Errorf("notify: %w", ctx.Err())
	}
}

// DrainEvents gives the exporters and the notifiers one window. A pending notification is delivered inside it; one
// that hangs is cancelled through its context when the window ends, and the drain returns.
func TestRuntime_DrainEvents(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantEnded     error
		name          string
		wantDelivered uint64
		wantErrors    uint64
		releaseFirst  bool
	}{
		{name: "a pending notification is delivered inside the window", releaseFirst: true, wantDelivered: 1},
		{name: "a hung notification is cancelled at the end of the window", wantEnded: context.Canceled, wantErrors: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			managers := &managerSequence{}
			runtime := newRuntime(t, &events.RuntimeConfig{NewManager: managers.factory()})
			changes := make(chan flagruntime.Change)
			hook := newCtxNotifier()

			require.NoError(t, runtime.Start(context.Background(), changes))

			_, err := runtime.Apply(context.Background(), exporterDefs("v1"), notifierDefs("v1", hook))
			require.NoError(t, err)

			changes <- addedChange("0")

			await(t, hook.entered, "the notifier to take its change")

			window, endWindow := context.WithCancel(context.Background())
			defer endWindow()

			drained := make(chan error, 1)

			go func() {
				_, drainErr := runtime.DrainEvents(window)
				drained <- drainErr
			}()

			if tt.releaseFirst {
				close(hook.release)
			} else {
				endWindow() // the window ends while the call hangs
			}

			require.NoError(t, await(t, drained, "the drain to return"))
			assert.Equal(t, tt.wantEnded, await(t, hook.ended, "the call to end"))

			// the run records the result when the call returns: wait for the run to finish before the counters are read
			joined, endJoin := context.WithTimeout(context.Background(), wait)
			defer endJoin()

			require.NoError(t, runtime.Notifications.WaitDrains(joined))

			var status events.NotifierStatus

			for _, got := range runtime.Status().Notifiers {
				status = got
			}

			assert.Equal(t, tt.wantDelivered, status.Delivered)
			assert.Equal(t, tt.wantErrors, status.Errors)
			assert.Equal(t, uint64(0), status.InFlight, "nothing is left running")
		})
	}
}

// The notifiers drain side by side with the exporters: a notification is delivered while an exporter still holds the
// drain, and the drain returns when both are done.
func TestRuntime_DrainEvents_SideBySide(t *testing.T) {
	t.Parallel()

	managers := &managerSequence{gate: newGate(t), entered: make(chan struct{}, 1)}
	runtime := newRuntime(t, &events.RuntimeConfig{NewManager: managers.factory()})
	changes := make(chan flagruntime.Change)
	hook := newCtxNotifier()

	require.NoError(t, runtime.Start(context.Background(), changes))

	_, err := runtime.Apply(context.Background(), exporterDefs("v1"), notifierDefs("v1", hook))
	require.NoError(t, err)

	changes <- addedChange("0")

	await(t, hook.entered, "the notifier to take its change")

	drained := make(chan error, 1)

	go func() {
		_, drainErr := runtime.DrainEvents(context.Background())
		drained <- drainErr
	}()

	// the exporter is held in its close, and the notifier still delivers
	await(t, managers.entered, "the exporter to be closing")
	close(hook.release)
	require.NoError(t, await(t, hook.ended, "the notification to be delivered while the exporter drains"))

	select {
	case drainErr := <-drained:
		require.FailNow(t, "the drain returned while the exporter was still closing", "%v", drainErr)
	default:
	}

	close(managers.gate)
	require.NoError(t, await(t, drained, "the drain to return"))
}
