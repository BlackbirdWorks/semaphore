package notification_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
)

// gateNotifier tells when a call started, waits for the gate or for its context, and tells how the call ended.
type gateNotifier struct {
	gate    chan struct{}
	entered chan struct{}
	ended   chan error
}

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
func TestDispatcher_Close(t *testing.T) {
	t.Parallel()

	oldCache := map[string]flagdef.Flag{}
	newCache := map[string]flagdef.Flag{"yo": &flagdef.InternalFlag{Version: new("1.0")}}

	tests := []struct {
		wantEnded error
		name      string
		timeout   time.Duration
		release   bool
	}{
		{name: "a send that is running when Close is called is delivered", timeout: time.Hour, release: true},
		{
			name:      "a send that hangs is cancelled when the bound passes",
			timeout:   time.Nanosecond,
			wantEnded: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hook := newGateNotifier()
			svc := notification.NewDispatcher([]notifier.Notifier{hook}, notification.WithCloseTimeout(tt.timeout))

			svc.Notify(oldCache, newCache, slog.New(slog.DiscardHandler))
			<-hook.entered

			closed := make(chan struct{})

			go func() {
				svc.Close()
				close(closed)
			}()

			if tt.release {
				close(hook.gate)
			}

			<-closed

			require.Len(t, hook.ended, 1)
			assert.Equal(t, tt.wantEnded, <-hook.ended)
		})
	}
}
