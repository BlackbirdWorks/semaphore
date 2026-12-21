package stream_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

// A change broadcast after the service closed, and one that races with the close, is dropped without a panic (a send on
// a closed channel, a write to a closed connection): the broadcast of a change never ends the process.
func TestBrokers_BroadcastAfterAndDuringCloseDropsTheChange(t *testing.T) {
	t.Parallel()

	const broadcasters = 8

	brokers := map[string]func() (broadcast func(), closeBroker func()){
		"websocket broker": func() (func(), func()) {
			svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(1))
			svc.Register(newMockConn(), setA)

			return func() { svc.BroadcastFlagChanges(setA, notifier.DiffCache{}) },
				//nolint:errcheck // best-effort cleanup in test teardown
				func() { _ = svc.Close(context.Background()) }
		},
		"sse broker": func() (func(), func()) {
			svc := stream.NewSSEBroker()

			//nolint:errcheck // error ignored; test checks side effects or faults
			return func() { _ = svc.BroadcastFlagChanges(setA, notifier.DiffCache{}) },
				//nolint:errcheck // best-effort cleanup in test teardown
				func() { _ = svc.Close(context.Background()) }
		},
	}

	for name, newBroker := range brokers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broadcast, closeBroker := newBroker()

			var wg sync.WaitGroup

			for range broadcasters {
				wg.Go(func() {
					for range 50 {
						broadcast()
					}
				})
			}

			closeBroker()
			wg.Wait()

			assert.NotPanics(t, broadcast, "a change after the close is dropped")
			require.NotPanics(t, closeBroker, "a second close is harmless")
		})
	}
}
