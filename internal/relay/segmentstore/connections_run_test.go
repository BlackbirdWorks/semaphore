package segmentstore_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// TestConnectionsRunWithTheVersionFailing: a store that fails its version reports the failure of the store through the
// binding, and the loop stops with its context.
func TestConnectionsRunWithTheVersionFailing(t *testing.T) {
	t.Parallel()

	handle := &fakeHandle{source: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})}
	handle.source.Fail(segmenttest.OpVersion, errDial)

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
		},
	})

	binding, err := conns.Bind(connCache, segment.MissingNotMember, nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)

	_, err = binding.Versioner.Version(t.Context(), segAudience)
	require.ErrorIs(t, err, errDial)

	cancel()

	select {
	case <-done:
	case <-time.After(waitFor):
		require.FailNow(t, "the loop did not stop")
	}

	assert.NoError(t, conns.Shutdown(t.Context()))
}

// A dialer that panics is a failed dial: the relay lives on, and the next dial of the loop connects.
func TestConnectionsRunAfterADialerPanics(t *testing.T) {
	t.Parallel()

	handle := &fakeHandle{source: segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})}

	var calls atomic.Int64

	conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{Kinds: testKinds(t),
		RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			connCache: func(context.Context) (segmentstore.Handle, error) {
				if calls.Add(1) == 1 {
					panic("the client constructor panics")
				}

				return handle, nil
			},
		},
	})

	_, err := conns.Bind(connCache, segment.MissingNotMember, nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(t, func() bool { return stateOf(conns, connCache) == stateConnected }, waitFor, tick)
	assert.GreaterOrEqual(t, calls.Load(), int64(2))

	cancel()

	select {
	case <-done:
	case <-time.After(waitFor):
		require.FailNow(t, "the loop did not stop")
	}

	assert.NoError(t, conns.Shutdown(t.Context()))
}
