package kvusage_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

// gatedDial gives a Dial whose first call tells it is running and blocks until release is closed; the calls after the
// first answer at once with second.
func gatedDial(first, second kvusage.Client) (dial func() (kvusage.Client, error), dialing, release chan struct{}) {
	dialing, release = make(chan struct{}), make(chan struct{})

	var calls atomic.Int32

	dial = func() (kvusage.Client, error) {
		if calls.Add(1) == 1 {
			close(dialing)
			<-release

			return first, nil
		}

		return second, nil
	}

	return dial, dialing, release
}

func TestEngine_CloseDoesNotWaitForTheDial(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	first := newFakeClient()
	cfg := testConfig(first, now)
	dial, dialing, release := gatedDial(first, newFakeClient())
	cfg.Dial = dial

	eng := kvusage.New()
	flushed := make(chan error, 1)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-dialing

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	closed := make(chan error, 1)

	go func() { closed <- eng.Close() }()

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-ctx.Done():
		close(release)
		require.FailNow(t, "Close waited for the dial")
	}

	close(release)

	require.ErrorIs(t, <-flushed, errFakeClosed)
	assert.Equal(t, 1, first.closes, "the client the dial made after Close is closed, once")
}

func TestEngine_TwoFlushesDialAtOnceKeepOneClient(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	first, second := newFakeClient(), newFakeClient()
	cfg := testConfig(first, now)
	dial, dialing, release := gatedDial(first, second)
	cfg.Dial = dial

	eng := kvusage.New()
	flushed := make(chan error, 1)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-dialing

	// the second flush is not held by the first one that dials
	require.NoError(t, eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))))
	close(release)
	require.NoError(t, <-flushed)

	assert.Equal(t, 1, first.closes, "the client that lost the race is closed")
	assert.Zero(t, second.closes)
}
