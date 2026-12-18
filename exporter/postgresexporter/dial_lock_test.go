package postgresexporter_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
)

// gatedDial returns a Dial whose first call tells it is running and blocks until release is closed. The calls after
// the first answer at once with a second stub.
func gatedDial(first, second *stub) (dial func() (postgresexporter.Querier, error), dialing, release chan struct{}) {
	dialing, release = make(chan struct{}), make(chan struct{})

	var calls atomic.Int32

	dial = func() (postgresexporter.Querier, error) {
		if calls.Add(1) == 1 {
			close(dialing)
			<-release

			return first, nil
		}

		return second, nil
	}

	return dial, dialing, release
}

func TestExporter_CloseDoesNotWaitForTheDial(t *testing.T) {
	t.Parallel()

	first := &stub{}
	dial, dialing, release := gatedDial(first, &stub{})
	exp := &postgresexporter.Exporter{Dial: dial, Now: now, TablePrefix: "p", HourlyRetention: time.Hour}
	flushed := make(chan error, 1)

	go func() {
		flushed <- exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})
	}()

	<-dialing

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	closed := make(chan error, 1)

	go func() { closed <- exp.Close() }()

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-ctx.Done():
		close(release)
		require.FailNow(t, "Close waited for the dial")
	}

	close(release)

	require.ErrorIs(t, <-flushed, postgresexporter.ErrClosed)
	// the client the dial made after Close is not kept: it is closed
	assert.Equal(t, []string{kindClose}, first.kinds())
}

func TestExporter_TwoFlushesDialAtOnceKeepOneClient(t *testing.T) {
	t.Parallel()

	first, second := &stub{}, &stub{}
	dial, dialing, release := gatedDial(first, second)
	exp := &postgresexporter.Exporter{Dial: dial, Now: now, TablePrefix: "p", HourlyRetention: time.Hour}
	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}
	flushed := make(chan error, 1)

	go func() { flushed <- exp.Export(t.Context(), events) }()

	<-dialing

	// the second flush is not held by the first one that dials
	require.NoError(t, exp.Export(t.Context(), events))
	close(release)
	require.NoError(t, <-flushed)

	assert.Equal(t, []string{kindClose}, first.kinds(), "the client that lost the race is closed")
	assert.True(t, slices.Contains(second.kinds(), kindCommit), "the first client to be set is used")
	assert.NotContains(t, second.kinds(), kindClose)
}
