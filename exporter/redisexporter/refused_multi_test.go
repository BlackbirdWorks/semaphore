package redisexporter_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// When the server refuses MULTI, it runs the commands of the transaction one by one. The export reports them as run, so
// it must have read their answers: it returns only after the server ran them, and the counts are in the store when it
// does. The server is held at the last command (the marker); the export must not have returned while it is held.
func TestExporter_Export_RefusedMultiWaitsForTheCommandsThatRunAlone(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, now)
	exp := &redisexporter.Exporter{Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	var (
		reached = make(chan struct{})
		release = make(chan struct{})
		once    sync.Once
		freed   sync.Once
	)

	// the first MULTI is the probe's, the second one is refused
	fake.InjectMultiReply("NOPERM User u has no permissions to run the 'multi' command", 1)
	fake.Before("SET", func() {
		once.Do(func() { close(reached) })
		<-release
	})

	free := func() { freed.Do(func() { close(release) }) }

	t.Cleanup(free)

	used := now().Add(-time.Minute)
	returned := make(chan error, 1)

	go func() { returned <- exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}) }()

	// the server reaches the marker, or the export returns without it (the commands then still run, unanswered)
	select {
	case <-reached:
		select {
		case early := <-returned:
			require.FailNow(t, "returned while held", "the export returned (%v) with the commands not run", early)
		default:
		}
	case early := <-returned:
		require.FailNow(t, "returned too early", "the export returned (%v) before the commands ran", early)
	}

	free()

	err := <-returned
	require.ErrorIs(t, err, redisexporter.ErrBatch)

	hash, _ := fake.Hash(hourKey("p", "s", used))
	assert.Equal(t, int64(5), hash["a"], "the count is in the store when the export returns")
}
