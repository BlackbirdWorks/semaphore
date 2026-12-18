package events_test

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// Reloads and CheckTargets run on several goroutines: under -race the unguarded checks of the runtime are a data race.
func TestRuntime_ReloadAndCheckTargetsDoNotRace(t *testing.T) {
	t.Parallel()

	doc := fmt.Sprintf("exporters:\n  files: {kind: file, outputDir: %s, flushInterval: 1h}\n", t.TempDir())
	runtime := newRuntime(t, &events.RuntimeConfig{Builder: events.Builder{Secrets: bootstrap.LoadOptions{}}})

	require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))

	cfg, _ := parse(t, doc)

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			_, reloadErr := runtime.Reload(context.Background(), events.SpecsFrom(cfg))
			assert.NoError(t, reloadErr)
		})
		wg.Go(func() { _ = runtime.CheckTargets() })
	}

	wg.Wait()
}

// A reload that races the shutdown either finishes before it (its readers are closed by the shutdown) or finds the
// runtime closed: no reader of a reload is left open, and the usage store names are empty after the shutdown.
func TestRuntime_ShutdownWinsOverConcurrentReload(t *testing.T) {
	t.Parallel()

	for range 100 {
		closer := &countCloser{}
		def := lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) { return nil, closer, nil })

		runtime := events.NewRuntime(&events.RuntimeConfig{})
		require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))

		var wg sync.WaitGroup

		start := make(chan struct{})

		for range 4 {
			wg.Go(func() {
				<-start

				_, _ = runtime.Apply(context.Background(), []events.ExporterDef{def}, nil)
			})
		}

		wg.Go(func() {
			<-start

			_, err := runtime.Shutdown(context.Background())
			assert.NoError(t, err)
		})

		close(start)
		wg.Wait()

		assert.Empty(t, runtime.UsageStoreNames(), "a reader of a reload that lost the race to the shutdown was left")
	}
}

// A drain that passes its deadline cuts the run, and when the call ends because of that cut the run is stopped: the
// state never goes back from stopped to cut.
func TestNotifications_CutRunEndsStopped(t *testing.T) {
	t.Parallel()

	for range 200 {
		held := newCtxNotifier()

		notes, changes := startNotifications(
			t, &events.NotificationsConfig{QueueSize: 8, DrainTimeout: time.Nanosecond},
		)

		_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v1", held)})
		require.NoError(t, err)

		changes <- change("set", 1)

		await(t, held.entered, "the notifier to take the change")

		_, err = notes.Apply(context.Background(), nil)
		require.NoError(t, err)
		require.NoError(t, notes.WaitDrains(bounded(t)))

		assert.Equal(t, events.StateStopped, notes.Status().Notifiers[0].State)
	}
}
