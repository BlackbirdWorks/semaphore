package events_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const keyBoom = "boom"

// panicOnceManager panics for the batch that holds the key "boom" and records the others.
type panicOnceManager struct {
	*fakeManager

	panicked chan struct{}
}

// stopPanicManager is a manager whose Stop panics.
type stopPanicManager struct{ *fakeManager }

// closePanicManager is a manager whose Stop and DroppedEvents panic: the close folds the instance in its name, and the
// lock of the name must not stay held.
type closePanicManager struct{ *fakeManager }

func featureEvent(key string) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Key: key, Kind: "", ContextKind: "", UserKey: "", CreationDate: 0, Variation: "", Value: nil,
		Default: false, Version: "", Source: "", Metadata: nil,
	}
}

func (p *panicOnceManager) QueueEvents(batch []events.Event) {
	for _, event := range batch {
		if feature, ok := event.(*exporter.FeatureEvent); ok && feature.Key == keyBoom {
			close(p.panicked)

			panic("manager failed")
		}
	}

	p.fakeManager.QueueEvents(batch)
}

// TestDispatcher_ManagerPanic: a manager that panics loses that batch and is logged once, and the hand-off of the
// exporter goes on with the next batch.
func TestDispatcher_ManagerPanic(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	mgr := &panicOnceManager{
		fakeManager: &fakeManager{signal: make(chan struct{}, 8)}, panicked: make(chan struct{}),
	}
	disp := events.NewDispatcher(&events.DispatcherConfig{
		Logger:     logger,
		NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr },
	})

	require.NoError(t, disp.Start(t.Context()))

	_, err := disp.Apply(t.Context(), defs("a"))
	require.NoError(t, err)

	bound, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()

	require.True(t, disp.Collect(featureEvent(keyBoom)))

	select {
	case <-mgr.panicked:
	case <-bound.Done():
		require.Fail(t, "the manager was not called")
	}

	require.True(t, disp.Collect(featureEvent("fine")))

	select {
	case <-mgr.signal:
	case <-bound.Done():
		require.Fail(t, "the batch after the panic did not reach the manager")
	}

	var wantPanics int

	for _, entry := range logs.All() {
		if entry.Message == panicguard.Message {
			wantPanics++

			assert.Equal(t, slog.LevelError, entry.Level)
			assert.Equal(t, "event exporter hand-off", entry.ContextMap()["work"])
		}
	}

	assert.Equal(t, 1, wantPanics)
	assert.Len(t, mgr.got(), 1)

	// the lost batch is a drop an operator sees, and it is not left in the queued count for ever
	status := disp.Status()
	require.Len(t, status.Exporters, 1)
	assert.Equal(t, uint64(1), status.Exporters[0].Dropped.Overflow)
	assert.Equal(t, uint64(1), status.Exporters[0].Queued, "only the batch that the fake manager took is queued")

	_, err = disp.Shutdown(t.Context())
	require.NoError(t, err)
}

func (stopPanicManager) Stop(context.Context) error { panic("stop failed") }

// TestDispatcher_StopPanic: an exporter whose manager panics when it is stopped does not hang the shutdown or crash
// it: the close of that instance ends (its channel is closed), the panic is logged, and the shutdown returns.
func TestDispatcher_StopPanic(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	mgr := stopPanicManager{&fakeManager{signal: make(chan struct{}, 8)}}
	disp := events.NewDispatcher(&events.DispatcherConfig{
		Logger:     logger,
		NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr },
	})

	require.NoError(t, disp.Start(t.Context()))

	_, err := disp.Apply(t.Context(), defs("a"))
	require.NoError(t, err)

	bound, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()

	done := make(chan struct{})

	go func() {
		defer close(done)

		//nolint:errcheck // best-effort cleanup in test teardown
		_, _ = disp.Shutdown(bound)
	}()

	select {
	case <-done:
	case <-bound.Done():
		require.Fail(t, "the shutdown did not return after a panic of the manager")
	}

	var panics int

	for _, entry := range logs.All() {
		if entry.Message == panicguard.Message {
			panics++

			assert.Equal(t, slog.LevelError, entry.Level)
			assert.Contains(t, entry.ContextMap()["work"], "close the exporter instance")
		}
	}

	assert.Equal(t, 1, panics)
}

func (closePanicManager) Stop(context.Context) error { panic("stop failed") }

func (closePanicManager) DroppedEvents() int64 { panic("count failed") }

// TestDispatcher_DroppedCountPanicKeepsStatusReadable: a status read returns after the close of an instance whose
// manager panicked when it was asked for its drops.
func TestDispatcher_DroppedCountPanicKeepsStatusReadable(t *testing.T) {
	t.Parallel()

	mgr := closePanicManager{&fakeManager{signal: make(chan struct{}, 8)}}
	disp := events.NewDispatcher(&events.DispatcherConfig{
		Logger:     slog.New(slog.DiscardHandler),
		NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr },
	})

	require.NoError(t, disp.Start(t.Context()))

	_, err := disp.Apply(t.Context(), defs("a"))
	require.NoError(t, err)

	bound, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()

	//nolint:errcheck // best-effort cleanup in test teardown
	_, _ = disp.Shutdown(bound)

	read := make(chan events.Status, 1)

	go func() { read <- disp.Status() }()

	select {
	case status := <-read:
		assert.Len(t, status.Exporters, 1)
	case <-bound.Done():
		require.Fail(t, "the status read hangs after a panic of the manager")
	}
}
