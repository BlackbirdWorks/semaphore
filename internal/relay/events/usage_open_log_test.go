package events_test

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

const (
	openErrorLine = `level=ERROR msg="the usage store could not be opened" component=exporter exporter=u ` +
		`kind=valkey class=`
	reachableLine = `level=INFO msg="the usage store is reachable again" component=exporter exporter=u kind=valkey`
)

// logRuntime is a started runtime that logs to a buffer and holds the entry.
func logRuntime(
	t *testing.T, out *lockedBuffer, open func(context.Context) (usage.Store, io.Closer, error),
) *events.Runtime {
	t.Helper()

	return logRuntimeKind(t, out, "valkey", open)
}

// logRuntimeKind is [logRuntime] for an exporter of the kind.
func logRuntimeKind(
	t *testing.T, out *lockedBuffer, kind string, open func(context.Context) (usage.Store, io.Closer, error),
) *events.Runtime {
	t.Helper()

	runtime := events.NewRuntime(&events.RuntimeConfig{Logger: textLogger(out)})
	require.NoError(t, runtime.Start(t.Context(), make(chan flagruntime.Change)))
	shutdownOnCleanup(t, runtime)

	_, err := runtime.Apply(t.Context(), []events.ExporterDef{lazyDefKind(kind, "a", open)}, nil)
	require.NoError(t, err)

	return runtime
}

// A store that stays down logs when the class of the failure changes, and says when it is back.
func TestRuntime_UsageReader_OpenFailureLogsOnClassChange(t *testing.T) {
	t.Parallel()

	script := []error{
		errRefused, errRefused, errRefused, errRefused, errRefused,
		context.DeadlineExceeded, context.DeadlineExceeded,
		errRefused,
		nil,
	}

	var calls atomic.Int32

	out := &lockedBuffer{}
	runtime := logRuntime(t, out, func(context.Context) (usage.Store, io.Closer, error) {
		err := script[calls.Add(1)-1]
		if err != nil {
			return nil, nil, err
		}

		return nil, &countCloser{}, nil
	})

	read := func() error {
		_, _, err := runtime.UsageReader(t.Context(), "u")
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		return nil
	}

	for range 5 {
		require.ErrorIs(t, read(), usage.ErrStore)
	}

	assert.Equal(t, openErrorLine+"unavailable\n", out.String(), "five failures of one class are one record")

	for range 2 {
		require.ErrorIs(t, read(), usage.ErrStore)
	}

	assert.Equal(t, openErrorLine+"unavailable\n"+openErrorLine+"timeout\n", out.String(), "a new class is a record")

	require.ErrorIs(t, read(), usage.ErrStore)
	require.NoError(t, read())

	want := openErrorLine + "unavailable\n" + openErrorLine + "timeout\n" + openErrorLine + "unavailable\n" +
		reachableLine + "\n"
	assert.Equal(t, want, out.String(), "a recovery is one info record")

	require.NoError(t, read())
	assert.Equal(t, want, out.String(), "a reader that is open logs nothing more")
}

// After a recovery, a failure of a new reader logs again, and a reader that never failed says nothing when it opens.
func TestRuntime_UsageReader_OpenFailureLogsAgainAfterRecovery(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32

	out := &lockedBuffer{}
	open := func(context.Context) (usage.Store, io.Closer, error) {
		switch calls.Add(1) {
		case 1:
			return nil, &countCloser{}, nil
		default:
			return nil, nil, errRefused
		}
	}
	runtime := logRuntime(t, out, open)

	_, _, err := runtime.UsageReader(t.Context(), "u")
	require.NoError(t, err)
	assert.Empty(t, out.String(), "no failure, no record")

	_, err = runtime.Apply(t.Context(), []events.ExporterDef{lazyDef("b", open)}, nil)
	require.NoError(t, err)

	for range 3 {
		_, _, err = runtime.UsageReader(t.Context(), "u")
		require.ErrorIs(t, err, usage.ErrStore)
	}

	assert.Equal(t, openErrorLine+"unavailable\n", out.String())
}

// Readers that wait for one attempt are one record, and so are the attempts of the readers that come after it.
func TestRuntime_UsageReader_ConcurrentReadersLogOnce(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	out := &lockedBuffer{}
	runtime := logRuntime(t, out, func(context.Context) (usage.Store, io.Closer, error) {
		<-gate

		return nil, nil, errRefused
	})

	const readers = 8

	var wg sync.WaitGroup

	for range readers {
		wg.Go(func() {
			_, _, err := runtime.UsageReader(t.Context(), "u")
			assert.ErrorIs(t, err, usage.ErrStore)
		})
	}

	close(gate)
	wg.Wait()

	assert.Equal(t, openErrorLine+"unavailable\n", out.String())
}

// A dial that returns neither a client nor an error is an open error, and no goroutine calls Close on it.
func TestDialWithin_NilClientIsAnError(t *testing.T) {
	t.Parallel()

	got := events.DialWithin(t.Context(), func() (closeIface, error) {
		var none closeIface

		return none, nil
	})
	require.Error(t, got.Err)
	assert.NotErrorIs(t, got.Err, events.ErrUsageOpenPanic)
}

type closeIface interface{ Close() }

// A nil client that comes after the caller left is skipped, and a Close that panics after the caller left does not
// stop the program: the goroutine that closes ends, which the Close that was reached (or the end of the dial) shows.
func TestDialWithin_LateNilClientAndLatePanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client func(reached chan<- struct{}) closeIface
		name   string
	}{
		{name: "nil client", client: func(chan<- struct{}) closeIface { return nil }},
		{name: "close panics", client: func(reached chan<- struct{}) closeIface {
			return panicCloser{reached: reached}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			release := make(chan struct{})
			reached := make(chan struct{})
			finished := make(chan struct{})

			got := events.DialWithin(ctx, func() (closeIface, error) {
				defer close(finished)

				<-release

				return tt.client(reached), nil
			})
			require.ErrorIs(t, got.Err, context.Canceled)
			close(release)

			bound, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()

			wait := finished
			if tt.name == "close panics" {
				wait = reached
			}

			select {
			case <-wait:
			case <-bound.Done():
				require.Fail(t, "the late client was not handled")
			}
		})
	}
}

type panicCloser struct{ reached chan<- struct{} }

func (c panicCloser) Close() {
	close(c.reached)
	panic("close")
}
