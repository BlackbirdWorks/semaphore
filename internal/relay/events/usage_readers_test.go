package events_test

import (
	"context"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// closeFlag is the closer of an exporter: it records that the exporter left.
type closeFlag struct{ closed atomic.Bool }

func (c *closeFlag) Close() error {
	c.closed.Store(true)

	return nil
}

// usageDef is an exporter of usage records of one entry whose reader dials through dialed when it is first read.
func usageDef(identity string, dialed *atomic.Value, closer *closeFlag) events.ExporterDef {
	built := events.NewExporterDef(&events.ExporterDefParams{
		Name:     "u",
		Kind:     "valkey",
		Identity: identity,
		Exporter: echoExporter{},
		Closer:   closer,
		Config: exporter.Config{
			Exporter:         nil,
			Now:              nil,
			FlushInterval:    0,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
	})
	built.EventType = events.EventTypeUsage
	built.Usage = &events.UsageSource{Open: func(context.Context) (usage.Store, io.Closer, error) {
		dialed.Store(identity)

		return nil, nil, assert.AnError
	}}

	return built
}

// Two reloads that overlap leave the reader of the exporter that the last of them published: the readers are
// published in the same serialised step as the exporters, so the ops routes never read through the store of an
// exporter that left.
func TestRuntime_Apply_OverlappingReloadsLeaveTheReadersOfTheirExporters(t *testing.T) {
	t.Parallel()

	runtime := events.NewRuntime(&events.RuntimeConfig{})
	changes := make(chan flagruntime.Change)

	require.NoError(t, runtime.Start(context.Background(), changes))
	shutdownOnCleanup(t, runtime)

	for round := range 200 {
		var dialed atomic.Value

		first, second := &closeFlag{}, &closeFlag{}
		idFirst, idSecond := "a"+strconv.Itoa(round), "b"+strconv.Itoa(round)
		start := make(chan struct{})

		var wg sync.WaitGroup

		for _, def := range []events.ExporterDef{usageDef(idFirst, &dialed, first), usageDef(idSecond, &dialed, second)} {
			wg.Go(func() {
				<-start

				_, err := runtime.Apply(context.Background(), []events.ExporterDef{def}, nil)
				assert.NoError(t, err)
			})
		}

		close(start)
		wg.Wait()

		winner := idFirst
		if first.closed.Load() {
			winner = idSecond
		}

		//nolint:errcheck // error ignored; test checks state, report, or logs
		_, _, _ = runtime.UsageReader(context.Background(), "u")

		assert.Equal(t, winner, dialed.Load(), "round %d: the reader belongs to the exporter that stayed", round)
	}
}

// A reload that replaces the exporter of usage records reads through the new one when it returns, and a reload that
// keeps it (same identity) keeps its reader: the route never answers from a removed exporter and never loses one that
// stays.
func TestRuntime_Apply_ReadersFollowTheExporters(t *testing.T) {
	t.Parallel()

	runtime := events.NewRuntime(&events.RuntimeConfig{})

	require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))
	shutdownOnCleanup(t, runtime)

	var dialed atomic.Value

	apply := func(identity string) {
		defs := []events.ExporterDef{usageDef(identity, &dialed, &closeFlag{})}

		_, err := runtime.Apply(context.Background(), defs, nil)
		require.NoError(t, err)
	}

	read := func() string {
		_, name, err := runtime.UsageReader(context.Background(), "")
		require.Error(t, err, "the dial of the test never connects")
		assert.Equal(t, "u", name)

		//nolint:errcheck // optional type assertion in test fake or helper
		got, _ := dialed.Load().(string)

		return got
	}

	apply("one")
	assert.Equal(t, "one", read())
	assert.Equal(t, []string{"u"}, runtime.UsageStoreNames())

	apply("two")
	assert.Equal(t, "two", read(), "after the reload the route reads through the new exporter")

	apply("two")
	assert.Equal(t, []string{"u"}, runtime.UsageStoreNames(), "an exporter that stays keeps its reader")
}
