package exporter_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	probeMessage   = "probe"
	serviceMessage = "service"
	componentKey   = "component"
	componentValue = "exporter"
	waitBound      = 30 * time.Second
)

// loggerProbe is an exporter that hands the logger it finds in its context to the test.
type loggerProbe struct {
	got  chan *slog.Logger
	bulk bool
}

func (p *loggerProbe) IsBulk() bool { return p.bulk }

func (p *loggerProbe) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	p.got <- logctx.From(ctx)

	return nil
}

func probeEvent() *exporter.FeatureEvent {
	return exporter.NewFeatureEvent(&exporter.FeatureEventParams{
		Context:   ffcontext.NewEvaluationContext("user"),
		FlagKey:   benchFlagKey,
		Value:     "value",
		Variation: "variation",
		Failed:    false,
		Version:   "",
		Source:    "SERVER",
		Metadata:  nil,
	})
}

// The exporter gets, through its context, a child of the service logger that carries its type, on every path that
// calls it, and the service logger itself is left as it was.
func TestManager_ExporterLoggerFromContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		act      func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent])
		name     string
		interval time.Duration
		maxMem   int64
		bulk     bool
	}{
		{
			name: "periodic flush", bulk: true, interval: 5 * time.Millisecond, maxMem: 1000,
			act: func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent]) {
				t.Helper()

				mgr.Start()
				mgr.AddEvent(probeEvent())
			},
		},
		{
			name: "size-triggered flush on the goroutine of the caller", bulk: true, interval: time.Hour, maxMem: 1,
			act: func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent]) {
				t.Helper()

				mgr.AddEvent(probeEvent())
			},
		},
		{
			name: "size-triggered flush on the goroutine of the manager", bulk: true, interval: time.Hour, maxMem: 1,
			act: func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent]) {
				t.Helper()

				mgr.QueueEvents([]*exporter.FeatureEvent{probeEvent()})
			},
		},
		{
			name: "each event of a streaming exporter", bulk: false, interval: time.Hour, maxMem: 1000,
			act: func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent]) {
				t.Helper()

				mgr.AddEvent(probeEvent())
			},
		},
		{
			name: "final flush at Stop", bulk: true, interval: time.Hour, maxMem: 1000,
			act: func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent]) {
				t.Helper()

				mgr.AddEvent(probeEvent())
				require.NoError(t, mgr.Stop(t.Context()))
			},
		},
		{
			name: "final flush at Stop with a context that carries another logger", bulk: true,
			interval: time.Hour, maxMem: 1000,
			act: func(t *testing.T, mgr exporter.Manager[*exporter.FeatureEvent]) {
				t.Helper()

				mgr.AddEvent(probeEvent())
				require.NoError(t, mgr.Stop(logctx.With(t.Context(), slog.New(slog.DiscardHandler))))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, logs := slogutil.NewObserver(slog.LevelDebug)
			before := service.Handler()
			probe := &loggerProbe{bulk: tt.bulk, got: make(chan *slog.Logger, 16)}

			mgr := exporter.NewManager[*exporter.FeatureEvent](
				[]exporter.Config{{
					Exporter:         probe,
					FlushInterval:    tt.interval,
					MaxEventInMemory: tt.maxMem,
					Now:              nil,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				}},
				exporter.DefaultExporterCleanQueueInterval, service)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = mgr.Stop(context.Background()) })

			tt.act(t, mgr)

			var got *slog.Logger

			select {
			case got = <-probe.got:
			case <-time.After(waitBound):
				require.FailNow(t, "the exporter was never called")
			}

			assert.NotSame(t, service, got, "the exporter gets its own child")

			got.InfoContext(t.Context(), probeMessage)
			service.InfoContext(t.Context(), serviceMessage)

			probed := logs.FilterMessage(probeMessage).All()
			require.Len(t, probed, 1)
			assert.Equal(t, componentValue, probed[0].ContextMap()[componentKey])

			served := logs.FilterMessage(serviceMessage).All()
			require.Len(t, served, 1)
			assert.NotContains(t, served[0].ContextMap(), componentKey, "the service logger is not enriched")
			assert.Same(t, before, service.Handler())
		})
	}
}

// Two exporters on the same service logger each get their own child: the attributes of one are not seen by the other,
// and a logger that the relay enriched for one exporter keeps its attributes for that exporter only.
func TestManager_ExporterLoggersAreIndependent(t *testing.T) {
	t.Parallel()

	service, logs := slogutil.NewObserver(slog.LevelDebug)
	first := &loggerProbe{bulk: false, got: make(chan *slog.Logger, 4)}
	second := &loggerProbe{bulk: false, got: make(chan *slog.Logger, 4)}

	named := service.With(slog.String("exporter", "first"))
	mgrFirst := exporter.NewManager[*exporter.FeatureEvent](
		[]exporter.Config{{
			Exporter:         first,
			Now:              nil,
			FlushInterval:    0,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		}}, exporter.DefaultExporterCleanQueueInterval, named)
	mgrSecond := exporter.NewManager[*exporter.FeatureEvent](
		[]exporter.Config{{
			Exporter:         second,
			Now:              nil,
			FlushInterval:    0,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		}}, exporter.DefaultExporterCleanQueueInterval, service)

	t.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = mgrFirst.Stop(context.Background())
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = mgrSecond.Stop(context.Background())
	})

	mgrFirst.AddEvent(probeEvent())
	mgrSecond.AddEvent(probeEvent())

	gotFirst := <-first.got
	gotSecond := <-second.got

	gotFirst.InfoContext(t.Context(), "first")
	gotSecond.InfoContext(t.Context(), "second")

	firstRecord := logs.FilterMessage("first").All()
	secondRecord := logs.FilterMessage("second").All()

	require.Len(t, firstRecord, 1)
	require.Len(t, secondRecord, 1)

	assert.Equal(t, map[string]any{"exporter": "first", componentKey: componentValue}, firstRecord[0].ContextMap())
	assert.Equal(t, map[string]any{componentKey: componentValue}, secondRecord[0].ContextMap())
}
