package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// panicExporter panics, with a value that carries a secret, each time it exports.
type panicExporter struct {
	called chan struct{}
	calls  atomic.Int64
}

// passingExporter lets a second pass on the clock in every export.
type passingExporter struct {
	*nopExporter

	ctl *clocktest.Control
}

func (*panicExporter) IsBulk() bool { return true }

func (p *panicExporter) Export(context.Context, []exporter.ExportableEvent) error {
	p.calls.Add(1)

	select {
	case p.called <- struct{}{}:
	default:
	}

	panic("CANARY-PANIC-VALUE: https://hook.example/CANARY-PANIC-TOKEN")
}

// TestExporterPanicIsRecoveredByTheEngineManager runs an exporter that panics under the real engine manager,
// which flushes in a goroutine of its own where a panic would end the process: the flush is treated as failed,
// counted as the class panic, and logged once with the type of the value only.
func TestExporterPanicIsRecoveredByTheEngineManager(t *testing.T) {
	t.Parallel()

	rec, lines := newLogRecorder()
	sink := &panicExporter{called: make(chan struct{}, 8)}

	newManager, tap := tapped()
	disp := newDispatcher(t, &events.DispatcherConfig{NewManager: newManager, Logger: slog.New(rec)})
	require.NoError(t, disp.Start(context.Background()))

	_, err := disp.Apply(context.Background(), []events.ExporterDef{
		// one event is enough to start a flush
		events.NewExporterDef(&events.ExporterDefParams{
			Name:     "a",
			Kind:     kindFile,
			Identity: "v1",
			Exporter: sink,
			Closer:   nil,
			Config: exporter.Config{
				FlushInterval:    time.Hour,
				MaxEventInMemory: 1,
				Exporter:         nil,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			},
		}),
	})
	require.NoError(t, err)

	require.True(t, disp.Collect(ev(0)))
	await(t, tap, "the event to reach the manager")
	await(t, sink.called, "the first flush")

	require.True(t, disp.Collect(ev(1)))
	await(t, tap, "the second event to reach the manager")

	report, err := disp.Shutdown(bounded(t))
	require.NoError(t, err)

	status := disp.Status()
	got := statusOf(t, &status, "a")

	assert.GreaterOrEqual(t, sink.calls.Load(), int64(2), "the exporter was called by the flush and by the final flush")
	assert.Equal(t, uint64(max(sink.calls.Load(), 0)), got.FlushFailures, "every call failed")
	assert.Equal(t, events.ErrorPanic, got.LastError)
	assert.Zero(t, got.Exported)
	assert.Equal(t, uint64(2), got.Dropped.Drain, "the events no flush could deliver")
	assert.Equal(t, int64(2), report.Undelivered)
	assertExporterAccounting(t, &status, "after the panics")

	var panics []string

	all := strings.Join(lines(), "\n")

	for _, line := range lines() {
		if strings.Contains(line, "the flush is treated as failed") {
			panics = append(panics, line)
		}
	}

	require.Len(t, panics, 1, "logged once per instance, though the exporter panicked at least twice")
	assert.Contains(t, panics[0], "type=string")
	assert.NotContains(t, all, "CANARY-PANIC", "the value of a panic can carry a secret")
}

// TestDefinitionsPrintNoSecret checks that a definition, or the exporter or notifier it holds, prints the
// redaction marker or a summary with every verb and as a slog value.
func TestDefinitionsPrintNoSecret(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, connections+`exporters:
  hook: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}}
notifiers:
  chat: {kind: slack, webhookUrl: {fromEnv: URL}}
`, map[string]string{envURL: "https://hook.example/CANARY-URL-0001", envSecret(): "CANARY-SECRET-0002"})

	exporters, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	notifiers, err := events.Builder{Secrets: opts}.Notifiers(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	values := map[string]any{
		"exporter def":         exporters[0],
		"exporter def pointer": &exporters[0],
		"exporter wrapper":     exporters[0].Config.Exporter,
		"exporter inner":       exporters[0].Inner,
		"exporter config":      exporters[0].Config,
		"notifier def":         notifiers[0],
		"notifier def pointer": &notifiers[0],
		"notifier inner":       notifiers[0].Notifier,
		"slice of defs":        exporters,
	}

	for name, value := range values {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
				out := fmt.Sprintf(format, value)

				assert.NotContains(t, out, "CANARY", "%s of %s", format, name)
			}

			var sb strings.Builder

			logger := slog.New(slog.NewTextHandler(&sb, nil))
			logger.LogAttrs(context.Background(), slog.LevelInfo, "value", slog.Any("v", value))
			assert.NotContains(t, sb.String(), "CANARY", "slog of %s", name)
		})
	}

	assert.Equal(t, "ExporterDef{name=hook kind=webhook}", exporters[0].String())
	assert.Equal(t, exporters[0].String(), fmt.Sprintf("%#v", &exporters[0]))
	assert.NotContains(t, exporters[0].String(), exporters[0].Identity[:8])
	assert.NotContains(t, fmt.Sprintf("%+v", exporters[0]), "CANARY", "printed by value")
	assert.Equal(t, "NotifierDef{name=chat kind=slack}", notifiers[0].String())
	assert.NotContains(t, notifiers[0].String(), notifiers[0].Identity[:8])
	assert.Equal(t, bootstrap.RedactedValue, exporters[0].Inner.String())
}

// TestRuntimeReloadIsAtomicAcrossBothSides closes the notifier side and reloads: nothing changes on the exporter
// side either.
func TestRuntimeReloadIsAtomicAcrossBothSides(t *testing.T) {
	t.Parallel()

	cfg, opts := parse(t, "exporters:\n  e: {kind: log}\nnotifiers:\n  n: {kind: slack, webhookUrl: {fromEnv: URL}}\n")
	runtime := newRuntime(t, &events.RuntimeConfig{Builder: events.Builder{Secrets: opts}})

	require.NoError(t, runtime.Start(context.Background(), nil))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _, _ = runtime.Shutdown(canceled()) })

	// only the notifier side is closed
	require.NoError(t, runtime.Notifications.Shutdown(bounded(t)))

	_, err := runtime.Reload(context.Background(), events.SpecsFrom(cfg))
	require.ErrorIs(t, err, events.ErrClosed)
	assert.Empty(t, runtime.Status().Exporters, "the exporter side was not changed")
	assert.False(t, runtime.Collect(ev(1)), "and still has no exporter")
}

// TestRuntimeContextEndsBothSides checks that the end of the context given to Start shuts both sides down.
func TestRuntimeContextEndsBothSides(t *testing.T) {
	t.Parallel()

	runtime := newRuntime(t, &events.RuntimeConfig{})
	ctx, cancel := context.WithCancel(context.Background())

	require.NoError(t, runtime.Start(ctx, nil), "a nil channel: no changes are consumed, the notifications still end")

	cancel()
	await(t, runtime.Dispatcher.Done(), "the dispatcher to shut down")
	await(t, runtime.Notifications.Done(), "the notifications to shut down")

	_, err := runtime.Reload(context.Background(), events.Specs{})
	require.ErrorIs(t, err, events.ErrClosed)
}

func TestDropsTotal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		drops events.Drops
		want  uint64
	}{
		{name: "none", want: 0},
		{
			name:  "one of each",
			drops: events.Drops{QueueFull: 1, Shutdown: 2, NoExporter: 4, Overflow: 8, Drain: 16},
			want:  31,
		},
		{name: "one reason", drops: events.Drops{Overflow: 7}, want: 7},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.drops.Total())
		})
	}
}

// TestFlushDurationIsMeasuredWithTheClock checks the duration of a flush against the clock: the clock of the package is
// one static instant, so the test runs in a child process that holds the clock, and the exporter lets one second pass
// in the flush. The flush lasts that second.
func TestFlushDurationIsMeasuredWithTheClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		runFlushDuration(t, ctl)
	})
}

func (p *passingExporter) Export(ctx context.Context, batch []exporter.ExportableEvent) error {
	p.ctl.StepElapsed(time.Second)

	return p.nopExporter.Export(ctx, batch)
}

func runFlushDuration(t *testing.T, ctl *clocktest.Control) {
	t.Helper()

	sink := &passingExporter{nopExporter: &nopExporter{}, ctl: ctl}
	disp := newDispatcher(t, &events.DispatcherConfig{})
	require.NoError(t, disp.Start(context.Background()))

	_, err := disp.Apply(context.Background(), []events.ExporterDef{
		events.NewExporterDef(&events.ExporterDefParams{
			Name:     "a",
			Kind:     kindFile,
			Identity: "v1",
			Exporter: sink,
			Closer:   nil,
			Config: exporter.Config{
				FlushInterval:    time.Hour,
				MaxEventInMemory: 1000,
				Exporter:         nil,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			},
		}),
	})
	require.NoError(t, err)

	require.True(t, disp.Collect(ev(1)))

	_, err = disp.Shutdown(bounded(t))
	require.NoError(t, err)

	status := disp.Status()
	got := statusOf(t, &status, "a")

	require.Equal(t, uint64(1), got.Flushes)
	assert.InDelta(t, 1.0, got.FlushSeconds, 1e-9, "a flush lasts the second that passed in it")
}

// TestRuntimeShutdownClosesHealthyExportersWhileANotifierIsStuck checks that the two sides shut down at the same
// time under one deadline: a notifier that holds its deadline does not leave the exporters with a deadline that has
// passed, so a healthy exporter is closed, not cut.
func TestRuntimeShutdownClosesHealthyExportersWhileANotifierIsStuck(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	fac.stopEntered = make(chan struct{}, 1)

	runtime := newRuntime(t, &events.RuntimeConfig{NewManager: fac.build})
	changes := make(chan flagruntime.Change)

	require.NoError(t, runtime.Start(context.Background(), changes))

	stuck := &recordingNotifier{gate: newGate(t), entered: make(chan struct{}, 1)}

	_, err := runtime.Notifications.Apply(context.Background(), []events.NotifierDef{ndef("n", "v1", stuck)})
	require.NoError(t, err)

	_, err = runtime.Dispatcher.Apply(context.Background(), defs("a"))
	require.NoError(t, err)

	changes <- change("set", 1)

	await(t, stuck.entered, "the notifier to take its change")

	for i := range 5 {
		require.True(t, runtime.Collect(ev(i)))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	finished := make(chan events.ShutdownReport, 1)

	go func() {
		//nolint:errcheck // shutdown error is secondary to the report under test
		report, _ := runtime.Shutdown(ctx)
		finished <- report
	}()

	// the exporter is being closed while the notifier still holds its call, and its close completes
	await(t, fac.stopEntered, "the exporter to be closed while the notifier is stuck")
	waitDrains(t, runtime.Dispatcher)

	// only now does the deadline pass
	cancel()

	report := await(t, finished, "the shutdown")

	close(stuck.gate)

	assert.Equal(t, []events.DrainResult{{Name: "a", Kind: kindFile, Undelivered: 0, Cut: false}}, report.Drained)
	assert.Equal(t, []string{"flag-0", eventOneKey, eventTwoKey, eventThreeKey, "flag-4"}, keys(fac.of("a", 0).got()))
	assert.Equal(t, events.Drops{}, report.Dropped)
}
